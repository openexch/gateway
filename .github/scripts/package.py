#!/usr/bin/env python3
"""Package a build for the console: stage per-architecture files, write manifest.json, push and verify.

One package is a flat set of files plus manifest.json. Each file is named <name>-<goos>-<goarch>, so the amd64 and arm64
builds of a release sit side by side in one GitHub Release and one OCI artifact without colliding; the manifest names
each file's goos/goarch, and the installed name is the file name without that suffix. An architecture-neutral file (a
JVM jar) has goarch "all" and is published once, for every architecture.

Subcommands (all refuse rather than guess; a refusal exits non-zero with the reason on stderr):
  stage      copy dist/<f> to <out>/files/<f>-<goos>-<goarch> and record its entry in <out>/entries/<goarch>.json;
             an ELF file must be built for goarch and need no glibc newer than GLIBC_FLOOR; --describe <f>=<file>
             keeps the `<f> --describe` line of this architecture's build of every staged file in
             <out>/entries/<goarch>.describe.json (each staged file is a process and must describe itself)
  manifest   merge the staged entries into <pkg>/files/manifest.json (contract 2): the build's identity, what its
             processes provide and the settings they accept (from their --describe lines), the ranges it requires
             (the built commit's interfaces.json, kept by stage, which must agree with every range the processes'
             decoders describe), each the same on every architecture or refused, and the money schema sha256 when
             it speaks money-wire
  describe   run `<binary> --describe` for each <name>=<binary> and check the lines against interfaces.json, the way
             the manifest step will (a pull request proves what the publish of its merge will write)
  verify     check a directory against its manifest.json: exactly the listed files, each sha256 and size
  sums       write SHA256SUMS for the artifact files of a package
  push       oras push a package directory as one OCI artifact (to a registry or a local OCI layout)
  pull       oras pull an artifact into an empty directory, check the OCI manifest, then verify the files
  exists     print "present" or "absent" for a registry tag; anything else (auth, network) is a refusal
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import struct
import subprocess
import sys

ARTIFACT_TYPE = "application/vnd.openexchange.component.v1+json"
MANIFEST_MEDIA_TYPE = "application/vnd.openexchange.manifest.v1+json"
FILE_MEDIA_TYPE = "application/octet-stream"
TITLE = "org.opencontainers.image.title"
REVISION = "org.opencontainers.image.revision"
SOURCE = "org.opencontainers.image.source"
MANIFEST = "manifest.json"

SHA_RE = re.compile(r"^[0-9a-f]{40}$")
ARCHES = ("amd64", "arm64", "all")
CHANNELS = ("edge", "release")
VERSION_RE = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-rc\.[1-9][0-9]*)?$")
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._+-]*$")
SETTING_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
CONTRACT = 2
# Every interface name a manifest may carry (provides or requires). A name outside this list is refused: a typo would
# otherwise publish a package that requires or provides something no other package names.
INTERFACES = frozenset((
    "money-wire", "order-wire", "me-journal", "order-journal", "cluster-auth", "core-behaviour", "match-behaviour",
    "aeron-protocol", "config-status", "genesis-input", "genesis-activation", "bridge-cli", "engine-http",
    "money-read-db", "market-history-db", "projection-db", "gateway-api",
    # capabilities, provided at 1
    "market-catalog", "reserved-position-limit", "nonzero-fill-quote", "ready-edge", "ready-edge-environment",
    "market-sim-catalog", "simulator-any-market", "funded-demo-balances", "manual-demo-balances",
))
MONEY_WIRE = "money-wire"

# The engine hosts run Ubuntu 24.04 on amd64 and arm64. A staged ELF file must be built for the architecture it is
# staged as, and must not need a glibc symbol version newer than the one that release ships.
ELF_MACHINE = {"amd64": 0x3E, "arm64": 0xB7}
SHT_GNU_VERNEED = 0x6FFFFFFE
GLIBC_FLOOR = "2.39"
GLIBC_FLOOR_OS = "Ubuntu 24.04"


def refuse(msg):
    print(f"package.py: {msg}", file=sys.stderr)
    sys.exit(1)


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def check_sha(value, what):
    if not SHA_RE.match(value or ""):
        refuse(f"{what} must be a full 40-hex commit sha, got {value!r}")


def elf_info(path):
    """None for a file that is not ELF; else (e_machine, [glibc versions it needs]) of a 64-bit little-endian ELF.

    The versions come from the GNU version-needs section (.gnu.version_r), which strip keeps: every GLIBC_x.y the
    dynamic loader checks at start. A static binary has none."""
    with open(path, "rb") as f:
        data = f.read()
    if data[:4] != b"\x7fELF":
        return None
    if data[4] != 2 or data[5] != 1:
        refuse(f"{path}: not a 64-bit little-endian ELF")
    machine, = struct.unpack_from("<H", data, 18)
    shoff, = struct.unpack_from("<Q", data, 0x28)
    shentsize, shnum = struct.unpack_from("<HH", data, 0x3A)
    if shnum == 0 or shentsize != 64:
        refuse(f"{path}: an ELF without section headers: its glibc needs cannot be read")
    sections = [struct.unpack_from("<IIQQQQIIQQ", data, shoff + i * shentsize) for i in range(shnum)]
    needs = []
    for _name, sh_type, _flags, _addr, offset, _size, link, info, _align, _entsize in sections:
        if sh_type != SHT_GNU_VERNEED:
            continue
        stroff = sections[link][4]

        def cstr(at):
            return data[stroff + at:data.index(b"\0", stroff + at)].decode()

        vn = offset
        for _ in range(info):
            _version, cnt, _file, aux, nxt = struct.unpack_from("<HHIII", data, vn)
            va = vn + aux
            for _ in range(cnt):
                _hash, _vflags, _other, name, vnext = struct.unpack_from("<IHHII", data, va)
                n = cstr(name)
                if n.startswith("GLIBC_"):
                    needs.append(n)
                va += vnext
            vn += nxt
    return machine, needs


def glibc_version(name):
    """GLIBC_2.38 -> (2, 38). GLIBC_ABI_DT_RELR is the marker of glibc 2.36's packed relocations; anything else that is
    not a numbered version (GLIBC_PRIVATE) is refused: no stock install promises it."""
    if name == "GLIBC_ABI_DT_RELR":
        return (2, 36)
    m = re.match(r"^GLIBC_([0-9]+(?:\.[0-9]+)*)$", name)
    if not m:
        return None
    return tuple(int(x) for x in m.group(1).split("."))


def check_elf(path, goarch):
    """An ELF file must be built for goarch and need no glibc newer than GLIBC_FLOOR; a non-ELF file passes."""
    info = elf_info(path)
    if info is None:
        return "not ELF"
    machine, needs = info
    if goarch == "all":
        refuse(f"{path} is an ELF binary staged as architecture-neutral")
    if machine != ELF_MACHINE[goarch]:
        refuse(f"{path}: ELF machine {machine:#x}, {goarch} is {ELF_MACHINE[goarch]:#x}")
    floor = glibc_version(f"GLIBC_{GLIBC_FLOOR}")
    newest = (0,)
    for n in needs:
        v = glibc_version(n)
        if v is None:
            refuse(f"{path} needs {n}, which no stock glibc promises")
        if v > floor:
            refuse(f"{path} needs {n}; the floor is glibc {GLIBC_FLOOR} ({GLIBC_FLOOR_OS})")
        newest = max(newest, v)
    need = "no glibc symbol version" if not needs else "GLIBC_" + ".".join(map(str, newest))
    return f"ELF {goarch}, needs {need}"


def check_version(v, what):
    if not isinstance(v, int) or isinstance(v, bool) or v < 1:
        refuse(f"{what} must be a positive integer, got {v!r}")


def check_interface(name, what):
    if name not in INTERFACES:
        refuse(f"{what}: unknown interface {name!r} (known: {', '.join(sorted(INTERFACES))})")


def check_provides(p, what):
    if not isinstance(p, dict):
        refuse(f"{what}: provides must be an object of interface: version")
    for name, v in p.items():
        check_interface(name, what)
        check_version(v, f"{what}: provides {name}")
    return p


def check_requires(r, what):
    if not isinstance(r, dict):
        refuse(f"{what}: requires must be an object of interface: [min, max]")
    for name, rng in r.items():
        check_interface(name, what)
        if not isinstance(rng, list) or len(rng) != 2:
            refuse(f"{what}: requires {name} must be [min, max], got {rng!r}")
        check_version(rng[0], f"{what}: requires {name} min")
        check_version(rng[1], f"{what}: requires {name} max")
        if rng[0] > rng[1]:
            refuse(f"{what}: requires {name} [{rng[0]}, {rng[1]}]: min is above max")
    return r


def parse_describe(text, what):
    """One `<binary> --describe` line: {"settings": [keys, sorted, once each], "provides": {interface: version},
    "requires": {interface: [min, max]}} (gateway/common/Describe.h). A malformed line is refused here."""
    try:
        d = json.loads(text)
    except ValueError as e:
        refuse(f"{what}: not a describe line: {e}")
    if not isinstance(d, dict) or sorted(d) != ["provides", "requires", "settings"]:
        refuse(f"{what}: must be exactly {{\"settings\": [...], \"provides\": {{...}}, \"requires\": {{...}}}}, got {d!r}")
    s = d["settings"]
    if not isinstance(s, list) or not s or not all(isinstance(k, str) and SETTING_RE.match(k) for k in s):
        refuse(f"{what}: settings must be a non-empty list of environment keys")
    if s != sorted(set(s)):
        refuse(f"{what}: settings must be sorted, each key once")
    check_provides(d["provides"], what)
    check_requires(d["requires"], what)
    return {"settings": s, "provides": d["provides"], "requires": d["requires"]}


def read_describe(path):
    try:
        with open(path) as f:
            return parse_describe(f.read(), path)
    except OSError as e:
        refuse(f"{path}: {e}")


def read_interfaces(path):
    """interfaces.json: {"requires": {interface: [min, max]}}, the ranges the package publishes."""
    try:
        with open(path) as f:
            d = json.load(f)
    except (OSError, ValueError) as e:
        refuse(f"{path}: {e}")
    if not isinstance(d, dict) or sorted(d) != ["requires"]:
        refuse(f"{path}: must be exactly {{\"requires\": {{...}}}}")
    return check_requires(d["requires"], path)


def combine(described, interfaces):
    """What the package's processes describe, against interfaces.json: (provides, requires, settings, unchecked).
    A name two processes provide at different versions, or require with different ranges, is refused; every range a
    process's decoder describes must be interfaces.json's range for that name. interfaces.json may name a range no
    process describes (an interface this package's code holds no constant for): it is published as written and
    returned in `unchecked`."""
    provides, code_requires, settings = {}, {}, set()
    for name in sorted(described):
        d = described[name]
        settings.update(d["settings"])
        for i, v in d["provides"].items():
            if provides.setdefault(i, v) != v:
                refuse(f"{name} provides {i} {v}, another process of the package provides it at {provides[i]}")
        for i, rng in d["requires"].items():
            if code_requires.setdefault(i, rng) != rng:
                refuse(f"{name} requires {i} {rng}, another process of the package requires {code_requires[i]}")
            want = interfaces.get(i)
            if want is None:
                refuse(f"{name} reads {i} {rng} (its decoder's range in code); interfaces.json does not name {i}")
            if want != rng:
                refuse(f"interfaces.json requires {i} {want}; {name}'s decoder accepts {rng} (the range in code)")
    unchecked = sorted(set(interfaces) - set(code_requires))
    return dict(sorted(provides.items())), dict(sorted(interfaces.items())), sorted(settings), unchecked


def cmd_describe(a):
    interfaces = read_interfaces(a.interfaces)
    described = {}
    for pair in a.binaries:
        name, _, binary = pair.partition("=")
        if not NAME_RE.match(name) or not binary or name in described:
            refuse(f"{pair!r} is not <name>=<binary>, each name once")
        r = subprocess.run([binary, "--describe"], env={}, capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            refuse(f"{binary} --describe exited {r.returncode}: {r.stderr.strip()}")
        described[name] = parse_describe(r.stdout, f"{name} --describe")
    provides, requires, settings, unchecked = combine(described, interfaces)
    print(f"provides {json.dumps(provides)}")
    print(f"requires {json.dumps(requires)}")
    print(f"{len(settings)} settings")
    if unchecked:
        print(f"taken from interfaces.json as written (no decoder constant in this package): {', '.join(unchecked)}")


def cmd_stage(a):
    if a.goarch not in ARCHES:
        refuse(f"unknown goarch {a.goarch!r}")
    if a.goos != "linux":
        refuse(f"unknown goos {a.goos!r}")
    reported = {}
    for pair in a.reported or []:
        name, _, sha = pair.partition("=")
        check_sha(sha, f"reportedSha of {name}")
        reported[name] = sha
    files = a.files.split()
    if not files or len(set(files)) != len(files):
        refuse("--files must name each file once")
    unknown = set(reported) - set(files)
    if unknown:
        refuse(f"reportedSha given for files not staged: {sorted(unknown)}")
    described = {}
    for pair in a.describe or []:
        name, _, path = pair.partition("=")
        if name not in files or name in described:
            refuse(f"--describe {pair!r}: each staged file once, as <file>=<describe line>")
        described[name] = read_describe(path)
    if sorted(described) != sorted(files):
        refuse(f"files {sorted(set(files) - set(described))} carry no describe line (--describe <file>=<line>): every "
               "process of the package says what it accepts, provides and requires")
    # the ranges the built commit publishes; checked against its processes' decoders here, and again at the manifest
    interfaces = read_interfaces(a.interfaces)
    combine(described, interfaces)
    os.makedirs(os.path.join(a.out, "files"), exist_ok=True)
    os.makedirs(os.path.join(a.out, "entries"), exist_ok=True)
    entries_path = os.path.join(a.out, "entries", f"{a.goarch}.json")
    if os.path.exists(entries_path):
        refuse(f"{entries_path} already exists: one stage per architecture")
    entries = []
    for f in files:
        if not NAME_RE.match(f):
            refuse(f"file name {f!r} is not a plain name")
        src = os.path.join(a.dist, f)
        if not os.path.isfile(src):
            refuse(f"{src} does not exist")
        print(f"{f}: {check_elf(src, a.goarch)}")
        name = f"{f}-{a.goos}-{a.goarch}"
        dst = os.path.join(a.out, "files", name)
        shutil.copyfile(src, dst)
        entry = {"name": name, "sha256": sha256_of(dst), "bytes": os.path.getsize(dst),
                 "goos": a.goos, "goarch": a.goarch}
        if f in reported:
            entry["reportedSha"] = reported[f]
        entries.append(entry)
    with open(entries_path, "w") as out:
        json.dump(entries, out, indent=2)
        out.write("\n")
    with open(os.path.join(a.out, "entries", f"{a.goarch}.describe.json"), "w") as out:
        json.dump(described, out, indent=2, sort_keys=True)
        out.write("\n")
    with open(os.path.join(a.out, "entries", f"{a.goarch}.interfaces.json"), "w") as out:
        json.dump({"requires": interfaces}, out, indent=2, sort_keys=True)
        out.write("\n")
    print(f"staged {len(entries)} files for {a.goos}/{a.goarch}")


def cmd_manifest(a):
    check_sha(a.sha, "--sha")
    if a.channel not in CHANNELS:
        refuse(f"--channel must be one of {CHANNELS}, got {a.channel!r}")
    if a.channel == "release":
        if not VERSION_RE.fullmatch(a.version or ""):
            refuse(f"a release needs a version X.Y.Z or X.Y.Z-rc.N, got {a.version!r}")
        if a.tag != f"v{a.version}":
            refuse(f"a release's tag must be v{a.version}, got {a.tag!r}")
    elif a.version or a.tag:
        refuse("an edge build carries no version and no tag")
    if not re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$", a.built_at or ""):
        refuse(f"--built-at must be ISO-8601 UTC, got {a.built_at!r}")
    if not re.match(r"^[0-9]+$", a.run_id or ""):
        refuse(f"--run-id must be numeric, got {a.run_id!r}")
    if not a.sha.startswith(a.short_sha or "-") or len(a.short_sha) < 7:
        refuse(f"--short-sha {a.short_sha!r} is not a prefix of {a.sha}")

    entries_dir = os.path.join(a.pkg, "entries")
    files_dir = os.path.join(a.pkg, "files")
    found = sorted(f[:-5] for f in os.listdir(entries_dir)
                   if f.endswith(".json") and not f.endswith((".describe.json", ".interfaces.json")))
    want = sorted(a.arch)
    if found != want:
        refuse(f"staged architectures {found} are not the required {want}")
    artifacts = []
    for arch in want:
        with open(os.path.join(entries_dir, f"{arch}.json")) as f:
            artifacts.extend(json.load(f))
    names = [e["name"] for e in artifacts]
    if len(set(names)) != len(names) or MANIFEST in names:
        refuse("artifact names collide")

    # What the build's processes describe, and the interfaces.json of the built commit, from every architecture's
    # build: the same, or refused.
    described = interfaces = None
    for arch in want:
        path = os.path.join(entries_dir, f"{arch}.describe.json")
        if not os.path.exists(path):
            refuse(f"the {arch} package carries no describe lines (stage --describe)")
        with open(path) as f:
            d = {name: parse_describe(json.dumps(line), f"{path} {name}") for name, line in json.load(f).items()}
        if described is not None and d != described:
            refuse(f"the {arch} build describes other settings or interfaces than {want[0]}")
        described = d
        i = read_interfaces(os.path.join(entries_dir, f"{arch}.interfaces.json"))
        if interfaces is not None and i != interfaces:
            refuse(f"the {arch} build carries another interfaces.json than {want[0]}")
        interfaces = i
    staged = sorted({e["name"][:-len(f"-linux-{e['goarch']}")] for e in artifacts})
    if sorted(described) != staged:
        refuse(f"described processes {sorted(described)} are not the staged files {staged}")
    provides, requires, settings, unchecked = combine(described, interfaces)

    m = {
        "contract": CONTRACT,
        "repo": a.repo,
        "sha": a.sha,
        "shortSha": a.short_sha,
        "ref": a.ref,
        "tag": a.tag,
        "channel": a.channel,
        "version": a.version,
        "builtAt": a.built_at,
        "runId": a.run_id,
        "provides": provides,
        "requires": requires,
    }
    if MONEY_WIRE in provides or MONEY_WIRE in requires:
        if not re.match(r"^[0-9a-f]{64}$", a.money_sha256 or ""):
            refuse(f"the package speaks {MONEY_WIRE}: --money-sha256 must be the 64-hex sha256 of the money schema it "
                   f"was built with, got {a.money_sha256!r}")
        m["moneySchemaSha256"] = a.money_sha256
    elif a.money_sha256:
        refuse(f"--money-sha256 given, but the package neither provides nor requires {MONEY_WIRE}")
    m["settings"] = settings
    # A dispatch may build an older commit. Only the native --describe lines above declare support.
    if "market-catalog" in provides:
        if a.repo != "gateway" or MONEY_WIRE not in requires:
            refuse(f"market-catalog requires a gateway package that requires {MONEY_WIRE}")
        for arch in want:
            for binary in staged:
                name = f"{binary}-linux-{arch}"
                if not any(e["name"] == name and e["goarch"] == arch and e.get("reportedSha") == a.sha
                           for e in artifacts):
                    refuse(f"{name} must report the catalog build sha {a.sha}")
    if unchecked:
        print(f"taken from interfaces.json as written (no decoder constant in this package): {', '.join(unchecked)}")
    m["artifacts"] = artifacts

    path = os.path.join(files_dir, MANIFEST)
    if os.path.exists(path):
        refuse(f"{path} already exists")
    with open(path, "w") as f:
        json.dump(m, f, indent=2)
        f.write("\n")
    verify_dir(files_dir)
    print(open(path).read())


def verify_dir(d, sums=None):
    """Exactly the files the manifest lists plus manifest.json, each with its sha256 and size."""
    with open(os.path.join(d, MANIFEST)) as f:
        m = json.load(f)
    if m.get("contract") != CONTRACT:
        refuse(f"manifest contract {m.get('contract')!r}; this is contract {CONTRACT}")
    check_sha(m.get("sha"), "manifest sha")
    listed = {e["name"]: e for e in m["artifacts"]}
    if len(listed) != len(m["artifacts"]):
        refuse("manifest lists a name twice")
    present = set()
    for root, _dirs, files in os.walk(d):
        for f in files:
            present.add(os.path.relpath(os.path.join(root, f), d))
    expected = set(listed) | {MANIFEST}
    if present != expected:
        refuse(f"files {sorted(present)} do not match the manifest {sorted(expected)}")
    for name, e in listed.items():
        p = os.path.join(d, name)
        got_sum, got_bytes = sha256_of(p), os.path.getsize(p)
        if got_sum != e["sha256"] or got_bytes != e["bytes"]:
            refuse(f"{name}: sha256 {got_sum} bytes {got_bytes}, manifest says {e['sha256']} {e['bytes']}")
    if sums:
        lines = {}
        with open(sums) as f:
            for line in f:
                s, _, n = line.rstrip("\n").partition("  ")
                lines[n] = s
        if lines != {n: e["sha256"] for n, e in listed.items()}:
            refuse("SHA256SUMS does not match the manifest")
    print(f"verified {len(listed)} files of {m['repo']} {m['sha']} ({m.get('channel')}) against manifest.json")
    return m


def cmd_verify(a):
    verify_dir(a.dir, a.sums)


def cmd_sums(a):
    with open(os.path.join(a.dir, MANIFEST)) as f:
        m = json.load(f)
    with open(a.out, "w") as out:
        for e in sorted(m["artifacts"], key=lambda e: e["name"]):
            out.write(f"{e['sha256']}  {e['name']}\n")
    verify_dir(a.dir, a.out)


def oras(args, cwd=None):
    print("+ oras " + " ".join(args), flush=True)
    r = subprocess.run(["oras"] + args, cwd=cwd)
    if r.returncode != 0:
        refuse(f"oras {args[0]} exited {r.returncode}")


def target_args(a):
    if a.layout:
        return ["--oci-layout", f"{os.path.abspath(a.layout)}:{a.tag}"]
    return ["--registry-config", os.path.abspath(a.registry_config), f"{a.repository}:{a.tag}"]


def cmd_push(a):
    m = verify_dir(a.dir)
    if a.tag != m["sha"]:
        refuse(f"the OCI tag must be the manifest's sha {m['sha']}, got {a.tag}")
    files = [f"{e['name']}:{FILE_MEDIA_TYPE}" for e in m["artifacts"]] + [f"{MANIFEST}:{MANIFEST_MEDIA_TYPE}"]
    args = ["push"] + target_args(a) + [
        "--artifact-type", ARTIFACT_TYPE,
        "--annotation", f"{REVISION}={m['sha']}",
        "--annotation", f"{SOURCE}=https://github.com/openexch/{m['repo']}",
    ] + files
    oras(args, cwd=a.dir)


def cmd_pull(a):
    if os.path.exists(a.out) and os.listdir(a.out):
        refuse(f"{a.out} is not empty")
    os.makedirs(a.out, exist_ok=True)
    fetched = os.path.join(os.path.dirname(os.path.abspath(a.out)), "oci-manifest.json")
    oras(["manifest", "fetch", "--output", fetched] + target_args(a))
    with open(fetched) as f:
        oci = json.load(f)
    oras(["pull", "--output", os.path.abspath(a.out)] + target_args(a))
    m = verify_dir(a.out)
    if a.tag != m["sha"]:
        refuse(f"tag {a.tag} holds a manifest for {m['sha']}")
    if oci.get("artifactType") != ARTIFACT_TYPE:
        refuse(f"artifactType is {oci.get('artifactType')!r}")
    if oci.get("annotations", {}).get(REVISION) != m["sha"]:
        refuse(f"the revision annotation does not name {m['sha']}")
    layers = {}
    for layer in oci.get("layers", []):
        layers[layer.get("annotations", {}).get(TITLE)] = layer.get("mediaType")
    want = {e["name"]: FILE_MEDIA_TYPE for e in m["artifacts"]}
    want[MANIFEST] = MANIFEST_MEDIA_TYPE
    if layers != want or len(oci.get("layers", [])) != len(want):
        refuse(f"the OCI layers {layers} are not the manifest's files {want}")
    if a.expect_manifest:
        with open(a.expect_manifest, "rb") as x, open(os.path.join(a.out, MANIFEST), "rb") as y:
            if x.read() != y.read():
                refuse("the pulled manifest.json is not the one this job wrote")
    if a.arch:
        got = sorted({e["goarch"] for e in m["artifacts"]})
        if got != sorted(set(a.arch)):
            refuse(f"{a.tag} carries architectures {got}, not the required {sorted(set(a.arch))}")
    print(f"pulled {a.repository if not a.layout else a.layout}:{a.tag}: OCI manifest and every file verified")


def cmd_exists(a):
    r = subprocess.run(["oras", "manifest", "fetch", "--descriptor", "--registry-config",
                        os.path.abspath(a.registry_config), f"{a.repository}:{a.tag}"],
                       capture_output=True, text=True)
    if r.returncode == 0:
        print("present")
        return
    err = (r.stderr or "") + (r.stdout or "")
    if re.search(r"not found|name unknown|manifest unknown", err, re.IGNORECASE):
        print("absent")
        return
    refuse(f"cannot tell whether {a.repository}:{a.tag} exists: {err.strip()}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("stage")
    s.add_argument("--dist", required=True)
    s.add_argument("--out", required=True)
    s.add_argument("--files", required=True)
    s.add_argument("--goos", default="linux")
    s.add_argument("--goarch", required=True)
    s.add_argument("--reported", action="append", metavar="FILE=SHA")
    s.add_argument("--describe", action="append", metavar="FILE=LINE",
                   help="the `<file> --describe` line of this build of a staged file (repeat for each)")
    s.add_argument("--interfaces", required=True, help="the built commit's interfaces.json (the ranges it requires)")
    s.set_defaults(fn=cmd_stage)

    s = sub.add_parser("describe")
    s.add_argument("--interfaces", required=True, help="the repository's interfaces.json")
    s.add_argument("binaries", nargs="+", metavar="NAME=BINARY")
    s.set_defaults(fn=cmd_describe)

    s = sub.add_parser("manifest")
    s.add_argument("--pkg", required=True)
    s.add_argument("--arch", action="append", required=True)
    s.add_argument("--repo", required=True)
    s.add_argument("--sha", required=True)
    s.add_argument("--short-sha", required=True)
    s.add_argument("--ref", required=True)
    s.add_argument("--tag", default="")
    s.add_argument("--channel", required=True)
    s.add_argument("--version", default="")
    s.add_argument("--built-at", required=True)
    s.add_argument("--run-id", required=True)
    s.add_argument("--money-sha256", help="the money schema's sha256 (a package that speaks money-wire)")
    s.set_defaults(fn=cmd_manifest)

    s = sub.add_parser("verify")
    s.add_argument("dir")
    s.add_argument("--sums")
    s.set_defaults(fn=cmd_verify)

    s = sub.add_parser("sums")
    s.add_argument("dir")
    s.add_argument("--out", required=True)
    s.set_defaults(fn=cmd_sums)

    for name, fn in (("push", cmd_push), ("pull", cmd_pull), ("exists", cmd_exists)):
        s = sub.add_parser(name)
        s.add_argument("--repository", help="e.g. ghcr.io/openexch/gateway-package")
        s.add_argument("--layout", help="a local OCI layout directory instead of a registry")
        s.add_argument("--registry-config", help="credentials file; an empty one pulls anonymously")
        s.add_argument("--tag", required=True)
        if name == "push":
            s.add_argument("--dir", required=True)
        if name == "pull":
            s.add_argument("--out", required=True)
            s.add_argument("--expect-manifest")
            s.add_argument("--arch", action="append", help="an architecture the package must carry (repeat for each)")
        s.set_defaults(fn=fn)

    a = p.parse_args()
    if a.cmd in ("push", "pull", "exists"):
        if bool(a.layout) == bool(a.repository):
            refuse("give exactly one of --repository and --layout")
        if a.repository and not a.registry_config:
            refuse("--repository needs --registry-config")
        if a.cmd == "exists" and a.layout:
            refuse("exists is for a registry")
        check_sha(a.tag, "--tag")
    a.fn(a)


if __name__ == "__main__":
    main()
