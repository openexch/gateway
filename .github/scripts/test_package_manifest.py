"""Exercise package.py stage and manifest (contract 2) entirely on local fixtures."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("package.py")
SHA = "a" * 40
MONEY_SHA = "f" * 64
BINARIES = ["oe-gateway", "oe-stream", "oe-projector", "oe-marketdata"]


def lines(catalog=True):
    """One --describe line per binary, in the shape gateway/common/Describe.h writes."""
    gw_provides = {"gateway-api": 2, "ready-edge": 1}
    if catalog:
        gw_provides["market-catalog"] = 1
    return {
        "oe-gateway": {"settings": ["AERON_DIR", "GATEWAY_DRIVER_MODE"], "provides": gw_provides,
                       "requires": {"money-read-db": [2, 2], "money-wire": [12, 12]}},
        "oe-stream": {"settings": ["AERON_DIR", "GATEWAY_API_KEYS_FILE", "STREAM_DRIVER_MODE"],
                      "provides": {"gateway-api": 2}, "requires": {"money-wire": [12, 12]}},
        "oe-projector": {"settings": ["HISTORY_PROJECTOR_DRIVER_MODE"], "provides": {"projection-db": 1},
                         "requires": {"order-journal": [2, 2]}},
        "oe-marketdata": {"settings": ["MD_DRIVER_MODE"], "provides": {"market-history-db": 1},
                          "requires": {"me-journal": [2, 2], "order-wire": [13, 13]}},
    }


INTERFACES = {"requires": {"cluster-auth": [2, 2], "me-journal": [2, 2], "money-read-db": [2, 2],
                           "money-wire": [12, 12], "order-journal": [2, 2], "order-wire": [13, 13]}}


class PackageManifestTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.interfaces(INTERFACES)

    def package(self, *args, error=None):
        run = subprocess.run([sys.executable, "-I", SCRIPT, *args], cwd=self.root, capture_output=True, text=True)
        if error:
            self.assertNotEqual(0, run.returncode, run.stdout)
            self.assertIn(error, run.stderr)
        else:
            self.assertEqual(0, run.returncode, run.stderr)
        return run

    def interfaces(self, d):
        (self.root / "interfaces.json").write_text(json.dumps(d))

    def stage(self, arch, described=None, marketdata_sha=SHA, error=None, skip_describe=()):
        described = lines() if described is None else described
        args = []
        for binary in BINARIES:
            (self.root / binary).write_text(binary)
            sha = marketdata_sha if binary == "oe-marketdata" else SHA
            args += ["--reported", f"{binary}={sha}"]
            if binary in skip_describe:
                continue
            line = self.root / f"{binary}-{arch}.describe"
            line.write_text(json.dumps(described[binary]))
            args += ["--describe", f"{binary}={line.name}"]
        return self.package("stage", "--dist", ".", "--out", "pkg", "--files", " ".join(BINARIES),
                            "--goarch", arch, "--interfaces", "interfaces.json", *args, error=error)

    def manifest(self, error=None, money=MONEY_SHA):
        money_args = ["--money-sha256", money] if money else []
        self.package("manifest", "--pkg", "pkg", "--repo", "gateway", "--sha", SHA, "--short-sha", SHA[:8],
                     "--ref", "refs/heads/main", "--channel", "edge", "--built-at", "2026-01-01T00:00:00Z",
                     "--run-id", "1", *money_args,
                     "--arch", "amd64", "--arch", "arm64", error=error)
        path = self.root / "pkg/files/manifest.json"
        if error:
            self.assertFalse(path.exists())
            return None
        return json.loads(path.read_text())

    def both(self, described=None):
        self.stage("amd64", described)
        self.stage("arm64", described)

    def test_contract_2_shape(self):
        self.both()
        m = self.manifest()
        self.assertEqual(["contract", "repo", "sha", "shortSha", "ref", "tag", "channel", "version", "builtAt", "runId",
                          "provides", "requires", "moneySchemaSha256", "settings", "artifacts"], list(m))
        self.assertEqual(2, m["contract"])
        for gone in ("features", "moneySchemaVersion", "moneySchemaRef"):
            self.assertNotIn(gone, m)
        self.assertEqual(MONEY_SHA, m["moneySchemaSha256"])

    def test_provides_is_what_the_processes_describe(self):
        self.both()
        self.assertEqual({"gateway-api": 2, "market-catalog": 1, "market-history-db": 1, "projection-db": 1,
                          "ready-edge": 1}, self.manifest()["provides"])

    def test_requires_is_interfaces_json(self):
        self.both()
        self.assertEqual(INTERFACES["requires"], self.manifest()["requires"])

    def test_settings_is_the_union_of_what_the_processes_accept(self):
        self.both()
        self.assertEqual(["AERON_DIR", "GATEWAY_API_KEYS_FILE", "GATEWAY_DRIVER_MODE", "HISTORY_PROJECTOR_DRIVER_MODE",
                          "MD_DRIVER_MODE", "STREAM_DRIVER_MODE"], self.manifest()["settings"])

    def test_interfaces_json_must_agree_with_the_decoders(self):
        wider = json.loads(json.dumps(INTERFACES))
        wider["requires"]["money-wire"] = [11, 12]
        self.interfaces(wider)
        self.stage("amd64", error="interfaces.json requires money-wire [11, 12]; oe-gateway's decoder accepts [12, 12]")

    def test_a_decoder_range_missing_from_interfaces_json_is_refused(self):
        missing = json.loads(json.dumps(INTERFACES))
        del missing["requires"]["order-wire"]
        self.interfaces(missing)
        self.stage("amd64", error="interfaces.json does not name order-wire")

    def test_unknown_interface_name_is_refused(self):
        typo = json.loads(json.dumps(INTERFACES))
        typo["requires"]["money-wires"] = [12, 12]
        self.interfaces(typo)
        self.stage("amd64", error="unknown interface 'money-wires'")

    def test_architectures_with_another_interfaces_json_are_refused(self):
        self.stage("amd64")
        other = json.loads(json.dumps(INTERFACES))
        other["requires"]["cluster-auth"] = [1, 2]
        self.interfaces(other)
        self.stage("arm64")
        self.manifest(error="the arm64 build carries another interfaces.json than amd64")

    def test_unknown_interface_in_a_describe_line_is_refused(self):
        described = lines()
        described["oe-stream"]["provides"]["gateway-apis"] = 2
        self.stage("amd64", described, error="unknown interface 'gateway-apis'")

    def test_min_above_max_is_refused(self):
        backwards = json.loads(json.dumps(INTERFACES))
        backwards["requires"]["cluster-auth"] = [3, 2]
        self.interfaces(backwards)
        self.stage("amd64", error="requires cluster-auth [3, 2]: min is above max")

    def test_manifest_refuses_a_staged_range_or_name_it_does_not_accept(self):
        self.both()
        for bad, error in (({"cluster-auth": [3, 2]}, "min is above max"), ({"cluster-auths": [2, 2]}, "unknown interface")):
            for arch in ("amd64", "arm64"):
                (self.root / f"pkg/entries/{arch}.interfaces.json").write_text(json.dumps({"requires": {**INTERFACES["requires"], **bad}}))
            self.manifest(error=error)

    def test_two_processes_providing_one_interface_at_two_versions_is_refused(self):
        described = lines()
        described["oe-stream"]["provides"]["gateway-api"] = 3
        self.stage("amd64", described, error="provides gateway-api")

    def test_every_staged_binary_describes_itself(self):
        self.stage("amd64", skip_describe=("oe-projector",), error="['oe-projector'] carry no describe line")

    def test_mixed_architectures(self):
        self.stage("amd64")
        self.stage("arm64", lines(catalog=False))
        self.manifest(error="other settings or interfaces")

    def test_money_wire_needs_the_schema_sha(self):
        self.both()
        self.manifest(money=None, error="the package speaks money-wire")

    def test_dispatch_building_older_revision(self):
        self.both(lines(catalog=False))
        self.assertNotIn("market-catalog", self.manifest()["provides"])

    def test_marketdata_build_must_match(self):
        self.stage("amd64")
        self.stage("arm64", marketdata_sha="b" * 40)
        self.manifest(error="oe-marketdata-linux-arm64 must report")

    def test_verify_refuses_another_contract(self):
        self.both()
        m = self.manifest()
        m["contract"] = 1
        (self.root / "pkg/files/manifest.json").write_text(json.dumps(m))
        self.package("verify", "pkg/files", error="manifest contract 1")

    def test_repository_interfaces_json_is_well_formed(self):
        # the ranges themselves are checked against the built binaries by the package.describe test
        repo = Path(__file__).resolve().parents[2] / "interfaces.json"
        d = json.loads(repo.read_text())
        self.assertEqual(["requires"], list(d))
        self.interfaces(d)
        self.both()
        self.assertEqual(d["requires"], self.manifest()["requires"])


if __name__ == "__main__":
    unittest.main()
