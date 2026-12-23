"""What the four processes accept and refuse of a PostgreSQL connection at their start, shared by the process tests
(process_test.py, md_process_test.py, projector_it.py): each input goes to the real binary."""
import os
import tempfile

MARKER = "s3cret"  # made up: in every refused value and every password file, and never to be printed

# every variable libpq 16 reads, from its source (fe-connect.c, fe-misc.c), HOME aside
VARIABLES = """PGSERVICE PGUSER PGPASSWORD PGPASSFILE PGCHANNELBINDING PGCONNECT_TIMEOUT PGDATABASE PGHOST PGHOSTADDR
PGPORT PGCLIENTENCODING PGOPTIONS PGAPPNAME PGSSLMODE PGSSLCOMPRESSION PGSSLCERT PGSSLKEY PGSSLCERTMODE PGSSLROOTCERT
PGSSLCRL PGSSLCRLDIR PGSSLSNI PGREQUIREPEER PGREQUIREAUTH PGSSLMINPROTOCOLVERSION PGSSLMAXPROTOCOLVERSION PGGSSENCMODE
PGKRBSRVNAME PGGSSLIB PGGSSDELEGATION PGTARGETSESSIONATTRS PGLOADBALANCEHOSTS PGSERVICEFILE PGSYSCONFDIR PGREQUIRESSL
PGLOCALEDIR PGDATESTYLE PGTZ PGGEQO""".split()

# after "postgresql://" and, where `user` is part of the URL, "gw:s3cret@"
REFUSED = [
    "db/", "/gw", ":5432/gw", "db", "db:0/gw", "db:65536/gw", "db:54x2/gw", "a,,b/gw", "a%2Cb:5432,c:5433/gw",
    "%2F" + "d" * 100 + "/gw", "[::1/gw",
    "db/gw?", "db/gw?passfile=", "db/gw?passfile=/s3cret&passfile=/s3cret",
    "db/gw?sslmode=require&sslmode=require", "db/gw?sslmode=require&", "db/gw?sslmode=", "%2Frun/gw?sslmode=require",
] + [f"db/gw?{p}" for p in (
    "service=s3cret", "options=-c%20s3cret", "hostaddr=10.0.0.9", "host=s3cret", "port=1", "user=s3cret",
    "password=s3cret", "dbname=s3cret", "ssl=true", "application_name=s3cret",
    "connect_timeout=1", "nope=s3cret", "%70assfile=/s3cret", "sslcert=/s3cret",
    "sslmode=disable", "sslmode=allow", "sslmode=prefer", "sslmode=s3cret", "sslmode=Require", "sslmode=verify-ca",
    "sslmode=verify-full", "sslrootcert=/s3cret", "sslmode=verify-full&sslrootcert=system",
    "sslmode=verify-full&sslrootcert=s3cret.pem", "sslmode=verify-full&sslrootcert=/s3cret/missing.pem",
    "sslmode=require&sslrootcert=/s3cret/missing.pem", "sslmode=verify-ca&sslrootcert=/")]


def accepted_queries(authority, passfile):
    """Every accepted form of the parameters; both files exist."""
    return ["", f"?passfile={passfile}", "?sslmode=require", f"?sslmode=require&sslrootcert={authority}",
            f"?sslmode=verify-ca&sslrootcert={authority}",
            f"?passfile={passfile}&sslmode=verify-full&sslrootcert={authority}"]


def refused_urls(user_in_url):
    head = f"gw:{MARKER}@" if user_in_url else ""
    urls = [f"postgresql://{head}{tail}" for tail in REFUSED] + [f"mysql://{head}db/gw", f"host=db password={MARKER}"]
    if user_in_url:
        urls += ["postgresql://db/gw", f"postgresql://:{MARKER}@db/gw", f"postgresql://gw:{MARKER}/gw",
                 f"postgresql://gw:{MARKER}%zz@db/gw", f"postgresql://gw:s3@{MARKER}@db/gw"]
    return urls


def refused_starts(run, url_names, user_in_url, refused_settings=()):
    """`run(extra)` starts the binary with a complete environment and `extra`, and gives its exit code and output.
    Returns what is wrong, None when every start was refused for the one input alone."""
    def wrong(extra, names, what):
        code, out = run(extra)
        if code != 78 or f"refusing to start: {len(names)} configuration problem" not in out:
            return f"{what}: exit {code}, expected 78 and {len(names)} problem(s):\n{out}"
        missing = [n for n in names if not any(n + " " in line or n + ": " in line for line in out.splitlines())]
        if missing or MARKER in out:
            return f"{what}: not named {missing}, or the value is printed:\n{out}"
        return None
    urls = refused_urls(user_in_url)
    unreadable = tempfile.NamedTemporaryFile(prefix=f"{MARKER}-", suffix=".pem")
    os.chmod(unreadable.name, 0)
    if os.geteuid() != 0:  # root reads it all the same
        urls.append(f"postgresql://{'gw@' if user_in_url else ''}db/gw?sslmode=verify-ca&sslrootcert={unreadable.name}")
    starts = [({n: u}, [n], f"{n}={u}") for n in url_names for u in urls]
    starts += [({v: MARKER}, [v], v) for v in ("PGHOSTADDR", "PGSERVICE")] + [({"PGOPTIONS": ""}, ["PGOPTIONS"], "empty")]
    starts += [({v: MARKER for v in VARIABLES}, VARIABLES, "every libpq variable")]
    starts += [({n: v}, [n], f"{n}={v}") for n, v in refused_settings]
    return next((w for w in (wrong(*s) for s in starts) if w), None)
