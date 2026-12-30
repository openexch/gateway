#!/usr/bin/env python3
"""Runs the users-store tests (gw_pg_tests) against a throwaway PostgreSQL container, then removes the container.

The image is pinned by digest. The password is random per run and lives only in this process and the container.

--small-disk runs the binary itself in a container too, on this host's own programs and libraries, because only there a
file system of 192 KB can be had without root: GW_TEST_SMALL_DIR. Nothing of it can pause the server.

usage: pg_it.py --binary <gw_pg_tests> --image <name@sha256:...> [--small-disk] [case ...]
"""
import argparse
import os
import secrets
import subprocess
import sys
import time


def docker(*args, check=True, capture=True):
    return subprocess.run(["docker", *args], check=check, capture_output=capture, text=True)


def in_container(server, password, args):
    binary = os.path.realpath(args.binary)
    base = f"postgresql://gw:{password}@127.0.0.1:5432"
    host = [part for d in ("/usr", "/bin", "/lib", "/lib64") if os.path.isdir(d)
            for part in ("-v", f"{os.path.realpath(d)}:{d}:ro")]
    cpus = os.environ.get("GW_TEST_CPUS")
    env = {**os.environ, "GW_TEST_PG_URL": f"{base}/gw", "GW_TEST_PG_ADMIN_URL": f"{base}/postgres"}
    return subprocess.run(
        ["docker", "run", "--rm", "--name", f"{server}-run", "--network", f"container:{server}", "--user", "65534:65534",
         *(["--cpuset-cpus", cpus] if cpus else []), "--tmpfs", "/tmp:size=256m,mode=1777",
         "--tmpfs", "/small:size=192k,mode=1777", *host, "-v", f"{binary}:/run-tests:ro", "-e", "GW_TEST_PG_URL",
         "-e", "GW_TEST_PG_ADMIN_URL", "-e", "GW_TEST_SMALL_DIR=/small", "--entrypoint", "/run-tests", args.image,
         *args.cases], env=env).returncode


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--small-disk", action="store_true")
    parser.add_argument("cases", nargs="*")
    args = parser.parse_args()
    name = f"gw-pg-test-{os.getpid()}-{secrets.token_hex(3)}"
    password = secrets.token_hex(16)
    docker("run", "-d", "--rm", "--name", name, "-e", "POSTGRES_USER=gw", "-e", f"POSTGRES_PASSWORD={password}",
           "-e", "POSTGRES_DB=gw", "-p", "127.0.0.1::5432", args.image)
    try:
        deadline = time.monotonic() + 60
        while True:
            ready = docker("exec", name, "pg_isready", "-U", "gw", "-d", "gw", "-h", "127.0.0.1", check=False)
            if ready.returncode == 0:
                break
            if time.monotonic() > deadline:
                print(f"FAIL postgres did not become ready: {ready.stdout}{ready.stderr}")
                return 1
            time.sleep(0.3)
        if args.small_disk:
            return in_container(name, password, args)
        port = docker("port", name, "5432/tcp").stdout.strip().splitlines()[0].rsplit(":", 1)[1]
        base = f"postgresql://gw:{password}@127.0.0.1:{port}"
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "GW_TEST_PG_URL": f"{base}/gw",
            "GW_TEST_PG_ADMIN_URL": f"{base}/postgres",
            "GW_TEST_PG_PAUSE": f"docker pause {name} >/dev/null",
            "GW_TEST_PG_UNPAUSE": f"docker unpause {name} >/dev/null",
        }
        result = subprocess.run([args.binary, *args.cases], env=env)
        return result.returncode
    finally:
        docker("rm", "-f", f"{name}-run", check=False)
        docker("unpause", name, check=False)
        docker("rm", "-f", name, check=False)


if __name__ == "__main__":
    sys.exit(main())
