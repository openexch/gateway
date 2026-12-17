"""Exercise package.py stage and manifest entirely on local fixtures."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("package.py")
SHA = "a" * 40
FEATURE = "market-catalog-v1"


class CatalogPackageTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def package(self, *args, sha=SHA, error=None):
        run = subprocess.run([sys.executable, "-I", SCRIPT, *args], cwd=self.root, capture_output=True, text=True,
                             env=dict(os.environ, SOURCE_SHA=sha))
        if error:
            self.assertNotEqual(0, run.returncode)
            self.assertIn(error, run.stderr)
        else:
            self.assertEqual(0, run.returncode, run.stderr)

    def manifest(self, error=None):
        self.package("manifest", "--pkg", "pkg", "--repo", "gateway", "--sha", SHA, "--short-sha", SHA[:8],
                     "--ref", "refs/heads/main", "--channel", "edge", "--built-at", "2026-01-01T00:00:00Z",
                     "--run-id", "1", "--money-version", "12", "--money-sha256", "f" * 64,
                     "--arch", "amd64", "--arch", "arm64", error=error)
        path = self.root / "pkg/files/manifest.json"
        if error:
            self.assertFalse(path.exists())
        else:
            return json.loads(path.read_text()).get("features", [])

    def test_both_architectures_support_catalog(self):
        self.stage("amd64")
        self.stage("arm64")
        self.assertIn(FEATURE, self.manifest())

    def test_dispatch_building_older_revision(self):
        self.stage("amd64", catalog=False)
        self.stage("arm64", catalog=False)
        self.assertNotIn(FEATURE, self.manifest())

    def test_mixed_architectures(self):
        self.stage("amd64")
        self.stage("arm64", catalog=False)
        self.manifest(error="other settings or features")

    def stage(self, arch, catalog=True, marketdata_sha=SHA):
        binaries = ["oe-gateway", "oe-stream", "oe-projector", "oe-marketdata"]
        reported = []
        for binary in binaries:
            (self.root / binary).write_text(binary)
            sha = marketdata_sha if binary == "oe-marketdata" else SHA
            reported += ["--reported", f"{binary}={sha}"]
        features = [FEATURE, "ready-edge"] if catalog else ["ready-edge"]
        (self.root / "describe.json").write_text(json.dumps(
            {"settings": ["GATEWAY_DRIVER_MODE"], "features": features}))
        self.package("stage", "--dist", ".", "--out", "pkg", "--files", " ".join(binaries),
                     "--goarch", arch, "--describe", "describe.json", *reported)

    def test_marketdata_build_must_match(self):
        self.stage("amd64")
        self.stage("arm64", marketdata_sha="b" * 40)
        self.manifest(error="oe-marketdata-linux-arm64 must report")


if __name__ == "__main__":
    unittest.main()
