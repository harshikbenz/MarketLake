"""Exercise download failure paths offline without replacing the pinned digests."""

import os
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory


class JarDownload(unittest.TestCase):
    def check_rejected(self, rate_limited):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            stub = base / "curl"
            stub.write_text("""#!/bin/bash
for arg in "$@"; do
    case "$arg" in
        https://repo.maven.apache.org/*)
            echo primary >> calls
            if [[ "$RATE_LIMIT" == 1 ]]; then exit 22; fi ;;
        https://maven-central.storage-download.googleapis.com/*)
            echo mirror >> calls ;;
    esac
done
printf 'damaged' > "${!#}"
""")
            stub.chmod(0o700)
            env = dict(
                os.environ,
                PATH=tmp + os.pathsep + os.environ["PATH"],
                RATE_LIMIT=str(int(rate_limited)),
            )
            result = subprocess.run(
                ["bash", "scripts/delta_jars.sh", tmp], env=env, capture_output=True, text=True
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertIn("FAILED", result.stderr)
            self.assertFalse(list(base.glob("*.jar")))
            return (base / "calls").read_text().splitlines()

    def test_mirror_after_transport_error_still_requires_checksum(self):
        self.assertEqual(self.check_rejected(True), ["primary", "mirror"])

    def test_corrupt_primary_is_not_retried_as_transport_failure(self):
        self.assertEqual(self.check_rejected(False), ["primary"])
