import os
import shlex
import subprocess
import tempfile
import unittest
from pathlib import Path


class ReaperEntrypointTests(unittest.TestCase):
    def launch(self, *options, **recovery):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binary = root / "rtdb-multi"
            binary.write_text(
                '#!/bin/sh\n'
                'set -eu\n'
                'test -z "${RTDB_CONFIGURATION+x}${RTDB_CELL_SECRET+x}${RTDB_RECOVERY_TOKEN+x}${RTDB_TLS_KEYSTORE+x}"\n'
                'test "$RTDB_ACTIVATION_JOURNAL" = /run/activation.json\n'
                'printf "%s\\n" "$@"\n'
            )
            binary.chmod(0o700)
            script = Path(__file__).with_name("multi-entrypoint.sh").read_text()
            script = script.replace("/usr/local/bin/rtdb-multi", shlex.quote(str(binary)))
            script = script.replace("/tmp/rtdb-recovery.XXXXXXXX", str(root / "rtdb-recovery.XXXXXXXX"))
            launched = subprocess.run(
                ["/bin/sh", "-c", script, "multi-entrypoint", "reaper", "--directory", "local", *options],
                cwd=root,
                env={
                    "PATH": os.defpath,
                    "RTDB_ACTIVATION_JOURNAL": "/run/activation.json",
                    "RTDB_CELL_SECRET": "cell-secret",
                    **recovery,
                },
                capture_output=True,
                text=True,
                check=True,
            )
            run_dir, = root.glob("rtdb-recovery.*")
            files = {file.name: file.read_text() for file in run_dir.iterdir()}
            return launched.stdout.splitlines(), files

    def test_application_reaper_uses_mounted_configuration(self):
        options = ["--config", "/run/rtdb/signed/reaper.yaml"]
        arguments, files = self.launch(*options)
        self.assertEqual(arguments, ["reaper", "--cell-secret", "cell.secret", "--directory", "local", *options])
        self.assertEqual(files, {"cell.secret": "cell-secret"})

    def test_application_reaper_forwards_mounted_recovery_profile(self):
        options = [
            "--config", "/run/rtdb/signed/reaper.yaml",
            "--application-recovery-config", "/run/rtdb/signed/application-recovery.json",
            "--storage-root", "s3://application-objects?region=us-east-1",
        ]
        arguments, files = self.launch(*options)
        self.assertEqual(arguments, ["reaper", "--cell-secret", "cell.secret", "--directory", "local", *options])
        self.assertEqual(files, {"cell.secret": "cell-secret"})

    def test_reaper_refuses_classic_recovery_credentials(self):
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            self.launch(RTDB_RECOVERY_TOKEN="token", RTDB_TLS_KEYSTORE="dGxz")
        self.assertEqual(raised.exception.returncode, 1)
        self.assertIn("--application-recovery-config", raised.exception.stderr)
        self.assertNotIn("token", raised.exception.stderr)
