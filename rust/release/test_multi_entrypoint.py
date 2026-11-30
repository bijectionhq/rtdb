import os
import shlex
import subprocess
import tempfile
import unittest
from pathlib import Path


class ReaperEntrypointTests(unittest.TestCase):
    def launch(self, configuration, **recovery):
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
                ["/bin/sh", "-c", script, "multi-entrypoint", "reaper", "--directory", "local"],
                cwd=root,
                env={
                    "PATH": os.defpath,
                    "RTDB_ACTIVATION_JOURNAL": "/run/activation.json",
                    "RTDB_CELL_SECRET": "cell-secret",
                    "RTDB_CONFIGURATION": configuration,
                    **recovery,
                },
                capture_output=True,
                text=True,
                check=True,
            )
            run_dir, = root.glob("rtdb-recovery.*")
            files = {file.name: file.read_text() for file in run_dir.iterdir()}
            return launched.stdout.splitlines(), files

    def test_application_reaper_uses_signed_configuration(self):
        configuration = "journal: /run/application.json\n"
        arguments, files = self.launch(configuration)
        self.assertEqual(arguments, ["reaper", "--config", "config.yaml", "--cell-secret", "cell.secret", "--directory", "local"])
        self.assertEqual(files, {"config.yaml": configuration, "cell.secret": "cell-secret"})

    def test_reaper_refuses_classic_recovery_credentials(self):
        configuration = "server:\n  port: 7444\n"
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            self.launch(configuration, RTDB_RECOVERY_TOKEN="token", RTDB_TLS_KEYSTORE="dGxz")
        self.assertEqual(raised.exception.returncode, 1)
        self.assertIn("--application-recovery-config", raised.exception.stderr)
        self.assertNotIn("token", raised.exception.stderr)
