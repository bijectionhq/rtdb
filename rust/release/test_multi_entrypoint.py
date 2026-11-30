import json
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


class AssignedWriterEntrypointTests(unittest.TestCase):
    def launch(self, standalone=True):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binary = root / "rtdb-multi"
            binary.write_text(
                '#!/bin/sh\n'
                'set -eu\n'
                'test -z "${RTDB_WRITER_ASSIGNMENT+x}"\n'
                'while [ "$1" != --writer-assignment ]; do shift; done\n'
                'cat "$2"\n'
            )
            binary.chmod(0o700)
            container = {"Networks": [{"NetworkMode": "awsvpc", "IPv4Addresses": ["10.0.0.7"]}]}
            task = {
                "TaskARN": "arn:aws:ecs:eu-north-1:123456789012:task/cell/00000000000000000000000000000001",
                "AvailabilityZone": "eu-north-1b",
                "LaunchType": "FARGATE",
            }
            if not standalone:
                task["ServiceName"] = "rtdb-node"
            assignment = {"authority": "authority", "task_arn": "injected", "zone": "injected"}
            curl = root / "curl"
            curl.write_text(
                '#!/bin/sh\n'
                'case "$5" in\n'
                f'  fixture/task) printf "%s" {shlex.quote(json.dumps(task))} ;;\n'
                f'  fixture) printf "%s" {shlex.quote(json.dumps(container))} ;;\n'
                '  *) exit 2 ;;\n'
                'esac\n'
            )
            curl.chmod(0o700)
            script = Path(__file__).with_name("multi-entrypoint.sh").read_text()
            script = script.replace("/usr/local/bin/rtdb-multi", shlex.quote(str(binary)))
            script = script.replace("/tmp/rtdb-installation.XXXXXXXX", str(root / "rtdb-installation.XXXXXXXX"))
            launched = subprocess.run(
                ["/bin/sh", "-c", script, "multi-entrypoint", "node"],
                cwd=root,
                env={
                    "PATH": str(root) + os.pathsep + os.environ.get("PATH", os.defpath),
                    "RTDB_CONFIGURATION": "config",
                    "RTDB_CELL_SECRET": "cell-secret",
                    "ECS_CONTAINER_METADATA_URI_V4": "fixture",
                    "RTDB_WRITER_ASSIGNMENT": json.dumps(assignment),
                },
                capture_output=True,
                text=True,
                check=True,
            )
            return json.loads(launched.stdout), task

    def test_writer_gets_its_provider_task_identity_and_zone(self):
        assignment, task = self.launch()
        self.assertEqual(assignment, {"authority": "authority", "task_arn": task["TaskARN"], "zone": task["AvailabilityZone"]})

    def test_writer_refuses_pooled_service(self):
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            self.launch(standalone=False)
        self.assertIn("Expected exact standalone ECS task and zone", raised.exception.stderr)
