import base64
import json
import os
import shlex
import subprocess
import tempfile
import unittest
from pathlib import Path


class MultiEntrypointTests(unittest.TestCase):
    def launch(self, *arguments, **environment):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binary = root / "rtdb"
            binary.write_text(
                '#!/bin/sh\n'
                'set -eu\n'
                'test -z "${RTDB_CONFIGURATION+x}${RTDB_TRUST+x}${RTDB_CERTIFICATE+x}${RTDB_PRIVATE_KEY+x}"\n'
                'printf "%s\\n" "$@"\n'
            )
            binary.chmod(0o700)
            container = {"Networks": [{"NetworkMode": "awsvpc", "IPv4Addresses": ["10.0.0.7"]}]}
            curl = root / "curl"
            curl.write_text(
                '#!/bin/sh\n'
                'case "$5" in\n'
                f'  fixture) printf "%s" {shlex.quote(json.dumps(container))} ;;\n'
                '  *) exit 2 ;;\n'
                'esac\n'
            )
            curl.chmod(0o700)
            script = Path(__file__).with_name("multi-entrypoint.sh").read_text()
            script = script.replace("/usr/local/bin/rtdb", shlex.quote(str(binary)))
            script = script.replace("/tmp/rtdb.XXXXXXXX", str(root / "rtdb.XXXXXXXX"))
            launched = subprocess.run(
                ["/bin/sh", "-c", script, "multi-entrypoint", *arguments],
                cwd=root,
                env={"PATH": str(root) + os.pathsep + os.environ.get("PATH", os.defpath), **environment},
                capture_output=True,
                text=True,
                check=True,
            )
            directories = list(root.glob("rtdb.*"))
            files = {file.name: file.read_bytes() for directory in directories for file in directory.iterdir()}
            prefix = str(directories[0]) + "/" if directories else ""
            return [argument.replace(prefix, "") for argument in launched.stdout.splitlines()], files

    def test_node_gets_its_identity_configuration_and_task_address_as_files(self):
        arguments, files = self.launch(
            "node", "--table", "dynamodb:cell",
            RTDB_TRUST="trust", RTDB_CERTIFICATE="certificate", RTDB_PRIVATE_KEY=base64.b64encode(b"key").decode(),
            RTDB_CONFIGURATION="config", ECS_CONTAINER_METADATA_URI_V4="fixture",
        )
        self.assertEqual(arguments, [
            "node", "--advertise-host", "10.0.0.7", "--config", "config.yaml",
            "--certificate", "certificate.pem", "--private-key", "private-key.der", "--trust", "trust.pem",
            "--table", "dynamodb:cell",
        ])
        self.assertEqual(files, {"trust.pem": b"trust", "certificate.pem": b"certificate", "private-key.der": b"key", "config.yaml": b"config"})

    def test_worker_without_ecs_uses_an_identity_url(self):
        arguments, files = self.launch("worker", "--identity-url", "https://identity", RTDB_TRUST="trust", RTDB_CONFIGURATION="config")
        self.assertEqual(arguments, ["worker", "--config", "config.yaml", "--trust", "trust.pem", "--identity-url", "https://identity"])
        self.assertEqual(files, {"trust.pem": b"trust", "config.yaml": b"config"})

    def test_ingress_gets_only_the_public_trust_anchor(self):
        arguments, files = self.launch(
            "ingress", "--cell", "cell-a",
            RTDB_TRUST="trust", RTDB_CONFIGURATION="config", RTDB_CERTIFICATE="ignored", ECS_CONTAINER_METADATA_URI_V4="fixture",
        )
        self.assertEqual(arguments, ["ingress", "--trust", "trust.pem", "--cell", "cell-a"])
        self.assertEqual(files, {"trust.pem": b"trust"})

    def test_certificate_without_private_key_is_refused(self):
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            self.launch("node", RTDB_CERTIFICATE="certificate")
        self.assertIn("Missing private key", raised.exception.stderr)

    def test_other_commands_pass_through(self):
        arguments, files = self.launch("drain", "--control", "[::1]:3006", "--pool", "orders", "--node", "00000000-0000-4000-8000-000000000001")
        self.assertEqual(arguments, ["drain", "--control", "[::1]:3006", "--pool", "orders", "--node", "00000000-0000-4000-8000-000000000001"])
        self.assertEqual(files, {})


if __name__ == "__main__":
    unittest.main()
