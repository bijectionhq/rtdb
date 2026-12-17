"""Check the local MinIO runner's result accounting without a live provider."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


RUNNER = Path(__file__).with_name("s3-contract-minio.sh").resolve()
BLOB = "blob_store_contract_over_minio"
OPERATIONS = "blob_store_operations_over_minio_without_the_lifecycle_probe"
VERSIONS = "version_pagination_over_minio"
ERASURE = "exact_version_erasure_over_minio"
REGISTER = "register_contract_over_minio"


class MinioRunner(unittest.TestCase):
    def run_contract(self, mode):
        with tempfile.TemporaryDirectory() as work:
            for name, body in {
                "openssl": "exit 0",
                "curl": "exit 0",
                "minio": "exec sleep 30",
                "sandbox-exec": "exec sleep 30",
                "cargo": """
                    for arg do
                        case "$arg" in blob_store::minio_contract::*) test_name=$arg ;; esac
                    done
                    if [ "$RTDB_MINIO_BUCKET" = rtdb-blob-contract-operations ]; then
                        case "$MODE" in
                            missing) echo 'running 0 tests'; exit 0 ;;
                            wrong) test_name=other ;;
                            failed) echo 'provider failure'; exit 1 ;;
                        esac
                    fi
                    echo "test $test_name ... ok"
                """,
            }.items():
                path = Path(work, name)
                path.write_text("#!/bin/sh\nset -eu\n" + body + "\n")
                path.chmod(0o700)
            return subprocess.run(
                ["sh", str(RUNNER)],
                env={**os.environ, "PATH": work + os.pathsep + os.environ["PATH"], "MODE": mode, "TMPDIR": work},
                capture_output=True, text=True, timeout=10,
            )

    def test_exact_results_pass(self):
        result = self.run_contract("success")
        self.assertEqual(result.returncode, 0, result.stderr)
        for name in (BLOB, OPERATIONS, VERSIONS, ERASURE, REGISTER):
            self.assertIn("PASS " + name, result.stdout.splitlines())

    def test_failure_or_empty_selection_still_runs_remaining_contracts(self):
        for mode in ("missing", "wrong", "failed"):
            with self.subTest(mode=mode):
                result = self.run_contract(mode)
                self.assertEqual(result.returncode, 1)
                self.assertIn("FAIL " + OPERATIONS, result.stderr.splitlines())
                self.assertNotIn("PASS " + OPERATIONS, result.stdout.splitlines())
                self.assertIn("PASS " + VERSIONS, result.stdout.splitlines())
                self.assertIn("PASS " + ERASURE, result.stdout.splitlines())
                self.assertIn("PASS " + REGISTER, result.stdout.splitlines())
                if mode == "failed":
                    self.assertIn("provider failure", result.stdout)
