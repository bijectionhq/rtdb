"""Unit tests for RTDB DST runner DX: cache-safe env defaults, live Cargo progress, and error surfacing."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

_SPEC = importlib.util.spec_from_file_location("fleet_dx", Path(__file__).with_name("run-dst-fleet.py"))
assert _SPEC is not None and _SPEC.loader is not None
fleet = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(fleet)


class TestCacheSafeCargoEnv(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_darwin_sets_defaults_when_clt_exists_and_never_sets_target_dir(self) -> None:
        clt_dir = self.root / "CommandLineTools"
        clt_dir.mkdir()
        base = {"PATH": "/usr/bin"}
        result = fleet.cache_safe_cargo_env(
            base,
            use_sccache=True,
            system="Darwin",
            which_fn=lambda name: "/opt/homebrew/bin/sccache" if name == "sccache" else None,
            clt_dir=str(clt_dir),
        )
        self.assertEqual(base, {"PATH": "/usr/bin"})
        self.assertEqual(result["DEVELOPER_DIR"], str(clt_dir))
        self.assertEqual(result["RUSTC_WRAPPER"], "/opt/homebrew/bin/sccache")
        self.assertEqual(result["CARGO_INCREMENTAL"], "0")
        self.assertNotIn("CARGO_TARGET_DIR", result)
        self.assertNotIn("RUSTFLAGS", result)
        self.assertNotIn("CARGO_ENCODED_RUSTFLAGS", result)

    def test_darwin_skips_developer_dir_when_clt_dir_missing(self) -> None:
        missing = self.root / "no-clt"
        result = fleet.cache_safe_cargo_env(
            {},
            use_sccache=True,
            system="Darwin",
            which_fn=lambda name: "/usr/bin/sccache" if name == "sccache" else None,
            clt_dir=str(missing),
        )
        self.assertNotIn("DEVELOPER_DIR", result)
        self.assertEqual(result["RUSTC_WRAPPER"], "/usr/bin/sccache")
        self.assertEqual(result["CARGO_INCREMENTAL"], "0")

    def test_non_darwin_skips_developer_dir(self) -> None:
        clt_dir = self.root / "CommandLineTools"
        clt_dir.mkdir()
        result = fleet.cache_safe_cargo_env(
            {},
            use_sccache=False,
            system="Linux",
            which_fn=lambda _: "/usr/bin/sccache",
            clt_dir=str(clt_dir),
        )
        self.assertNotIn("DEVELOPER_DIR", result)
        self.assertNotIn("RUSTC_WRAPPER", result)
        self.assertEqual(result["CARGO_INCREMENTAL"], "0")

    def test_preserves_explicit_overrides_including_empty_rustc_wrapper(self) -> None:
        clt_dir = self.root / "CommandLineTools"
        clt_dir.mkdir()
        base = {
            "DEVELOPER_DIR": "/Applications/Xcode.app/Contents/Developer",
            "RUSTC_WRAPPER": "",
            "CARGO_INCREMENTAL": "1",
        }
        result = fleet.cache_safe_cargo_env(
            base,
            use_sccache=True,
            system="Darwin",
            which_fn=lambda name: "/opt/homebrew/bin/sccache" if name == "sccache" else None,
            clt_dir=str(clt_dir),
        )
        self.assertEqual(result["DEVELOPER_DIR"], "/Applications/Xcode.app/Contents/Developer")
        self.assertIn("RUSTC_WRAPPER", result)
        self.assertEqual(result["RUSTC_WRAPPER"], "")
        self.assertEqual(result["CARGO_INCREMENTAL"], "1")

    def test_defaults_cargo_incremental_zero_even_without_sccache(self) -> None:
        result = fleet.cache_safe_cargo_env(
            {"RUSTC_WRAPPER": ""},
            use_sccache=True,
            system="Linux",
            which_fn=lambda _: None,
        )
        self.assertEqual(result["RUSTC_WRAPPER"], "")
        self.assertEqual(result["CARGO_INCREMENTAL"], "0")

        no_sccache_env: dict[str, str] = {}
        fleet.apply_sccache_env(no_sccache_env, use_sccache=False, which_fn=lambda _: "/usr/bin/sccache")
        self.assertNotIn("RUSTC_WRAPPER", no_sccache_env)
        self.assertEqual(no_sccache_env["CARGO_INCREMENTAL"], "0")


class TestCargoBuildStreamingAndDiagnostics(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_stream_cargo_build_lines_throttled_progress_and_executables(self) -> None:
        raw_lines = ["   Compiling rtdb-host v0.1.0\n"]
        for idx in range(1, 56):
            crate = f"crate-{idx}" if idx != 55 else "sim"
            msg = {
                "reason": "compiler-artifact",
                "target": {"name": crate, "kind": ["test"] if idx == 55 else ["lib"]},
                "executable": f"/target/dst/deps/{crate}" if idx == 55 else None,
            }
            raw_lines.append(json.dumps(msg) + "\n")

        ticks = iter([float(i) * 0.1 for i in range(200)])
        progress = io.StringIO()
        summary = fleet.stream_cargo_build_lines(
            raw_lines,
            label="sim",
            progress_out=progress,
            progress_interval=5.0,
            artifact_interval=25,
            clock=lambda: next(ticks),
        )
        self.assertEqual(summary["artifacts"], 55)
        self.assertEqual(summary["latest"], "sim")
        self.assertEqual(summary["executables"], {"sim": Path("/target/dst/deps/sim")})
        self.assertEqual(summary["errors"], [])

        progress_lines = progress.getvalue().strip().splitlines()
        self.assertEqual(len(progress_lines), 2)
        self.assertIn("[build sim]", progress_lines[0])
        self.assertIn("25 crates built (latest: crate-25)", progress_lines[0])
        self.assertIn("50 crates built (latest: crate-50)", progress_lines[1])

    def test_stream_cargo_build_lines_time_throttle_and_error_cap(self) -> None:
        raw_lines = [
            json.dumps({"reason": "compiler-artifact", "target": {"name": "dep-a"}}) + "\n",
            json.dumps({"reason": "compiler-artifact", "target": {"name": "rtdb-host"}}) + "\n",
            json.dumps({
                "reason": "compiler-message",
                "message": {"level": "warning", "rendered": "warning: unused import\n"},
            }) + "\n",
        ]
        for i in range(1, 8):
            raw_lines.append(
                json.dumps({
                    "reason": "compiler-message",
                    "message": {
                        "level": "error",
                        "message": f"boom {i}",
                        "rendered": f"error[E0425]: boom {i}\n --> rust/src/lib.rs:{i}:1\n",
                    },
                }) + "\n"
            )
        times = iter([0.0, 2.0, 6.0, 7.0])
        progress = io.StringIO()
        summary = fleet.stream_cargo_build_lines(
            raw_lines,
            label="sim,sim_model",
            progress_out=progress,
            progress_interval=5.0,
            artifact_interval=25,
            max_errors=5,
            clock=lambda: next(times),
        )
        self.assertEqual(summary["artifacts"], 2)
        self.assertIn("[build sim,sim_model] 6s: 2 crates built (latest: rtdb-host)", progress.getvalue())
        self.assertEqual(len(summary["errors"]), 5)
        self.assertEqual(summary["total_errors"], 7)
        self.assertIn("error[E0425]: boom 1", summary["errors"][0])
        self.assertIn("error[E0425]: boom 5", summary["errors"][4])
        self.assertFalse(any("warning:" in e for e in summary["errors"]))

    def test_build_test_binaries_streams_progress_and_returns_executables(self) -> None:
        fake_bin = self.root / "sim-bin"
        fake_bin.write_text("#!/bin/sh\nexit 0\n")
        emitter = self.root / "fake_cargo.py"
        emitter.write_text(
            "import json, sys\n"
            "assert '--message-format=json-render-diagnostics' in sys.argv\n"
            "sys.stderr.write('   Compiling dep-a v0.1.0\\n')\n"
            "sys.stderr.flush()\n"
            "print(json.dumps({'reason': 'compiler-artifact', 'target': {'name': 'dep-a'}, 'executable': None}), flush=True)\n"
            f"print(json.dumps({{'reason': 'compiler-artifact', 'target': {{'name': 'sim'}}, 'executable': {str(fake_bin)!r}}}), flush=True)\n"
        )

        real_popen = subprocess.Popen

        def fake_popen(cmd, **kwargs):
            return real_popen([sys.executable, str(emitter), *cmd[1:]], **kwargs)

        out = io.StringIO()
        err = io.StringIO()
        with patch.dict(os.environ, {"RUSTC_WRAPPER": ""}, clear=True), \
                patch.object(fleet.subprocess, "Popen", side_effect=fake_popen), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            binaries = fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=False, use_fast_linker=False)

        self.assertEqual(binaries, {"sim": fake_bin})
        self.assertIn("[build sim]", err.getvalue())
        self.assertIn("2 crates built (latest: sim)", err.getvalue())

    def test_build_test_binaries_failure_surfaces_json_and_stderr_errors(self) -> None:
        fail_json = self.root / "fail_json.py"
        fail_json.write_text(
            "import json, sys\n"
            "print(json.dumps({'reason': 'compiler-artifact', 'target': {'name': 'dep-a'}}), flush=True)\n"
            "for i in range(1, 7):\n"
            "    print(json.dumps({\n"
            "        'reason': 'compiler-message',\n"
            "        'message': {\n"
            "            'level': 'error',\n"
            "            'rendered': f'error[E0425]: missing symbol_{i}\\n --> rust/host/src/lib.rs:{i}:5\\n',\n"
            "        },\n"
            "    }), flush=True)\n"
            "sys.exit(101)\n"
        )
        real_popen = subprocess.Popen

        def fake_popen_json(cmd, **kwargs):
            return real_popen([sys.executable, str(fail_json), *cmd[1:]], **kwargs)

        err1 = io.StringIO()
        with patch.dict(os.environ, {"RUSTC_WRAPPER": ""}, clear=True), \
                patch.object(fleet.subprocess, "Popen", side_effect=fake_popen_json), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err1):
            with self.assertRaises(SystemExit) as ctx1:
                fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=False, use_fast_linker=False)
        self.assertEqual(ctx1.exception.code, 101)
        text1 = err1.getvalue()
        self.assertIn("[build sim] failed (exit 101)", text1)
        self.assertIn("error[E0425]: missing symbol_1", text1)
        self.assertIn("error[E0425]: missing symbol_5", text1)
        self.assertNotIn("missing symbol_6", text1)
        self.assertIn("1 more error(s)", text1)

        # Fallback to plain stderr error lines when no JSON compiler-message errors exist.
        fail_stderr = self.root / "fail_stderr.py"
        fail_stderr.write_text(
            "import sys\n"
            "sys.stderr.write('error: failed to parse manifest at Cargo.toml\\n')\n"
            "sys.stderr.write('error[E0463]: can\\'t find crate for `missing`\\n')\n"
            "sys.exit(101)\n"
        )

        def fake_popen_stderr(cmd, **kwargs):
            return real_popen([sys.executable, str(fail_stderr), *cmd[1:]], **kwargs)

        err2 = io.StringIO()
        with patch.dict(os.environ, {"RUSTC_WRAPPER": ""}, clear=True), \
                patch.object(fleet.subprocess, "Popen", side_effect=fake_popen_stderr), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err2):
            with self.assertRaises(SystemExit) as ctx2:
                fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=False, use_fast_linker=False)
        self.assertEqual(ctx2.exception.code, 101)
        text2 = err2.getvalue()
        self.assertIn("error: failed to parse manifest at Cargo.toml", text2)
        self.assertIn("error[E0463]: can't find crate for `missing`", text2)

        # Fallback to non-error stderr tail (e.g. linker crash without error: prefix).
        fail_raw = self.root / "fail_raw.py"
        fail_raw.write_text(
            "import sys\n"
            "sys.stderr.write('ld: symbol(s) not found for architecture arm64\\n')\n"
            "sys.exit(1)\n"
        )

        def fake_popen_raw(cmd, **kwargs):
            return real_popen([sys.executable, str(fail_raw), *cmd[1:]], **kwargs)

        err3 = io.StringIO()
        with patch.dict(os.environ, {"RUSTC_WRAPPER": ""}, clear=True), \
                patch.object(fleet.subprocess, "Popen", side_effect=fake_popen_raw), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err3):
            with self.assertRaises(SystemExit) as ctx3:
                fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=False, use_fast_linker=False)
        self.assertEqual(ctx3.exception.code, 1)
        self.assertIn("ld: symbol(s) not found for architecture arm64", err3.getvalue())


if __name__ == "__main__":
    unittest.main()
