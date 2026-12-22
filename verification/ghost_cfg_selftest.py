"""Fixtures of `ghost_cfg.py`: each rule on code that breaks it and on the ghost code it must accept."""

from __future__ import annotations

from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ghost_cfg  # noqa: E402
from ghost_cfg import BUILDS, UNPINNED, Finding, Program, absent, compare, judge, load_exemptions, pin  # noqa: E402

GHOST = "#[cfg(verus_keep_ghost)]"
SHIPPED = "#[cfg(not(verus_keep_ghost))]"


def read(file: str, text: str):
    return {build: Program(file, text).items(build) for build in BUILDS}


def found(text: str) -> list[tuple[str, str, tuple[str, ...]]]:
    return [(item.rule, item.item, item.builds) for item in compare("src/a.rs", read("src/a.rs", text), ())]


BOTH = "mounted", "cargo"


class GhostCfgTest(unittest.TestCase):
    def assert_same(self, text: str) -> None:
        self.assertEqual(found(text), [], text)

    def assert_finds(self, text: str, *expected: tuple[str, str, tuple[str, ...]]) -> None:
        self.assertEqual(found(text), list(expected), text)

    def test_ghost_code_is_not_a_difference(self) -> None:
        self.assert_same(f"""
            {GHOST} use vstd::prelude::*;
            pub struct Round<M> {{ opened: u64, members: Vec<M>, {GHOST} closed: Ghost<u64>, }}
            #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 1))]
            fn step<T, {GHOST} V>(
                a: u64, {GHOST} model: Ghost<Map<T, V>>, {GHOST} open: &mut Ghost<nat>,
            ) -> u64 {{
                {GHOST} proof! {{ assert(a == a); }}
                {GHOST} proof_decl! {{ let ghost before = a; }}
                {GHOST} let seen = verus_exec_expr! {{ Ghost(a) }};
                {GHOST} let mut cost = *open;
                {GHOST} {{ cost = verus_exec_expr!(Ghost(1)); }}
                {GHOST} ::vstd::prelude::ensures(|r: u64| r == a);
                let made = Round {{ opened: a, members: vec![], {GHOST} closed: seen, }};
                next(a, {GHOST} model, {GHOST} &mut cost, {GHOST} ::vstd::prelude::verus_exec_expr!(Ghost(a)))
            }}
        """)

    def test_a_macro_after_an_opening_brace_keeps_the_brace(self) -> None:
        self.assert_same(f"fn a() {{ {{ ::vstd::prelude::proof! {{ assert(true); }} b(); }} }}")
        words = Program("a.rs", "fn a() { ::vstd::prelude::proof! { x(); } b(); }").items("cargo")[0].text
        self.assertEqual("".join(words), "fna(){b();}")

    def test_an_executable_statement_under_the_cfg_is_a_difference(self) -> None:
        for statement in ("let before = a;", "let _ = rows.len();", "a += 1;", "check(a);", "if a > 1 { return a; }"):
            with self.subTest(statement):
                self.assert_finds(f"fn step(mut a: u64) -> u64 {{ {GHOST} {statement} a }}",
                                  ("differs", "step", BOTH))

    def test_a_ghost_name_of_another_function_does_not_hide_a_statement(self) -> None:
        self.assert_finds(f"""
            fn one({GHOST} seen: Ghost<u64>) {{}}
            fn two(seen: u64) {{ {GHOST} let kept = seen; }}
        """, ("differs", "two", BOTH))

    def test_two_bodies(self) -> None:
        self.assert_finds(f"{SHIPPED} fn now() -> u64 {{ clock() }} {GHOST} fn now() -> u64 {{ 0 }}",
                          ("differs", "now", BOTH))
        self.assert_same(f"{SHIPPED} fn now() -> u64 {{ clock() }} "
                         f"{GHOST} #[verifier::external_body] fn now() -> u64 {{ 0 }}")

    def test_an_executable_parameter(self) -> None:
        self.assert_finds(f"fn trim(end: u64, {GHOST} start: u64) {{}}", ("differs", "trim", BOTH))

    def test_a_stand_in_for_the_mounted_build_alone(self) -> None:
        self.assert_finds("""
            #[cfg(any(not(verus_keep_ghost), feature = "verus"))] fn at() -> u64 { store::now() }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))] fn at() -> u64 { 0 }
        """, ("differs", "at", ("mounted",)))

    def test_verified_code_that_does_not_ship(self) -> None:
        self.assert_finds(f"{GHOST} fn admits() -> bool {{ true }}", ("unshipped", "admits", BOTH))
        self.assert_finds("#[cfg(any(test, verus_keep_ghost))] const LIMIT: u64 = 1;", ("unshipped", "LIMIT", BOTH))
        self.assert_same(f"{GHOST} verus! {{ spec fn a() -> int {{ 1 }} proof fn b() {{}} }}")
        self.assert_same(f"{SHIPPED} fn unverified() {{}}")
        self.assert_same("#[cfg(test)] fn case() {}")

    def test_a_function_inside_the_macro(self) -> None:
        contract = "fn a(x: u64) -> (out: u64) ensures out == x, { x }"
        self.assert_same(f"{SHIPPED} fn a(x: u64) -> u64 {{ x }} {GHOST} verus! {{ {contract} }}")
        self.assert_finds(f"{SHIPPED} fn a(x: u64) -> u64 {{ x + 1 }} {GHOST} verus! {{ {contract} }}",
                          ("differs", "a", BOTH))

    def test_types(self) -> None:
        self.assert_finds(f"struct Row {{ id: u64, {GHOST} at: u64 }}", ("shape", "Row", BOTH))
        self.assert_same(f"{SHIPPED} pub(crate) struct Row(u64); {GHOST} pub struct Row(u64);")
        self.assert_finds("#[cfg_attr(verus_keep_ghost, derive(Clone))] struct Row(u64);", ("derive", "Row", BOTH))
        self.assert_same(f"""
            #[cfg_attr(verus_keep_ghost, derive(Clone))] struct Row(u64);
            {SHIPPED} impl Clone for Row {{ fn clone(&self) -> Self {{ Row(self.0) }} }}
        """)

    def test_imports(self) -> None:
        self.assert_same(f"{SHIPPED} use store::Row; {GHOST} use super::model::Row;")
        self.assert_finds(f"{SHIPPED} use store::Row; {GHOST} use model::Line as Row;", ("import", "Row", BOTH))

    def test_a_name_that_only_verus_imports(self) -> None:
        self.assert_finds(f"{GHOST} use store::Row; fn a(row: Row) {{}}", ("leak", "Row", BOTH))
        self.assert_same(f"{GHOST} use store::Row; fn a() {{ use store::Row; b(Row(1)) }}")
        self.assert_same(f"{GHOST} use store::Row; use store::*; fn a(row: Row) {{}}")

    def test_cfg_as_a_value(self) -> None:
        self.assert_finds("fn a() { if cfg!(verus_keep_ghost) { b() } }", ("cfg-macro", "cfg!", ("production",)))

    def test_modules(self) -> None:
        self.assert_finds(f'{SHIPPED} mod clock; {GHOST} #[path = "model.rs"] mod clock;', ("module", "clock", BOTH))

    def test_a_file_is_absent_only_where_no_parent_loads_it(self) -> None:
        files = {
            "src/lib.rs": read("src/lib.rs", f"{GHOST} mod model; {SHIPPED} mod shell; mod units;"),
            "src/model.rs": read("src/model.rs", f'{GHOST} #[path = "units.rs"] mod units;'),
            "src/shell.rs": read("src/shell.rs", "mod inner;"),
            "src/shell/inner.rs": read("src/shell/inner.rs", ""),
            "src/units.rs": read("src/units.rs", ""),
        }
        gone = absent(files, ())
        self.assertEqual(gone["src/model.rs"], {"production"})
        self.assertEqual(gone["src/shell/inner.rs"], {"mounted", "cargo"})
        self.assertEqual(gone["src/units.rs"], set())
        self.assertEqual(absent(files, {"src/shell/inner.rs"})["src/shell/inner.rs"], {"cargo"})

    def test_reviews(self) -> None:
        findings = [Finding("a.rs", 1, "differs", "step", "one", BOTH)]
        key = findings[0].key
        self.assertEqual(len(judge(findings, {})), 1)
        self.assertIn("run --pin", judge(findings, {key: (UNPINNED, "why")})[0])
        with TemporaryDirectory() as folder:
            table = Path(folder) / "ghost_cfg.tsv"
            table.write_text(pin(findings, {key: (UNPINNED, "why")}), encoding="utf-8")
            pinned, problems = load_exemptions(table)
            self.assertEqual(problems, [])
            self.assertEqual(judge(findings, pinned), [])
            changed = [Finding("a.rs", 1, "differs", "step", "two", BOTH)]
            self.assertIn("changed", judge(changed, pinned)[0])
            table.write_text(pin(changed, pinned), encoding="utf-8")
            self.assertEqual(load_exemptions(table)[0], pinned)
            self.assertIn("matches nothing", judge([], pinned)[0])
            table.write_text(table.read_text() + "a.rs\tstep\tdiffers\tx\t\n", encoding="utf-8")
            self.assertEqual(len(load_exemptions(table)[1]), 1)

    def test_the_repository_table_is_well_formed(self) -> None:
        self.assertEqual(load_exemptions(ghost_cfg.EXEMPTIONS)[1], [])


def run_selftest() -> None:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(GhostCfgTest)
    if not unittest.TextTestRunner(verbosity=0).run(suite).wasSuccessful():
        raise AssertionError("ghost_cfg self-test failed")


if __name__ == "__main__":
    unittest.main()
