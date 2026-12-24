#!/usr/bin/env python3
"""Cases for dst_shell_map.py: the reader of Rust text, and the states over two small repositories.

The same file in Bijection, RTDB and Logkeeper. It compiles nothing.

    python3 -B dst_shell_map_selftest.py
"""

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import dst_shell_map as tool  # noqa: E402

STORE = '''
use crate::ports::KeyPort;
pub struct Store { keys: Box<dyn KeyPort>, wal: Wal }
pub struct Wal { len: u64 }
impl Store {
    pub fn new(keys: Box<dyn KeyPort>) -> Self { Self { keys, wal: Wal { len: 0 } } }
    /// "a { brace" in a comment
    pub fn write(&mut self, bytes: &[u8]) -> u64 {
        let note = "} not a brace"; self.wal.flush(bytes); self.keys.unwrap_key(1); lease_left(2)
    }
    pub fn forgotten(&self) { self.wal.replay_wal() }
}
impl Wal {
    fn flush(&mut self, bytes: &[u8]) { file_sync_all(bytes) }
    fn replay_wal(&self) {}
}
impl Drop for Wal { fn drop(&mut self) { file_sync_all(&[]) } }
fn file_sync_all(bytes: &[u8]) { sync_all(bytes) }
fn lease_left(now: u64) -> u64 { now }
#[cfg_attr(verus_keep_ghost, verifier::external_body)]
fn hash_of(bytes: &[u8]) -> u64 { 0 }
#[cfg(test)]
mod tests { fn lease_left() {} }
'''
PORTS = '''
pub trait KeyPort { fn unwrap_key(&self, id: u64) -> u64; }
pub struct AwsKeys;
impl KeyPort for AwsKeys { fn unwrap_key(&self, id: u64) -> u64 { id } }
pub struct LocalKeys;
impl KeyPort for LocalKeys { fn unwrap_key(&self, id: u64) -> u64 { id } }
pub struct Hidden;
impl Hidden { pub fn settle_conflict(&self) {} }
pub fn hidden() -> impl Sized { Hidden }
'''
HARNESS = '''
use shop_core::{ports::LocalKeys, store::Store};
fn main() { run(1) }
fn run(seed: u64) {
    let mut store = Store::new(Box::new(LocalKeys));
    store.write(b"x"); crash_now(); let handle = shop_core::ports::hidden(); handle.settle_conflict();
}
fn crash_now() { disk_crash!(1) }
'''
CLASSIFIED = [
    ("core/src/store.rs", "flush", "shell"), ("core/src/store.rs", "drop", "shell"),
    ("core/src/store.rs", "file_sync_all", "shell"), ("core/src/store.rs", "lease_left", "shell"),
    ("core/src/store.rs", "replay_wal", "shell"), ("core/src/ports.rs", "unwrap_key", "shell"),
    ("core/src/store.rs", "gone", "shell"), ("core/src/store.rs", "write", "out-of-scope"),
]


def write(root: Path, files: dict):
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    subprocess.run(["git", "init", "-q"], cwd=root, check=True)


def estate(root: Path, name: str, files: dict, classified, harnesses, injectors, looks=r"sim_\w+\.rs$", excluded=(), host_only=()):
    rows = "".join(f"{p}\t{i}\t{s}\treviewed\n" for p, i, s in classified)
    write(root, {
        **files,
        "verification/census-scope.json": json.dumps({
            "name": name, "root": "..", "exclude": ["verification/"],
            "units": [{"prefix": "sim/", "tier": "out-of-scope", "reason": "harness"}]}),
        "verification/census-classified.tsv": "path\titem\tstatus\treason\n" + rows,
        "verification/dst-shell-map.json": json.dumps({
            "harness_files": looks, "harnesses": harnesses, "injectors": injectors, "not_harness": list(excluded),
            "host_only": list(host_only)}),
    })
    return root / "verification" / tool.CONFIG


def shop(root: Path, **changes) -> Path:
    options = {
        "harnesses": [{"name": "sim", "files": ["sim/src/main.rs"], "run": "cargo run"}],
        "injectors": [{"class": "crash_disk", "pattern": r"\bdisk_crash\b", "what": "a crash"}], **changes}
    return estate(root, "Shop", {
        "core/Cargo.toml": '[package]\nname = "shop-core"\n',
        "core/src/lib.rs": "pub mod ports; pub mod store;\n", "core/src/ports.rs": PORTS, "core/src/store.rs": STORE,
        "sim/Cargo.toml": '[package]\nname = "sim"\n[dependencies]\nshop-core = { path = "../core" }\n',
        "sim/src/main.rs": HARNESS}, CLASSIFIED, **options)


def built(*configs) -> tool.Map:
    return tool.Map([tool.Repo(c) for c in configs], 2)


CACHE = tempfile.TemporaryDirectory()
os.environ["XDG_CACHE_HOME"] = CACHE.name


class Reader(unittest.TestCase):
    def test_blank_keeps_offsets_and_drops_every_literal(self):
        text = 'a /* x /* { */ } */ b "\\"{" r#"}"# \'{\' \'a: &\'static str // {\n}'
        code = tool.blank(text)
        self.assertEqual(len(code), len(text))
        self.assertEqual([c for c in code if c in "{}"], ["}"])
        self.assertIn("'static str", code)

    def test_impl_headers(self):
        self.assertEqual(tool.impl_names("<T: Fn() -> u8> Port<T> for a::Real<T> where T: X "), ("Real", "Port"))
        self.assertEqual(tool.impl_names(" Real "), ("Real", ""))

    def test_imports(self):
        found = dict(tool.use_paths("a::{b::{self, C as D}, e::*, f}"))
        self.assertEqual(found, {"b": ("a", "b"), "D": ("a", "b", "C"), "*": ("a", "e"), "f": ("a", "f")})

    def test_arguments(self):
        for text, count in (("", 0), ("a, (b, c), [d; 2],", 3), ("|a, b| a", None), ("x: Map<A, B>, y: u8", 2)):
            self.assertEqual(tool.arity(text, 0, len(text)), count, text)

    def test_a_brace_of_a_contract_is_not_the_body(self):
        code = "fn f(x: u8) -> u8 ensures match x { 0 => true, _ => false }, { g(x) }\nfn h() {}"
        blocks, _, _ = tool.structure(code)
        self.assertEqual({b["name"]: code[b["open"]:b["end"]] for b in blocks}, {"f": "{ g(x) }", "h": "{}"})


class States(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.home = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.home.cleanup)
        cls.config = shop(Path(cls.home.name) / "shop")
        cls.map = built(cls.config)
        cls.by = {(r["type"], r["item"]): r for r in cls.map.rows}

    def state(self, owner, item):
        return self.by[(owner, item)]["state"]

    def test_a_shell_under_its_fault_is_mapped(self):
        self.assertEqual(self.state("Wal", "flush"), "mapped")
        self.assertEqual(self.state("", "file_sync_all"), "mapped")

    def test_a_drop_of_a_live_type_is_reached(self):
        self.assertEqual(self.state("Wal", "drop"), "mapped")

    def test_a_reached_clock_without_a_clock_fault_is_unfaulted(self):
        row = self.by[("", "lease_left")]
        self.assertEqual((row["state"], row["missing"]), ("unfaulted", ["clock"]))

    def test_an_uncalled_shell_is_unreached(self):
        self.assertEqual(self.state("Wal", "replay_wal"), "unreached")

    def test_a_port_reaches_only_the_adapter_that_a_harness_builds(self):
        self.assertEqual(self.state("AwsKeys", "unwrap_key"), "unreached")
        self.assertEqual(self.state("LocalKeys", "unwrap_key"), "unfaulted")

    def test_trusted_code_is_a_target_without_a_row(self):
        row = self.by[("", "hash_of")]
        self.assertEqual((row["status"], row["state"]), ("trusted", "unreached"))

    def test_only_reviewed_shells_and_trusted_code_are_targets(self):
        self.assertNotIn(("Store", "write"), self.by)
        self.assertEqual(sum(r["item"] == "lease_left" for r in self.map.rows), 1)

    def test_a_row_that_names_no_function_is_told(self):
        self.assertEqual(self.map.stale, ["Shop: core/src/store.rs gone"])

    def test_the_riskiest_comes_first_and_a_mapped_one_costs_nothing(self):
        risks = [r["risk"] for r in self.map.rows]
        self.assertEqual(risks, sorted(risks, reverse=True))
        self.assertEqual({r["risk"] for r in self.map.rows if r["state"] == "mapped"}, {0.0})
        self.assertEqual(self.map.rows[0]["type"], "AwsKeys")

    def test_every_output_mode_answers(self):
        for args in ([], ["--summary"], ["--uncovered"], ["--by-fault-class"], ["--json"],
                     ["--why", "core/src/store.rs::flush"], ["--check"]):
            with self.subTest(args=args), contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(tool.main(["--config", str(self.config), "--jobs", "2", *args]), 0)
                if args == ["--json"]:
                    self.assertEqual(len(json.loads(out.getvalue())["targets"]), len(self.map.rows))
                if args[:1] == ["--why"]:
                    self.assertIn("Store::write", out.getvalue())
                if args == ["--uncovered"]:
                    self.assertNotIn("lease_left", out.getvalue())


class Boundaries(unittest.TestCase):
    """Calls that the names allow and Cargo does not."""

    def states(self, files, harness=None, classified=(), host_only=()):
        with tempfile.TemporaryDirectory() as home:
            config = estate(Path(home) / "x", "X", files, classified,
                            [{"name": "h", "files": ["app/tests/sim_h.rs"], "run": "r", **(harness or {})}], [], host_only=host_only)
            m = built(config)
            self.assertEqual(m.errors, [])
            return {f"{r['path'].split('/')[0]} {r['item']}": r["state"] for r in m.rows}

    def test_shipped_code_calls_no_dev_dependency(self):
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n[dependencies]\nlow = "1"\n[dev-dependencies]\nkeeper = "1"\n',
            "app/src/lib.rs": "pub fn start(x: X) { x.settle_it() }",
            "low/Cargo.toml": '[package]\nname = "low"\n', "low/src/lib.rs": "pub struct L; impl L { pub fn settle_it(&self) {} }",
            "keeper/Cargo.toml": '[package]\nname = "keeper"\n',
            "keeper/src/lib.rs": "pub struct K; impl K { pub fn settle_it(&self) {} }",
            "app/tests/sim_h.rs": "use keeper::K; use low::L; fn go() { app::start(L) }"}
        rows = [(f"{c}/src/lib.rs", "settle_it", "shell") for c in ("low", "keeper")]
        self.assertEqual(self.states(files, classified=rows), {"low settle_it": "mapped", "keeper settle_it": "unreached"})

    def test_no_path_leads_through_a_test_or_another_target(self):
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n',
            "app/src/lib.rs": "pub fn start() { helper() }\npub fn deep() {}\npub fn other() {}\npub fn shared() {}\n"
                              "#[cfg(test)] mod tests { fn helper() { deep() } }",
            "app/tests/sim_h.rs": "mod support; use app::start; fn go() { start(); second(); support::common() }",
            "app/tests/support/mod.rs": "pub fn common() { app::shared() }",
            "app/tests/two.rs": "fn second() { app::other() }"}
        rows = [("app/src/lib.rs", n, "shell") for n in ("deep", "other", "shared")]
        self.assertEqual(self.states(files, classified=rows),
                         {"app deep": "unreached", "app other": "unreached", "app shared": "mapped"})

    def test_types_of_one_name_in_two_crates_stay_apart(self):
        port = "pub struct Slot; impl Drop for Slot { fn drop(&mut self) {} }"
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n[dependencies]\na = "1"\nb = "1"\n', "app/src/lib.rs": "",
            "a/Cargo.toml": '[package]\nname = "a"\n', "a/src/lib.rs": port,
            "b/Cargo.toml": '[package]\nname = "b"\n', "b/src/lib.rs": port,
            "app/tests/sim_h.rs": "use a::Slot; fn go() { let s = Slot; }"}
        rows = [(f"{c}/src/lib.rs", "drop", "shell") for c in "ab"]
        self.assertEqual(self.states(files, classified=rows), {"a drop": "mapped", "b drop": "unreached"})

    def test_a_port_reaches_an_adapter_above_its_caller(self):
        files = {
            "low/Cargo.toml": '[package]\nname = "low"\n',
            "low/src/lib.rs": "pub trait Spill { fn spill_page(&self); } pub fn join(s: &dyn Spill) { s.spill_page() }",
            "high/Cargo.toml": '[package]\nname = "high"\n[dependencies]\nlow = "1"\n',
            "high/src/lib.rs": "pub struct Files; impl low::Spill for Files { fn spill_page(&self) {} }",
            "other/Cargo.toml": '[package]\nname = "other"\n[dependencies]\nlow = "1"\n',
            "other/src/lib.rs": "pub struct Files; impl low::Spill for Files { fn spill_page(&self) {} }",
            "app/Cargo.toml": '[package]\nname = "app"\n[dependencies]\nlow = "1"\nhigh = "1"\n', "app/src/lib.rs": "",
            "app/tests/sim_h.rs": "use high::Files; use low::Spill; struct Fake; impl Spill for Fake { fn spill_page(&self) { "
                                  "high::note() } } fn go() { low::join(&Files) }"}
        rows = [(f"{c}/src/lib.rs", "spill_page", "shell") for c in ("high", "other")]
        self.assertEqual(self.states(files, classified=rows),
                         {"high spill_page": "unfaulted", "other spill_page": "unreached"})

    def test_a_conversion_needs_a_call_and_a_variant_is_no_type(self):
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n',
            "app/src/lib.rs": "pub struct Plan; impl From<u8> for Plan { fn from(x: u8) -> Self { one() } } fn one() -> Plan { Plan }\n"
                              "pub struct Name; impl From<u8> for Name { fn from(x: u8) -> Self { two() } } fn two() -> Name { Name }\n"
                              "pub struct Oops; impl Drop for Oops { fn drop(&mut self) {} }\npub enum Way { Oops }",
            "app/tests/sim_h.rs": "use app::{Name, Plan, Way}; fn go(p: &Plan) { let w = Way::Oops; } fn on() { let n: Name = 1.into(); }"}
        rows = [("app/src/lib.rs", n, "shell") for n in ("one", "two", "drop")]
        self.assertEqual(self.states(files, classified=rows),
                         {"app one": "unreached", "app two": "guessed", "app drop": "unreached"})

    def test_a_child_file_takes_the_names_of_its_parent_and_a_module_hands_on_a_function(self):
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n',
            "app/src/lib.rs": "pub mod ports; pub mod due; pub mod shelf;",
            "app/src/ports.rs": "pub trait Due { fn run_due(&self); }",
            "app/src/due.rs": "use crate::ports::Due; mod firing; pub struct Runner { pub due: Box<dyn Due> }",
            "app/src/due/firing.rs": "use super::*; impl Runner { pub fn fire(&self) { self.due.run_due(); crate::shelf::kept() } }",
            "app/src/shelf/mod.rs": "mod inner; pub use inner::kept;", "app/src/shelf/inner.rs": "pub fn kept() {}",
            "app/src/node.rs": "pub struct Node; impl crate::ports::Due for Node { fn run_due(&self) {} }",
            "app/tests/sim_h.rs": "use app::{due::Runner, node::Node}; fn go(r: Runner, n: Node) { r.fire() }"}
        rows = [("app/src/node.rs", "run_due", "shell"), ("app/src/shelf/inner.rs", "kept", "shell")]
        self.assertEqual(self.states(files, classified=rows), {"app run_due": "mapped", "app kept": "mapped"})

    def test_a_binary_beside_the_proofs_keeps_to_the_files_of_its_entry(self):
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n', "app/src/lib.rs": "pub fn one() {}\npub fn two() {}\npub fn three() {}",
            "verification/dst/Cargo.toml": '[package]\nname = "dst"\n[dependencies]\napp = "1"\n',
            "verification/dst/first.rs": "use shared::common; use second::step; fn main() { app::one(); common(); step() }",
            "verification/dst/shared.rs": "pub fn common() { app::two() }", "verification/dst/second.rs": "fn step() { app::three() }"}
        rows = [("app/src/lib.rs", n, "shell") for n in ("one", "two", "three")]
        entry = {"files": ["verification/dst/first.rs"], "support": ["verification/dst/shared.rs"]}
        other = {"name": "o", "files": ["verification/dst/second.rs"], "run": "r"}
        with tempfile.TemporaryDirectory() as home:
            m = built(estate(Path(home) / "x", "X", files, rows, [{"name": "h", "run": "r", **entry}, other], []))
            self.assertEqual({r["item"]: r["harnesses"] for r in m.rows}, {"one": ["X h"], "two": ["X h"], "three": ["X o"]})

    def test_a_plan_behind_a_type_parameter_and_a_port_behind_a_field(self):
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n', "app/src/lib.rs": "pub mod walk; pub mod custody; pub mod hub;",
            "app/src/walk.rs": "pub trait Plan { fn step_on(x: u8); } pub struct Mine; impl Plan for Mine { fn step_on(x: u8) { mine() } }\n"
                               "fn mine() {}\npub fn walk<P: Plan, F: Fn(u8) -> bool>(x: u8, f: F) { P::step_on(x) }",
            "app/src/custody.rs": "pub trait Duty { fn settle_duty(&self); } pub struct Local; impl Duty for Local { fn settle_duty(&self) {} }",
            "app/src/hub.rs": "pub struct Hub { pub duty: Box<dyn crate::custody::Duty>, pub fields: Vec<u8> }\nimpl Hub { "
                              "pub fn turn(&self) { settle(self.duty.as_ref()) } pub fn feed(&self) { self.fields.iter().next(); } }\n"
                              "fn other(f: &Feed) {}\npub struct Feed; impl Feed { pub fn next(&self) {} }",
            "app/src/hub/late.rs": "", "app/src/port_user.rs": "pub fn settle_all(h: &crate::hub::Hub) { h.duty.settle_duty() }",
            "app/tests/sim_h.rs": "use app::{custody::Local, hub::{Hub, Feed}, port_user, walk::{Mine, walk}};\nfn go(h: Hub, l: Local) { "
                                  "walk::<Mine, _>(1, |x| true); port_user::settle_all(&h); h.feed() } fn made(f: Feed) {}"}
        rows = [("app/src/walk.rs", "mine", "shell"), ("app/src/custody.rs", "settle_duty", "shell"), ("app/src/hub.rs", "next", "shell")]
        self.assertEqual(self.states(files, classified=rows),
                         {"app mine": "mapped", "app settle_duty": "mapped", "app next": "guessed"})

    def test_a_parameter_hides_a_function_of_its_name(self):
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n', "app/src/lib.rs": "pub mod other;",
            "app/src/other.rs": "pub fn replay_it(x: u8) {}",
            "app/tests/sim_h.rs": "use app::other::*; fn go(replay_it: impl Fn(u8)) { replay_it(1) }"}
        self.assertEqual(self.states(files, classified=[("app/src/other.rs", "replay_it", "shell")]),
                         {"app replay_it": "unreached"})

    def test_a_type_of_the_real_machine_is_not_simulated(self):
        port = "pub trait Wall { fn read_wall(&self) -> u64; } pub struct Host; impl Wall for Host { fn read_wall(&self) -> u64 { 1 } }"
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n', "app/src/lib.rs": port,
            "app/tests/sim_h.rs": "use app::{Host, Wall}; fn go(wall: &dyn Wall) { let h: Option<Host> = None; wall.read_wall(); }"}
        rows = [("app/src/lib.rs", "read_wall", "shell")]
        self.assertEqual(self.states(files, classified=rows), {"app read_wall": "unfaulted"})
        self.assertEqual(self.states(files, classified=rows, host_only=[{"type": "Host", "reason": "the clock of the machine"}]),
                         {"app read_wall": "unreached"})

    def test_a_harness_can_start_at_named_functions_and_inside_a_shipped_file(self):
        files = {
            "app/Cargo.toml": '[package]\nname = "app"\n',
            "app/src/core.rs": "pub fn one() {}\npub fn two() {}\npub fn three() {}\n"
                               "#[cfg(test)] mod tests { use super::*; fn sweep() { one() } fn unit() { two() } }"}
        rows = [("app/src/core.rs", n, "shell") for n in ("one", "two", "three")]
        inline = {"files": ["app/src/core.rs"]}
        self.assertEqual(self.states(files, inline, rows), {"app one": "mapped", "app two": "mapped", "app three": "unreached"})
        self.assertEqual(self.states(files, {**inline, "roots": ["sweep"]}, rows),
                         {"app one": "mapped", "app two": "unreached", "app three": "unreached"})


class Estate(unittest.TestCase):
    def test_a_harness_of_a_joined_repository_counts(self):
        with tempfile.TemporaryDirectory() as home:
            first = shop(Path(home) / "shop")
            second = estate(Path(home) / "user", "User", {
                "app/Cargo.toml": '[package]\nname = "app"\n[dev-dependencies]\nshop-core = "1"\n',
                "app/tests/sim_app.rs": "fn go() { Wal::replay_wal(&w); torn_write(); }\nuse shop_core::store::Wal;\nfn torn_write() {}\n"},
                [], [{"name": "app", "files": ["app/tests/sim_app.rs"], "run": "cargo test"}],
                [{"class": "crash_disk", "pattern": r"\bfn torn_write\b", "what": "a torn write"}])
            row = next(r for r in built(first, second).rows if r["item"] == "replay_wal")
            self.assertEqual((row["state"], row["harnesses"]), ("mapped", ["User app"]))

    def test_a_changed_file_is_read_again(self):
        with tempfile.TemporaryDirectory() as home:
            config = shop(Path(home) / "shop")
            state = lambda: next(r["state"] for r in built(config).rows if r["item"] == "replay_wal")
            self.assertEqual(state(), "unreached")
            source = Path(home) / "shop/sim/src/main.rs"
            source.write_text(source.read_text().replace("crash_now();", "crash_now(); store.forgotten();"))
            self.assertEqual(state(), "mapped")

    def test_an_unnamed_simulation_counts_from_its_tests(self):
        with tempfile.TemporaryDirectory() as home:
            config = shop(Path(home) / "shop", harnesses=[], injectors=[])
            extra = Path(home) / "shop/core/tests/sim_new.rs"
            extra.parent.mkdir()
            extra.write_text("use shop_core::store::Wal; #[test] fn seeds(w: Wal) { w.replay_wal() } fn spare() { file_sync_all(1) }")
            m = built(config)
            self.assertEqual((m.errors, m.repos[0].unnamed), ([], ["core/tests/sim_new.rs"]))
            states = {r["item"]: (r["state"], r["harnesses"]) for r in m.rows}
            self.assertEqual(states["replay_wal"], ("unfaulted", ["Shop sim_new"]))

    def test_the_config_is_held_to_the_tree(self):
        with tempfile.TemporaryDirectory() as home:
            config = shop(Path(home) / "shop",
                          harnesses=[{"name": "sim", "files": ["sim/src/main.rs", "sim/none.rs"], "run": "cargo run"}],
                          injectors=[{"class": "clock", "pattern": "never_there", "what": "skew"}],
                          excluded=[{"files": "core/src/ports.rs", "reason": ""}])
            errors = "\n".join(built(config).errors)
            for part in ("sim/none.rs names no file", "never_there: no harness reaches",
                         "gives no reason"):
                self.assertIn(part, errors)


if __name__ == "__main__":
    unittest.main()
