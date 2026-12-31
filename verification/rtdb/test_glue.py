#!/usr/bin/env python3
"""Cases of the mechanical glue rule: `python3 -m unittest test_glue` in this directory.

`rejected` cases are the ones that matter: each is a real decision, or a callee the source
does not determine, and must never be certified. `accepted` cases keep the rule useful.
"""

import json
import pickle
import subprocess
import tempfile
import unittest
from functools import partial
from pathlib import Path
from unittest.mock import patch

import census
from census_cache import Results, Sources
from glue import LOCKED_BASIS, PORT_BASIS, TIMED_BASIS, certify

CONFIG = json.loads((census.HERE / "census-scope.json").read_text())["mechanical_glue"]

# Shared declarations. `checked` stands for a verified function, `unproved` for an open one.
PRELUDE = """
use std::sync::{Arc, Mutex, RwLock};
use std::collections::BTreeMap;
pub struct Failure;
pub struct Wide(Failure);
impl From<Failure> for Wide { fn from(f: Failure) -> Self { if true { panic!() } Wide(f) } }
#[derive(Clone)]
pub enum State { Open, Closed(u64) }
#[derive(Clone)]
pub struct Inner { pub count: u64, pub state: State }
impl Inner {
    pub fn checked(&self, n: u64) -> Result<u64, Failure> { if n > self.count { Err(Failure) } else { Ok(n) } }
    pub fn unproved(&self) -> u64 { if self.count > 1 { 1 } else { 0 } }
    pub async fn arrives(&self) -> Result<u64, Failure> { if self.count > 1 { Err(Failure) } else { Ok(1) } }
}
pub trait Port { fn ask(&self, n: u64) -> u64; }
pub struct Near; pub struct Far;
impl Port for Near { fn ask(&self, n: u64) -> u64 { checked(n) } }
impl Port for Far { fn ask(&self, n: u64) -> u64 { if n > 1 { 0 } else { n } } }
pub trait Even { fn even(&self, n: u64) -> u64; }
impl Even for Near { fn even(&self, n: u64) -> u64 { checked(n) } }
pub struct Shell {
    pub inner: Inner, pub shared: Arc<Inner>, pub locked: Mutex<Inner>, pub guarded: RwLock<Inner>,
    pub names: Vec<u64>, pub plain: parking_lot::Mutex<Inner>, pub remote: tokio::sync::Mutex<Inner>,
    pub port: Arc<dyn Port>, pub even: Box<dyn Even>, pub open: bool, pub hook: fn(u64) -> u64, pub maybe: Option<u64>,
}
pub fn checked(n: u64) -> u64 { if n > 3 { 3 } else { n } }
pub fn unproved(n: u64) -> u64 { if n > 3 { 3 } else { n } }
pub const LIMIT: u64 = 7;
"""
COVERED = {"checked", "arrives"}


def certified(source: str, files: dict[str, str] | None = None, config: dict = CONFIG,
              laws: dict[str, str] | None = None, each=False) -> dict[str, dict] | list[dict]:
    """The census rows of a one-crate repository after the rule ran, by function name, or `each` of them."""
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        tree = {"src/lib.rs": source, **(files or {})}
        (root / "Cargo.toml").write_text('[package]\nname = "sample"\n[dependencies]\n'
                                         'parking_lot = "1"\ntokio = "1"\nanyhow = "1"\ntokio-util = "1"\n'
                                         'uuid = "1"\nzeroize = "1"\nimbl = "1"\nbytes = "1"\n')
        for path, text in (laws or {}).items():
            (root / path).write_text(text)
        rows = []
        for path, text in tree.items():
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_text(text)
            for item in census.scan(text)["items"]:
                covered = item["name"] in COVERED and "/* open */" not in text.splitlines()[item["line"] - 1]
                rows.append({"path": path, "line": item["line"], "kind": item["kind"], "name": item["name"],
                             "tier": "kernel", "status": "verified" if covered else "open", "basis": "-",
                             "item": item})
        certify(rows, config, root, list(tree))
        return rows if each else {r["name"]: r for r in rows}


class Rejected(unittest.TestCase):
    def reject(self, function: str, reason: str | None = None, files=None, extra=""):
        row = certified(PRELUDE + extra + "\nimpl Shell {\n" + function + "\n}\n", files)["f"]
        self.assertEqual(row["status"], "open", function)
        if reason:
            self.assertIn(reason, row["reason"], function)

    def test_branches(self):
        for body, reason in {
            "if self.open { self.inner.checked(n) } else { Err(Failure) }": "if",
            "match n { 0 => Err(Failure), _ => self.inner.checked(n) }": "match",
            "let Ok(x) = self.inner.checked(n) else { return Err(Failure) }; Ok(x)": "let-else",
            "while self.open { } self.inner.checked(n)": "loops",
            "for x in self.names.iter() { } self.inner.checked(n)": "loops",
            "loop { return self.inner.checked(n) }": "loops",
            "'a: { break 'a self.inner.checked(n) }": "labelled",
            "return self.inner.checked(n); self.inner.checked(1)": "returns before its end",
        }.items():
            self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { " + body + " }", reason)

    def test_branches_hidden_in_operands(self):
        for body in ("self.inner.checked(if self.open { n } else { 0 })",
                     "Ok(match n { 0 => 1, x => x })",
                     "let x = { if self.open { n } else { 0 } }; self.inner.checked(x)",
                     "self.inner.checked((n, if self.open { 1 } else { 0 }).1)",
                     "Ok(checked([n, n + 1][0]))",
                     "Ok(vec![if self.open { n } else { 0 }].len())"):
            self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { " + body + " }")

    def test_operators(self):
        for expression in ("n == self.inner.count", "n < 3", "n >= 3", "self.open && self.open", "self.open || self.open",
                           "!self.open", "n != 0"):
            self.reject("fn f(&self, n: u64) -> bool { " + expression + " }")
        for expression in ("n + 1", "n - 1", "n * 2", "n / 2", "n % 2", "n << 1", "n >> 1", "n & 1", "n | 1", "n ^ 1",
                           "n as u32 as u64", "self.names[0]", "checked(n + 1)", "*self.names.iter().max().unwrap()"):
            self.reject("fn f(&self, n: u64) -> u64 { " + expression + " }")
        for statement in ("self.inner.count += n", "self.inner.count -= n", "self.inner.count = n + 1"):
            self.reject("fn f(&mut self, n: u64) { " + statement + " }")

    def test_deciding_library_calls(self):
        for expression in ("n.min(3)", "n.saturating_sub(1)", "n.checked_add(1).unwrap_or(0)", "std::cmp::max(n, 3)",
                           "u64::min(n, 3)", "self.names.get(0).copied().unwrap_or_default()",
                           "self.names.iter().sum()", "self.names.first().map(checked).unwrap_or(n)"):
            self.reject("fn f(&self, n: u64) -> u64 { " + expression + " }")
        for expression in ("self.names.contains(&n)", "n.eq(&3)", "matches!(n, 0)",
                           "self.names.iter().any(|x| true)"):
            self.reject("fn f(&self, n: u64) -> bool { " + expression + " }")

    def test_a_listed_question_loses_nothing(self):
        """A call that asks a value for a fact is listed or not by each repository. One that rounds,
        that drops why something failed or that chooses a memory order decides, and none lists it."""
        for name, function in {
            "len": "fn f(&self, x: Vec<u64>) -> usize { x.len() }",
            "is_empty": "fn f(&self, x: Vec<u64>) -> bool { x.is_empty() }",
            "is_some": "fn f(&self, x: Option<u64>) -> bool { x.is_some() }",
            "is_none": "fn f(&self, x: Option<u64>) -> bool { x.is_none() }",
            "as_nanos": "fn f(&self, x: std::time::Duration) -> u128 { x.as_nanos() }",
            "kind": "fn f(&self, x: std::io::Error) -> std::io::ErrorKind { x.kind() }",
        }.items():
            (Accepted.accept if name in CONFIG["methods"] else Rejected.reject)(self, function)
        for function in ("fn f(&self, x: Result<u64, Failure>) -> bool { x.is_ok() }",
                         "fn f(&self, x: Result<u64, Failure>) -> Option<u64> { x.ok() }",
                         "fn f(&self, x: Option<u64>) -> u64 { x.unwrap_or_default() }",
                         "fn f(&self, x: std::time::Duration) -> u128 { x.as_micros() }",
                         "fn f(&self, x: std::sync::atomic::AtomicU64) -> u64 { x.load(std::sync::atomic::Ordering::Relaxed) }"):
            self.reject(function)

    def test_closures_and_function_values(self):
        for body, reason in {
            "let g = |x: u64| checked(x); g(n)": "closure",
            "(|| checked(n))()": "closure",
            "(self.hook)(n)": "computed value",
            "let g = self.hook; g(n)": "local value",
            "let g = checked; g(n)": "local value",
        }.items():
            self.reject("fn f(&self, n: u64) -> u64 { " + body + " }", reason)
        self.reject("fn f(&self, g: impl Fn(u64) -> u64, n: u64) -> u64 { g(n) }", "local value")

    def test_mapping_closures(self):
        for body in ("self.inner.checked(n).map(|x| if x > 1 { x } else { 0 })",
                     "self.inner.checked(n).map(|x| match x { 0 => 1, y => y })",
                     "self.inner.checked(n).map(|x| x + 1)", "self.inner.checked(n).map(|x| x as u64)",
                     "self.inner.checked(n).map(|x| x == 1 && self.open)",
                     "self.inner.checked(n).map(|x| { while self.open { } x })",
                     "self.inner.checked(n).map(|x| { if self.open { return 0 } x })",
                     "self.inner.checked(n).map(|x| self.names[0])",
                     "self.inner.checked(n).map(|x| unsafe { checked(x) })",
                     "self.inner.checked(n).and_then(|x| if x > 1 { Err(Failure) } else { Ok(x) })",
                     "self.inner.checked(n).and_then(|x| { let Some(y) = self.maybe else { return Err(Failure) }; Ok(y) })",
                     # a choice between two ways, or a value put in place of an error
                     "self.inner.checked(n).or_else(|e| self.inner.checked(1))", "self.inner.checked(n).or(Ok(n))",
                     "Ok(self.inner.checked(n).unwrap_or(0))", "Ok(self.inner.checked(n).unwrap_or(n))",
                     "Ok(self.inner.checked(n).unwrap_or_else(|_| n))", "Ok(self.inner.checked(n).unwrap_or_default())",
                     "Ok(self.inner.checked(n).map_or(n, |x| x))", "Ok(self.inner.checked(n).map_or_else(|e| n, |x| x))",
                     "Ok(self.inner.checked(n).ok().unwrap_or(n))", "Ok(self.inner.checked(n).expect(\"x\"))",
                     "self.maybe.filter(|x| self.even.holds(x)).ok_or(Failure)", "self.maybe.ok_or(Failure)",
                     "self.maybe.ok_or_else(|| Failure)"):
            self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { " + body + " }", extra="use std::option::Option;")
        # An answer that the closure fixes, also through a local of the function around it.
        self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).map(|x| 7) }", "fixed in code")
        self.reject("fn f(&self, n: u64) -> Result<State, Failure> { let s = State::Open; self.inner.checked(n).map(|x| s) }",
                    "fixed in code")
        self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).and_then(|x| Err(Failure)) }",
                    "fixed in code")
        self.reject("fn f(&self, n: u64) -> Result<(), Failure> { self.inner.checked(n).map(|x| ()) }", "without doing")
        self.reject("fn f(&self, n: u64) -> Result<(), Failure> { self.inner.checked(n).map(|x| {}) }", "does nothing")
        # A callee that is not covered, and one whose receiver the source does not give.
        self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).map(|x| unproved(x)) }", "not covered")
        self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).map(unproved) }", "not covered")
        self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).map(|x| made(x).checked(x)) }")
        # An error inside is dropped, or a function value is run.
        self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).map(|x| { self.inner.checked(x); x }) }",
                    "discards")
        self.reject("fn f(&self, x: Option<Result<u64, Failure>>, n: u64) -> Option<u64> { x.map(|_| n) }", "discards")
        self.reject("fn f(&self, x: Option<Result<u64, Failure>>, n: u64) -> Option<u64> { x.map(|y| n) }", "discards")
        self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).map(self.hook) }", "named function")
        self.reject("fn f(&self, g: fn(u64) -> u64, n: u64) -> Result<u64, Failure> { self.inner.checked(n).map(g) }", "named function")
        self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).map(|x| (self.hook)(x)) }", "computed value")
        # `?` in a closure leaves the closure, whose error the source must give.
        self.reject("fn f(&self, n: u64) -> Result<u64, Failure> { self.maybe.map(|x| Ok(self.inner.checked(x)?)); Ok(n) }")

    def test_mapping_every_element(self):
        for body in ("self.names.iter().map(|x| if self.open { *x } else { 0 }).collect()",
                     "self.names.iter().map(|x| *x + 1).collect()", "self.names.iter().map(|x| 7).collect()",
                     "self.names.iter().map(|x| unproved(*x)).collect()", "self.names.iter().copied().map(unproved).collect()",
                     # one that may leave an element out, stop early or change the order
                     "self.names.iter().copied().filter(|x| self.even.holds(x)).collect()",
                     "self.names.iter().filter_map(|x| self.maybe).collect()", "self.names.iter().copied().take(n).collect()",
                     "self.names.iter().copied().skip(n).collect()", "self.names.iter().copied().step_by(n).collect()",
                     "self.names.iter().copied().take_while(|x| self.even.holds(x)).collect()",
                     "self.names.iter().zip(self.names.iter()).map(|(a, _)| checked(*a)).collect()",
                     "self.names.iter().copied().rev().collect()", "self.names.iter().flat_map(|x| self.maybe).collect()",
                     "vec![self.names.iter().copied().map(checked).max().unwrap()]",
                     "vec![self.names.iter().copied().map(checked).fold(n, |a, b| checked(b))]",
                     "vec![self.names.iter().copied().map(checked).next().unwrap_or(n)]"):
            self.reject("fn f(&self, n: u64) -> Vec<u64> { " + body + " }")
        # A map or a set keeps one of two equal keys, and an unknown target may do so.
        for target in ("BTreeMap<u64, u64>", "std::collections::HashMap<u64, u64>", "std::collections::BTreeSet<(u64, u64)>",
                       "Unseen", "Result<BTreeMap<u64, u64>, Failure>"):
            self.reject(f"fn f(&self) -> {target} {{ self.names.iter().map(|x| (*x, checked(*x))).collect() }}", "drop an element")
        self.reject("fn f(&self, n: u64) -> u64 { let x = self.names.iter().map(|x| checked(*x)).collect(); n }", "drop an element")
        self.reject("fn f(&self, n: u64) -> Vec<u64> { "
                    "self.names.iter().map(|x| (*x, *x)).collect::<BTreeMap<u64, u64>>().into_iter().map(|(x, _)| x).collect() }",
                    "drop an element")
        self.reject("fn f(&self, all: std::collections::HashSet<u64>) -> Vec<u64> { all.iter().map(|x| checked(*x)).collect() }")
        self.reject("fn f(&mut self, n: u64) { self.names.extend(self.inner.checked(n)); }", "may be an error")
        self.reject("fn f(&mut self, n: u64) { self.names.extend(self.inner.checked(n).into_iter()); }", "may be an error")
        # Nothing runs an iterator that is dropped.
        self.reject("fn f(&self, n: u64) -> u64 { self.names.iter().map(|x| checked(*x)); checked(n) }", "discards")
        self.reject("fn f(&self, n: u64) -> u64 { let _ = self.names.iter().map(|x| checked(*x)); checked(n) }", "discards")

    def test_a_name_that_may_be_another_function(self):
        """A covered function of the same name covers no call whose callee the source leaves open."""
        call = "fn f(&self, c: Cut, n: u64) -> u64 { c.checked(n) }"
        go = "pub struct Cut;\npub trait Go { fn checked(&self, n: u64) -> u64; }\n"
        far = go + "impl Go for Unseen { fn checked(&self, n: u64) -> u64 { n } }\n"
        for function in (call, call.replace("c: Cut", "c: Arc<Cut>"), call.replace("c: Cut", "c: Vec<u64>"),
                         call.replace("c.checked(n)", "Cut::checked(&c, n)")):
            self.reject(function, "", extra=far)
        self.reject(call, "does not show", extra=go + "pub trait Lim {}\nimpl<T: Lim> Go for T { fn checked(&self, n: u64) -> u64 { n } }\n")
        self.reject(call.replace("c: Cut", "c: Arc<Cut>"), "does not show", extra=go +
                    "impl<T: Go> Go for Arc<T> { fn checked(&self, n: u64) -> u64 { n } }\n")
        own = "impl Cut { pub fn checked(&self, n: u64) -> u64 { n } }\n"
        for trait in (go, go.replace("&self", "self")):
            both = trait + own + f"impl Go for Cut {{ fn checked({'&self' if '&self' in trait else 'self'}, n: u64) -> u64 {{ /* open */ if n > 1 {{ 0 }} else {{ n }} }} }}\n"
            for body in ("Go::checked(&c, n)", "<Cut as Go>::checked(&c, n)") if trait is go else ("c.checked(n)",):
                self.reject(call.replace("c.checked(n)", body), "calls checked", extra=both)
        goal = "pub struct Goal(u64);\n"
        self.reject("fn f(&self, x: Failure) -> Goal { x.into() }", "does not show",
                    extra=goal + "impl From<Unseen> for Goal { fn from(x: Unseen) -> Goal { Goal(x.0) } }\n")
        self.reject("fn f(&self, x: Failure) -> Goal { x.into() }", "does not show",
                    extra=goal + "impl From<Failure> for Unseen { fn from(x: Failure) -> Unseen { Unseen(x) } }\n")

    def test_a_step_on_a_constant(self):
        extra = 'pub const NAMES: [u64; 2] = [1, 2];\npub const NAME: &str = "x";\n'
        for answer, body in (("Vec<String>", '["a", "b"].into_iter().map(str::to_owned).collect()'),
                             ("Vec<u64>", "NAMES.iter().copied().collect()"), ("Vec<u64>", "NAMES.iter().map(|x| checked(*x)).collect()"),
                             ("Vec<u64>", "let all = [1, 2]; all.iter().map(|x| checked(*x)).collect()"),
                             ("Vec<State>", "vec![1, 2].into_iter().map(State::Closed).collect()"),
                             ("String", "NAME.to_string()"), ("String", "7.to_string()"), ("Option<State>", "Some(3).map(State::Closed)")):
            self.reject(f"fn f(&self) -> {answer} {{ {body} }}", "", extra=extra)

    def test_absent_values(self):
        self.reject("fn f(&self) -> Result<u64, Failure> { self.maybe.ok_or(Failure) }", "fixed in code")
        self.reject("fn f(&self) -> Result<u64, State> { self.maybe.ok_or(State::Closed(3)) }", "fixed in code")
        self.reject("fn f(&self) -> Result<u64, State> { let e = State::Open; self.maybe.ok_or(e) }", "fixed in code")
        self.reject("fn f(&self) -> Result<u64, State> { self.maybe.ok_or_else(|| State::Open) }", "fixed in code")
        # A call on constants is a constant as well.
        for error in ('std::io::Error::other("none")', "std::io::Error::new(std::io::ErrorKind::Other, \"none\")"):
            self.reject("fn f(&self) -> std::io::Result<u64> { self.maybe.ok_or_else(|| %s) }" % error, "fixed in code")
            self.reject("fn f(&self) -> std::io::Result<u64> { self.maybe.ok_or(%s) }" % error, "fixed in code")
            self.reject("fn f(&self) -> std::io::Result<u64> { self.maybe.ok_or_else(|| { let e = %s; e }) }" % error, "fixed in code")
        self.reject("fn f(&self) -> Option<std::time::Duration> { self.maybe.map(|_| std::time::Duration::from_secs(3)) }", "fixed in code")
        self.reject("fn f(&self) -> Option<u64> { self.maybe.map(|_| checked(3)) }", "fixed in code")
        self.reject("fn f(&self, n: u64) -> Result<u64, State> { self.maybe.ok_or_else(|| if n > 1 { State::Open } else { State::Closed(n) }) }", "if")
        self.reject("fn f(&self, n: u64) -> Result<u64, u64> { self.maybe.ok_or_else(|| unproved(n)) }", "not covered")
        self.reject("fn f(&self, g: fn() -> u64) -> Result<u64, u64> { self.maybe.ok_or_else(g) }", "fixed in code")
        self.reject("fn f(&self) -> Result<u64, u64> { self.maybe.ok_or_else(arrives) }", "fixed in code", extra="fn arrives() -> u64 { 1 }")
        self.reject("fn f(&self, x: Option<Result<u64, Failure>>) -> Result<Option<u64>, Failure> { "
                    "x.map(|r| r.map(|y| unproved(y))).transpose() }", "not covered")
        self.reject("fn f(&self, x: Option<Result<u64, Failure>>, n: u64) -> u64 { x.transpose(); n }", "discards")

    def test_array_patterns(self):
        self.reject("fn f(&self, x: &[u64]) -> Result<u64, Failure> { let [a, _] = x else { return Err(Failure) }; Ok(*a) }", "let-else")
        self.reject("fn f(&self, x: [u64; 2]) -> u64 { let [a, 3] = x; a }", "outside the mechanical grammar")
        self.reject("fn f(&self, x: [Inner; 2]) -> u64 { let [a, _] = x; a.unproved() }", "not covered")

    def test_formatters(self):
        for body in ('f.debug_struct("Shell").field("open", &(self.open == true)).finish()',
                     'if self.open { f.write_str("open") } else { f.write_str("shut") }', 'f.pad("x")',
                     'f.debug_struct("Shell").field("inner", &self.inner).finish()',
                     'f.debug_list().entries(self.names.iter()).finish()', 'f.alternate(); f.write_str("x")',
                     'f.write_str("x"); f.write_str("y")'):
            self.reject("fn f(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { " + body + " }")

    def test_a_closure_that_the_callee_may_not_run(self):
        both = "pub fn run(g: impl Fn(u64) -> u64, n: u64) -> u64 { if n > 1 { g(n) } else { 0 } }"
        self.reject("fn f(&self, n: u64) -> u64 { run(|x: u64| checked(x), n) }", "calls run", extra=both)
        for call in ("std::thread::spawn(|| checked(n))", "self.names.iter().for_each(|x| self.note(x))",
                     "self.names.sort_by_key(|x| checked(x))", "self.names.iter().filter(|x| self.even.holds(x))",
                     "self.open.then(|| checked(n))", "Hook { run: |x| checked(x) }", "let g = &|x| checked(x);"):
            self.reject("fn f(&self, n: u64) -> Hook { " + call + " }", extra="pub struct Hook { pub run: fn(u64) -> u64 }")

    def test_a_block_does_not_change_what_a_local_outside_holds(self):
        self.reject("fn f(&mut self, s: State) { let next = State::Open; { let next = s; drop(next); } "
                    "self.inner.state = next; }", "fixed in code")
        self.reject("fn f(&mut self) { let (next, _) = (State::Open, 1); self.inner.state = next; }", "fixed in code")
        self.reject("fn f(&self, n: u64) -> u64 { let (x, _) = (n, self.inner.checked(n)); x }", "discards")

    def test_macros(self):
        for body in ("assert!(self.open); checked(n)", "debug_assert!(self.open); checked(n)", "panic!()", "todo!()",
                     "anyhow::ensure!(self.open); checked(n)", "tokio::select! { _ = x => 1 }", "choose!(n)"):
            self.reject("fn f(&self, n: u64) -> u64 { " + body + " }")
        self.reject('fn f(&self, n: u64) -> u64 { info!("x"); checked(n) }', "also defines",
                    extra="macro_rules! info { ($x:tt) => { return 0 } }")
        self.reject('fn f(&self, n: u64) -> u64 { info!("{}", if self.open { 1 } else { 0 }); checked(n) }', "if")

    def test_fixed_answers(self):
        for signature, body in (("-> bool", "true"), ("-> bool", "false"), ("-> Option<u64>", "None"),
                                ("-> u64", "7"), ("-> u64", "LIMIT"), ("-> State", "State::Open"),
                                ("-> State", "State::Closed(3)"), ("-> &'static str", '"name"'),
                                ("-> Result<(), Failure>", "Ok(())"), ("-> Result<u64, Failure>", "Err(Failure)"),
                                ("-> Option<u64>", "Some(3)"), ("-> u64", "let x = 7; x"), ("", "")):
            self.reject(f"fn f(&self) {signature} {{ {body} }}")
        self.reject("fn f(&mut self) { self.inner.state = State::Open; }", "fixed in code")
        self.reject("fn f(&self) -> impl Future<Output = State> { async move { State::Open } }", "fixed in code",
                    extra="use std::future::Future;")
        self.reject("fn f(&self) -> futures::future::BoxFuture<'_, State> { Box::pin(async move { State::Open }) }")
        self.reject("fn f(&mut self) { let next = State::Open; self.inner.state = next; }", "fixed in code")
        self.reject("fn f(&mut self) { self.open = true; }", "boolean")

    def test_calls_on_fixed_values(self):
        extra = ("pub struct Goal(u64);\nimpl Goal { pub fn new(n: u64) -> Self { Goal(n) } }\npub struct Set(Vec<u64>);\n"
                 "impl Set { pub fn new() -> Self { Set(Vec::new()) } }\npub enum Mark { Kept(Vec<u64>), Gone(Vec<u64>) }\n"
                 "pub struct Sum { n: u64, all: Vec<u64> }\n")
        for signature, body in (("() -> Goal", "Goal::new(3)"), ("() -> Goal", "Goal::new(LIMIT)"), ("() -> u64", "checked(7)"),
                                ("() -> u64", "let n = 7; checked(n)"), ("() -> Goal", "let n = checked(7); let m = n; Goal::new(m)"),
                                ("() -> Result<(), Goal>", "Err(Goal::new(3))"), ("() -> Mark", "Mark::Gone(Vec::new())"),
                                ("() -> Sum", "Sum { n: 0, all: Vec::new() }"), ("() -> String", 'format!("text")'),
                                ("() -> std::io::Error", 'std::io::Error::other("text")'), ("() -> Arc<Goal>", "Arc::new(Goal::new(3))"),
                                ("() -> Vec<u64>", "let mut all = Vec::new(); all.push(3); all"),
                                ("(&self) -> Goal", "Goal::new(3)"), ("(&self) -> Set", "Set::new()"),
                                ("(&self) -> Vec<u64>", "let all = Vec::new(); all"), ("(&self, n: u64) -> Set", "let _ = n; Set::new()"),
                                ("(&self, n: u64) -> Set", "self.shared.checked(n)?; Set::new()")):
            self.reject(f"fn f{signature} {{ {body} }}", "", extra=extra)
        self.reject("fn f(&self) -> impl Future<Output = Goal> { async move { Goal::new(3) } }", "", extra="use std::future::Future;" + extra)
        named = "pub struct Odd { block: Vec<u64>, lit: Vec<u64>, path: Vec<u64>, call: u64 }\n"
        self.reject("fn f(&self, call: u64) -> Odd { Odd { block: Vec::new(), lit: Vec::new(), path: Vec::new(), call: 3 } }", "", extra=named)
        for body in ("self.names = Vec::new();", "let none = Vec::new(); self.names = none;", "self.inner.count = checked(3);",
                     "let n = checked(3); self.inner.count = n;"):
            self.reject(f"fn f(&mut self) {{ {body} }}", "only the code makes")

    def test_discarded_errors(self):
        for body in ("let _ = self.inner.checked(n);", "let _ignored = self.inner.checked(n);", "self.inner.checked(n);",
                     "drop(self.inner.checked(n));", "let _ = self.remote.lock();", "self.inner.arrives();",
                     "let _ = self.locked.lock();"):
            self.reject("fn f(&self, n: u64) { " + body + " }")

    def test_propagation(self):
        self.reject("fn f(&self, r: Result<u64, Failure>) -> Result<u64, Failure> { Ok(r?) }", "other than a call")
        # `?` runs an uncovered `From` that decides.
        self.reject("fn f(&self, n: u64) -> Result<u64, Wide> { Ok(self.inner.checked(n)?) }", "calls from")
        self.reject("fn f(&self, x: Failure) -> Wide { x.into() }", "calls from")
        self.reject("fn f(&self, x: Failure) -> Wide { Wide::from(x) }", "calls from")
        self.reject("fn f(&self, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(Wide::from) }")
        # A closure may wrap the error. It may not drop it, or run code that is not covered.
        self.reject("fn f(&self, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|_| Wide(Failure)) }", "replaces an error")
        self.reject("fn f(&self, w: Wide, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|_| w) }", "replaces an error")
        self.reject("fn f(&self, w: Wide, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|e| { let e = w; e }) }",
                    "replaces an error")
        self.reject("fn f(&self, w: Wide, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|e| { "
                    'tracing::warn!("{e}"); w }) }', "replaces an error")
        self.reject("fn f(&self, w: Wide, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|e| { let _x = Wide(e); w }) }",
                    "replaces an error")
        self.reject("fn f(&self, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|e| Wide::from(e)) }", "calls from")
        self.reject("fn f(&self, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|e| e.into()) }", "calls from")

    def test_uncovered_callees(self):
        self.reject("fn f(&self, n: u64) -> u64 { unproved(n) }", "not covered")
        self.reject("fn f(&self) -> u64 { self.inner.unproved() }", "not covered")
        self.reject("fn f(&self) -> u64 { self.shared.unproved() }", "not covered")
        self.reject("fn f(&self) -> u64 { self.locked.lock().unwrap().unproved() }", "not covered")
        self.reject("fn f(&self) -> u64 { let x = &self.inner; x.unproved() }", "not covered")
        self.reject("fn f(&self) -> u64 { Inner::unproved(&self.inner) }", "not covered")
        self.reject("fn f(&self, n: u64) -> u64 { self.f(n) }")  # recursion certifies nothing

    def test_a_covered_name_covers_no_other_function(self):
        other = "pub struct Other; impl Other { pub fn checked(&self, n: u64) -> u64 { n } }\n"
        # The receiver's type is unknown, and a function named `checked` is covered.
        self.reject("fn f(&self, n: u64) -> u64 { made().checked(n) }", extra=other)
        self.reject("fn f<T>(&self, x: T, n: u64) -> u64 { x.checked(n) }", extra=other)
        self.reject("fn f<T>(&self, x: T) -> T { x.clone() }", "bounds do not name it")
        # The name is imported from another module, whose function is open.
        row = certified("mod near; mod far;\n",
                        {"src/near.rs": "use crate::far::settle;\npub fn f(n: u64) -> u64 { settle(n) }\n",
                         "src/far.rs": "pub fn settle(n: u64) -> u64 { if n > 1 { 1 } else { n } }\n"
                                       "pub mod sub { pub fn arrives(n: u64) -> u64 { n } }\n"})["f"]
        self.assertEqual(row["status"], "open")
        self.assertIn("calls settle (src/far.rs:1)", row["reason"])

    def test_dispatch_needs_every_implementation(self):
        self.reject("fn f(&self, n: u64) -> u64 { self.port.ask(n) }", "calls ask")
        self.reject("fn f<P: Port>(&self, p: &P, n: u64) -> u64 { p.ask(n) }", "calls ask")
        self.reject("fn f(&self, p: impl Port, n: u64) -> u64 { p.ask(n) }", "calls ask")
        # A macro may implement the trait where the reader does not look.
        self.reject("fn f(&self, n: u64) -> u64 { self.even.even(n) }", "unseen",
                    extra="macro_rules! evens { ($t:ty) => { impl Even for $t { fn even(&self, n: u64) -> u64 { 0 } } } }")

    def test_locks(self):
        self.reject("fn f(&self) -> u64 { self.remote.lock().await.count }")
        self.reject("fn f(&self, n: u64) -> Option<u64> { self.plain.lock().unwrap() }")
        self.reject("fn f(&self, x: &spin::Mutex<Inner>) -> u64 { x.lock().count }")
        # Only the guard itself may answer a poisoned lock.
        self.reject("fn f(&self) -> u64 { self.locked.lock().unwrap_or_else(|p| p.into_inner()).count }")
        self.reject("fn f(&self) -> u64 { self.locked.lock().unwrap_or_else(PoisonError::into_inner).count }",
                    extra="pub struct PoisonError; impl PoisonError { pub fn into_inner(p: u64) -> u64 { p } }")
        self.reject("fn f(&self) -> u64 { self.locked.lock().unwrap_or_else(std::sync::PoisonError::into_inner)"
                    ".unproved() }", "not covered")

    def test_text(self):
        self.reject('fn f(&self) -> String { format!("{}", self.inner) }')
        self.reject('fn f<T: std::fmt::Display>(&self, x: T) -> String { format!("{x}") }')

    def test_rewritten_and_conditional_bodies(self):
        self.reject("#[memoize] fn f(&self, n: u64) -> u64 { checked(n) }", "may rewrite")
        self.reject('fn f(&self, n: u64) -> u64 { #[cfg(feature = "x")] return 0; checked(n) }')
        self.reject("fn f(&self, n: u64) -> u64 { unsafe { checked(n) } }", "unsafe")
        self.reject("fn f(&self, n: u64) -> u64 { fn checked(n: u64) -> u64 { 0 } checked(n) }", "declares an item")

    def test_names_of_a_block(self):
        # The block's own name comes before the module's, wherever the line stands.
        self.reject("fn f(&self, n: u64) -> u64 { use crate::unproved as checked; checked(n) }", "unproved")
        self.reject("fn f(&self, n: u64) -> u64 { let x = checked(n); use crate::unproved as checked; x }", "unproved")
        self.reject("fn f(&self, n: u64) -> u64 { use std::cmp::*; checked(n) }", "does not show")
        self.reject("fn f(&self) -> State { use State::*; Open }", "constant fixed")
        self.reject("fn f(&self) { use crate::checked; }", "does nothing")
        # It ends with its block.
        self.reject("fn f(&self, n: u64) -> u64 { let x = { use crate::checked as g; g(n) }; g(x) }", "g")

    def test_a_path_from_the_root_is_no_module_of_the_same_name(self):
        self.reject("fn f(&self, n: u64) -> u64 { ::anyhow::checked(n) }",
                    extra="pub mod anyhow { pub use crate::checked; }")


    def test_tables_that_are_no_names(self):
        for arms in ('State::Open => "a", State::Closed(_) => "a"',            # two cases alike
                     'State::Open => "a", _ => "b"', 'State::Open => "a", Rest => "b"',
                     'State::Open | State::Closed(_) => "a"', 'State::Open => "a"',
                     'State::Open => "a", State::Closed(3) => "b", State::Closed(_) => "c"',
                     'State::Open => "a", State::Closed(n) if *n > 1 => "b", State::Closed(_) => "c"',
                     'State::Open => "a", State::Closed(_) => { self.unproved(); "b" }',
                     'State::Open => "a", State::Closed(_) => LABEL', 'State::Open => "a", State::Closed(_) => ""',
                     'State::Open => "a", #[cfg(unix)] State::Closed(_) => "b"'):
            self.reject("fn f(&self) -> &'static str { match self.inner.state { %s } }" % arms, "match")
        self.reject('fn f(&self) -> bool { match self.inner.state { State::Open => "a", State::Closed(_) => "b" } == "a" }')
        self.reject('#[memoize] fn f(&self) -> &str { match self.inner.state { State::Open => "a", State::Closed(_) => "b" } }',
                    "may rewrite")

    def test_retain_predicate(self):
        self.reject("fn f(&mut self) { self.names.retain(|x| true); }", "boolean")
        self.reject("fn f(&mut self) { self.names.retain(|x| self.even.holds(x)); }", "predicate")
        self.reject("fn f(&mut self, keep: fn(&u64) -> bool) { self.names.retain(keep); }", "predicate")

    def test_a_struct_pattern_it_cannot_read_ends(self):
        for pattern in ("Inner { #[cfg(test)] count, state: _ }", "Inner { count: n @ 1, .. }", "Inner { count: 1 | 2, .. }"):
            self.reject("fn f(&self, n: u64) -> u64 { let %s = self.inner; checked(n) }" % pattern, "outside the mechanical grammar")

    def test_a_constant_that_holds_code_is_no_constant(self):
        given = "pub fn stepping() -> u64 { unproved(1) }\npub fn given(g: Option<fn() -> u64>) -> u64 { checked(1) }\n"
        for value in ("|| unproved(1)", "stepping"):
            self.reject("fn f(&self, n: u64) -> u64 { given(STEP) }", "holds code",
                        extra=given + "const STEP: Option<fn() -> u64> = Some(" + value + ");\n")

    def test_words_in_text_do_not_hide_a_branch(self):
        self.reject('fn f(&self, n: u64) -> u64 { /* } */ let s = "}"; if self.open { checked(n) } else { 0 } }', "if")
        self.reject("fn f(&self, n: u64) -> u64 { let c = '{'; if self.open { checked(n) } else { 0 } }", "if")
        self.reject('fn f(&self, n: u64) -> u64 { let s = r#""}"#; if self.open { checked(n) } else { 0 } }', "if")

    def test_a_struct_pattern_it_cannot_read_ends(self):
        for pattern in ("Inner { #[cfg(test)] count, state: _ }", "Inner { count: n @ 1, .. }", "Inner { count: 1 | 2, .. }"):
            self.reject("fn f(&self, n: u64) -> u64 { let %s = self.inner; checked(n) }" % pattern, "outside the mechanical grammar")


class Accepted(unittest.TestCase):
    def accept(self, function: str, extra=""):
        row = certified(PRELUDE + extra + "\nimpl Shell {\n" + function + "\n}\n")["f"]
        self.assertEqual(row["status"], "glue", f"{function}: {row.get('reason')}")

    def test_an_empty_value_and_a_call_handed_on(self):
        extra = ("pub fn fill(n: u64, all: &mut Vec<u64>) -> u64 { all.push(n); n }\n"
                 "pub struct Set { all: Vec<u64>, one: Option<u64> }\nimpl Set { pub fn new() -> Self { Set { all: Vec::new(), one: None } } }\n")
        for function in ("fn f() -> Set { Set::new() }", "fn f() -> Set { Set { all: Vec::new(), one: None } }",
                         "fn f() -> Arc<Mutex<Set>> { Arc::new(Mutex::new(Set::new())) }",
                         "fn f(&self) -> Result<u64, Failure> { let n = 7; self.shared.checked(n) }",
                         "fn f(&self, n: u64) -> Vec<u64> { let mut all = Vec::new(); all.push(n); all }",
                         "fn f(&mut self, n: u64) { let mut all = Vec::new(); all.push(n); self.names = all; }",
                         "fn f(&self, n: u64) -> Vec<u64> { let mut all = Vec::new(); let m = fill(n, &mut all); all }",
                         "fn f(&mut self, n: u64) { let n = checked(n); self.inner.count = n; }"):
            self.accept(function, extra=extra)
        named = "pub struct Odd { block: Vec<u64>, lit: Vec<u64>, path: Vec<u64>, call: Vec<u64> }\n"
        self.accept("fn f() -> Odd { Odd { block: Vec::new(), lit: Vec::new(), path: Vec::new(), call: Vec::new() } }", extra=named)
        self.accept("fn f(call: Vec<u64>) -> Odd { Odd { block: Vec::new(), lit: Vec::new(), path: Vec::new(), call } }", extra=named)

    def test_an_exact_conversion_loses_nothing(self):
        """Another view of the same bits, both ways."""
        for listed, function in {
            "Uuid::from_bytes": "fn f(x: [u8; 16]) -> uuid::Uuid { uuid::Uuid::from_bytes(x) }",
            "Uuid::from_u128": "fn f(x: u128) -> uuid::Uuid { uuid::Uuid::from_u128(x) }",
            "into_bytes": "fn f(x: uuid::Uuid) -> [u8; 16] { x.into_bytes() }",
            "as_u128": "fn f(x: uuid::Uuid) -> u128 { x.as_u128() }",
            "simple": "fn f(x: uuid::Uuid) -> uuid::fmt::Simple { x.simple() }",
            "u64::from_be_bytes": "fn f(x: [u8; 8]) -> u64 { u64::from_be_bytes(x) }",
            "u32::from_le_bytes": "fn f(x: [u8; 4]) -> u32 { u32::from_le_bytes(x) }",
            "to_be_bytes": "fn f(x: u64) -> [u8; 8] { x.to_be_bytes() }",
            "to_le_bytes": "fn f(x: u32) -> [u8; 4] { x.to_le_bytes() }",
            "f64::from_bits": "fn f(x: u64) -> f64 { f64::from_bits(x) }",
            "to_bits": "fn f(x: f64) -> u64 { x.to_bits() }",
        }.items():
            self.follows_the_list(listed, function)

    def test_a_constructor_wraps_what_it_is_given(self):
        for listed, function in {
            "AtomicU64::new": "fn f(x: u64) -> std::sync::atomic::AtomicU64 { std::sync::atomic::AtomicU64::new(x) }",
            "AtomicBool::new": "fn f(x: bool) -> std::sync::atomic::AtomicBool { std::sync::atomic::AtomicBool::new(x) }",
            "OnceLock::new": "fn f() -> std::sync::OnceLock<u64> { std::sync::OnceLock::new() }",
            "Zeroizing::new": "fn f(x: Vec<u8>) -> zeroize::Zeroizing<Vec<u8>> { zeroize::Zeroizing::new(x) }",
            "Notify::new": "fn f() -> tokio::sync::Notify { tokio::sync::Notify::new() }",
            "Semaphore::new": "fn f(x: usize) -> tokio::sync::Semaphore { tokio::sync::Semaphore::new(x) }",
            "CancellationToken::new": "fn f() -> tokio_util::sync::CancellationToken { tokio_util::sync::CancellationToken::new() }",
            "OrdMap::new": "fn f() -> imbl::OrdMap<u64, u64> { imbl::OrdMap::new() }",
            "BTreeMap::default": "fn f() -> BTreeMap<u64, u64> { BTreeMap::default() }",
        }.items():
            self.follows_the_list(listed, function)

    def test_another_holder_holds_the_same_value(self):
        for listed, function in {
            "Arc::downgrade": "fn f(&self) -> std::sync::Weak<Inner> { Arc::downgrade(&self.shared) }",
            "Bytes::copy_from_slice": "fn f(x: &[u8]) -> bytes::Bytes { bytes::Bytes::copy_from_slice(x) }",
            "Bytes::from_owner": "fn f(x: Vec<u8>) -> bytes::Bytes { bytes::Bytes::from_owner(x) }",
            "child_token": "fn f(x: &tokio_util::sync::CancellationToken) -> tokio_util::sync::CancellationToken { x.child_token() }",
            "extend_from_slice": "fn f(mut all: Vec<u64>, x: &[u64]) -> Vec<u64> { all.extend_from_slice(x); all }",
        }.items():
            self.follows_the_list(listed, function)

    def follows_the_list(self, listed: str, function: str):
        """Each repository lists its own operations: what one does not list is no glue there."""
        known = listed in CONFIG["paths"] or listed in CONFIG["methods"]
        (self.accept if known else partial(Rejected.reject, self))(function)

    def test_the_inherent_function_runs_before_a_trait_of_the_name(self):
        extra = ("pub struct Cut;\npub trait Go { fn checked(&self, n: u64) -> u64; }\n"
                 "impl Cut { pub fn checked(&self, n: u64) -> u64 { n } }\n"
                 "impl Go for Cut { fn checked(&self, n: u64) -> u64 { /* open */ if n > 1 { 0 } else { n } } }\n")
        self.accept("fn f(&self, c: Cut, n: u64) -> u64 { c.checked(n) }", extra=extra)
        self.accept("fn f(&self, c: Cut, n: u64) -> u64 { Cut::checked(&c, n) }", extra=extra)
        self.accept("fn f(&self, c: Arc<Cut>, n: u64) -> u64 { c.checked(n) }",
                    extra="pub struct Cut;\nimpl Cut { pub fn checked(&self, n: u64) -> u64 { n } }\n"
                          "pub trait Go { fn checked(&self, n: u64) -> u64; }\n"
                          "impl<T: Go> Go for Arc<T> { fn checked(&self, n: u64) -> u64 { /* open */ if n > 1 { 0 } else { n } } }\n")

    def test_the_length_of_a_slice_by_its_path_is_its_own(self):
        extra = ("pub trait Sized2 { fn len(&self) -> usize; }\n"
                 "impl<'a, V> Sized2 for &'a [V] { fn len(&self) -> usize { <[V]>::len(self) } }\n")
        self.accept("fn f(&self, x: &[u64]) -> usize { <[u64]>::len(x) }", extra=extra)
        Rejected.reject(self, "fn f(&self, x: &Vec<u64>) -> usize { <[u64]>::unlisted(x) }", extra=extra)

    def test_projection_and_construction(self):
        self.accept("fn f(&self) -> u64 { self.inner.count }")
        self.accept("fn f(&self) -> &Inner { &self.shared }")
        self.accept("fn f(inner: Inner) -> Arc<Inner> { Arc::new(inner) }")
        self.accept("fn f(count: u64, state: State) -> Inner { Inner { count, state } }")
        self.accept("fn f(n: u64) -> State { State::Closed(n) }")
        self.accept("fn f(&mut self, n: u64) { self.inner.count = n; }")
        self.accept("fn f(&self) -> Inner { self.inner.clone() }")

    def test_tables_of_names(self):
        self.accept("fn f(&self) -> &'static str { match self.inner.state { State::Open => \"a\", State::Closed(_) => \"b\" } }")
        self.accept("fn f(s: &State) -> &'static str { match *s { State::Open => { \"a\" } State::Closed(..) => \"b\", } }")

    def test_names_of_a_block(self):
        self.accept("fn f(&self, n: u64) -> u64 { use crate::checked as g; g(n) }")
        self.accept("fn f(&self, n: u64) -> u64 { let x = g(n); use crate::checked as g; x }")
        self.accept("fn f(&self, n: u64) -> State { use State::*; Closed(checked(n)) }")
        self.accept("fn f(&self, n: u64) -> u64 { use self::checked as g; { use crate::Inner; g(n) } }")
        self.accept("fn f(&self, n: u64) -> String { ::std::string::String::from(n.to_string()) }")

    def test_forwarding(self):
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { let x = self.shared.checked(n)?; Ok(x) }")
        self.accept("async fn f(&self) -> Result<u64, Failure> { Ok(self.inner.arrives().await?) }")
        self.accept("fn f(&self, n: u64) -> impl std::future::Future<Output = u64> { async move { checked(n) } }")
        self.accept("fn f(&self, n: u64) -> u64 { crate::checked(n) }")
        self.accept("fn f(&self, n: u64) -> u64 { self.even.even(n) }")
        self.accept('fn f(&self, n: u64) -> u64 { tracing::info!(count = n, "asked"); checked(n) }')

    def test_mapping(self):
        self.accept("fn f(&self, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|e| Wide(e)) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|error| { "
                    'tracing::warn!("no"); Wide(error) }) }')
        self.accept("fn f(&self, n: u64) -> Result<State, Failure> { self.inner.checked(n).map(State::Closed) }")
        self.accept("fn f(&self, n: u64) -> Result<State, Failure> { self.inner.checked(n).map(|x| State::Closed(x)) }")
        self.accept("fn f(&self, n: u64) -> Result<Inner, Failure> { "
                    "self.inner.checked(n).map(|count| Inner { count, state: self.inner.state.clone() }) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).and_then(|x| self.shared.checked(x)) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n).map(checked) }")
        self.accept("fn f(inner: Option<Arc<Inner>>) -> Option<u64> { inner.map(|x| x.count) }")
        self.accept("fn f(inner: Option<Inner>) -> Option<State> { inner.map(|Inner { state, .. }| state) }")
        self.accept("fn f(both: Option<(u64, Inner)>) -> Option<Inner> { both.map(|(_, inner)| inner) }")

    def test_mapping_every_element(self):
        self.accept("fn f(&self) -> Vec<u64> { self.names.iter().map(|x| checked(*x)).collect() }")
        self.accept("fn f(all: Vec<Inner>) -> Vec<State> { all.into_iter().map(|x| x.state).collect() }")
        self.accept("fn f(all: Vec<u64>) -> Vec<State> { all.into_iter().map(State::Closed).collect() }")
        self.accept("fn f(&self) -> Result<Vec<u64>, Failure> { self.names.iter().map(|x| self.inner.checked(*x)).collect() }")
        self.accept("fn f(&self) -> Result<Shell, Wide> { let all = self.names.iter().map(|x| self.inner.checked(*x))"
                    ".collect::<Result<Vec<_>, _>>().map_err(|e| Wide(e))?; Ok(made(all)) }".replace("made(all)", "Shell { names: all }"))
        self.accept("fn f(all: BTreeMap<u64, Inner>) -> Vec<State> { all.into_iter().map(|(_, x)| x.state).collect() }")

        self.accept("fn f(&mut self, more: Vec<Inner>) { self.names.extend(more.iter().map(|x| x.count)); }")

    def test_absent_values(self):
        self.accept("fn f(&self, n: u64) -> Result<u64, State> { self.maybe.ok_or_else(|| State::Closed(n)) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, State> { self.maybe.ok_or(State::Closed(n)) }")
        self.accept("fn f(&self) -> Result<Option<u64>, Failure> { self.maybe.map(|x| self.inner.checked(x)).transpose() }")
        self.accept("fn f(&self) -> Result<Option<State>, Wide> { "
                    "let x = self.maybe.map(|x| self.inner.checked(x)).transpose().map_err(|e| Wide(e))?; Ok(x.map(State::Closed)) }")

    def test_array_patterns(self):
        self.accept("fn f(x: [u64; 3]) -> (u64, u64) { let [a, .., b] = x; (a, b) }")

    def test_formatters(self):
        self.accept("fn f(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { "
                    'f.debug_struct("Shell").field("open", &self.open).finish_non_exhaustive() }')
        self.accept("fn f(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(\"Secret(..)\") }")

    def test_guards_and_collections(self):
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.locked.lock().unwrap().checked(n) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.guarded.read().unwrap().checked(n) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.plain.lock().checked(n) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { "
                    "self.locked.lock().unwrap_or_else(std::sync::PoisonError::into_inner).checked(n) }")
        self.accept("fn f(&self) -> std::sync::MutexGuard<'_, Inner> { "
                    "self.locked.lock().unwrap_or_else(std::sync::PoisonError::into_inner) }")
        self.accept("fn f(&self, held: std::sync::MutexGuard<'_, Inner>, n: u64) -> Result<u64, Failure> { "
                    "held.checked(n) }")
        self.accept("fn f(&mut self, n: u64) { self.names.push(n); }")


class OrderTest(unittest.TestCase):
    """Order and time: what is `schedule`, and which glue shows it."""

    DISK = ("pub struct Disk(Inner);\npub trait BlobStore { async fn create(&self, n: u64) -> Result<u64, Failure>;\n"
            "async fn head(&self, n: u64) -> Result<u64, Failure>; }\nimpl BlobStore for Disk {\n"
            "async fn create(&self, n: u64) -> Result<u64, Failure> { self.0.checked(n) }\n"
            "async fn head(&self, n: u64) -> Result<u64, Failure> { self.0.checked(n) } }\n")
    CONFIG = {**CONFIG, "durable_writes": {"BlobStore": ["create"]}}

    def row(self, functions: str, extra="", name="f", **given) -> dict:
        source = PRELUDE + self.DISK + extra + "\nimpl Shell {\n" + functions + "\n}\n"
        return certified(source, config=given.pop("config", self.CONFIG), **given)[name]

    def test_a_second_durable_write_is_schedule(self):
        for body in ("let a = d.create(n).await?; d.create(a).await",
                     "let a = Shell::one(d, n).await?; d.create(a).await",
                     "let a = Shell::one(d, n).await?; Shell::one(d, a).await"):
            row = self.row("async fn one(d: &Disk, n: u64) -> Result<u64, Failure> { d.create(n).await }\n"
                           "async fn f(d: &Disk, n: u64) -> Result<u64, Failure> { " + body + " }")
            self.assertEqual((row["status"], row.get("order")), ("schedule", "makes a second durable write"), body)

    def test_one_write_and_any_read_is_glue(self):
        for body in ("d.create(n).await", "let a = d.head(n).await?; d.create(a).await",
                     "let a = d.head(n).await?; d.head(a).await"):
            row = self.row("async fn f(d: &Disk, n: u64) -> Result<u64, Failure> { " + body + " }")
            self.assertEqual(row["status"], "glue", row.get("reason"))

    def test_glue_shows_on_whose_order_it_rests(self):
        both = ("async fn both(d: &Disk, n: u64) -> Result<u64, Failure> { let a = d.create(n).await?; d.create(a).await }\n"
                "async fn near(d: &Disk, n: u64) -> Result<u64, Failure> { Shell::both(d, n).await }\n"
                "async fn f(d: &Disk, n: u64) -> Result<u64, Failure> { Shell::near(d, n).await }\n")
        for name in ("near", "f"):
            row = self.row(both, name=name)
            self.assertEqual(row["status"], "glue", row.get("reason"))
            self.assertIn("rests on the order of both (src/lib.rs:", row["basis"])

    def test_an_order_with_an_open_step_covers_no_caller(self):
        row = self.row("async fn both(d: &Disk, n: u64) -> Result<u64, Failure> { let a = d.create(unproved(n)).await?; "
                       "d.create(a).await }\nasync fn f(d: &Disk, n: u64) -> Result<u64, Failure> { Shell::both(d, n).await }")
        self.assertEqual(row["status"], "open")

    def test_a_guard_across_an_await_is_schedule(self):
        for body in ("let held = self.plain.lock(); held.arrives().await", "self.plain.lock().arrives().await",
                     "let held = self.locked.lock().unwrap(); let n = self.inner.arrives().await?; held.checked(n)"):
            row = self.row("async fn f(&self) -> Result<u64, Failure> { " + body + " }")
            self.assertEqual((row["status"], row.get("order")), ("schedule", "holds a guard across an await"), body)
        for body in ("let n = self.plain.lock().count; self.inner.arrives().await",
                     "let held = self.plain.lock(); let n = held.count; drop(held); self.inner.arrives().await",
                     "let n = { let held = self.plain.lock(); held.count }; self.inner.arrives().await"):
            row = self.row("async fn f(&self) -> Result<u64, Failure> { " + body + " }")
            self.assertEqual(row["status"], "glue", f"{body}: {row.get('reason')}")

    def test_the_text_of_an_open_function_shows_its_order(self):
        for body, why in {
            "tokio::select! { x = a() => x, y = b() => y }": "selects",
            "futures::future::select(a(), b()).await": "selects",
            "tokio::time::timeout(LONG, a()).await": "has a timeout",
            "let task = tokio::spawn(a()); 1": "spawns",
            "std::future::poll_fn(|cx| go(cx)).await": "polls",
            "let held = self.m.lock().await; a().await": "holds a guard across an await",
            "let Ok(held) = self.s.acquire().await else { return }; a().await": "holds a guard across an await",
            "if let Some(x) = self.m.lock().unwrap().get(1) { a(x).await }": "holds a guard across an await",
            "let held = self.m.lock().await; drop(held); a().await": None,
            "{ let held = self.m.lock().await; } a().await": None,
            "let x = self.store.read(key).await; a().await": None,
            "a().await; b().await": None,
        }.items():
            item = census.scan("async fn f(&self) { " + body + " }")["items"][0]
            self.assertEqual(item["order"], why, body)
        self.assertEqual(census.scan("impl Future for A { fn poll(self: Pin<&mut Self>) -> Poll<()> { x() } }")
                         ["items"][0]["order"], "polls")

    # A step that answers what to do next, and the driver that does it.
    STEP = ("pub enum Next { Read(u64), Done(u64) }\npub struct Plan(u64);\n"
            "impl Plan { pub fn checked(&mut self, seen: Option<u64>) -> Next { if self.0 > 1 { Next::Read(1) } else { Next::Done(2) } } }\n")
    LAW = {"law.json": "src/lib.rs f checked Next::Read Next::Done"}
    BOUND = {**CONFIG, "answers": {"src/lib.rs::f": "law.json"}}
    ONCE = "match plan.checked(None) { Next::Read(n) => d.head(n).await, Next::Done(n) => Ok(n) }"
    DRIVE = "let mut seen = None; loop { match plan.checked(seen) { Next::Read(n) => %s, Next::Done(n) => return Ok(n) } }"

    def driven(self, body: str, config=None, laws=None, extra=STEP) -> dict:
        return self.row("async fn f(d: &Disk, plan: &mut Plan) -> Result<u64, Failure> { " + body + " }", extra=extra,
                        config=self.BOUND if config is None else config, laws=self.LAW if laws is None else laws)

    def test_a_match_that_does_what_a_step_answered_is_glue(self):
        row = self.driven(self.ONCE)
        self.assertEqual(row["status"], "glue", row.get("reason"))

    def test_a_loop_of_reads_is_glue_and_one_of_writes_is_schedule(self):
        rest = "Option<Result<u64, Failure>>"
        step = self.STEP.replace("Option<u64>", rest)
        row = self.driven(self.DRIVE % "seen = Some(d.head(n).await)", extra=step)
        self.assertEqual(row["status"], "glue", row.get("reason"))
        row = self.driven(self.DRIVE % "seen = Some(d.create(n).await)", extra=step)
        self.assertEqual((row["status"], row.get("order")), ("schedule", "makes a second durable write"))

    def test_what_is_not_the_shape_stays_open(self):
        for body in ("match plan.checked(None) { Next::Read(n) => d.head(n).await, _ => Err(Failure) }",
                     "match plan.checked(None) { Next::Read(n) if n > 1 => d.head(n).await, Next::Done(n) => Ok(n) }",
                     "match plan.checked(None) { Next::Read(1) => d.head(1).await, Next::Done(n) => Ok(n) }",
                     "match plan.checked(None) { Next::Read(n) | Next::Done(n) => d.head(n).await }",
                     "match plan.checked(None) { Next::Read(_) => d.head(1).await, Next::Done(n) => Ok(n) }",
                     "match plan.checked(None) { Next::Read(n) => d.head(plan.0).await, Next::Done(n) => Ok(n) }",
                     "match plan.checked(None) { Next::Read(n) => d.head(n).await, Next::Done(n) => Ok(n + 1) }",
                     "let mut seen = None; loop { match plan.checked(seen) { Next::Read(n) => seen = Some(d.head(n).await?), "
                     "Next::Done(n) => return Ok(n) } }",
                     "loop { let x = d.head(1).await?; match plan.checked(None) { Next::Read(n) => d.head(n).await, "
                     "Next::Done(n) => return Ok(n) } }"):
            self.assertEqual(self.driven(body)["status"], "open", body)

    def test_a_match_needs_a_verified_step_and_a_law(self):
        self.assertIn("no law binds", self.driven(self.ONCE, config=self.CONFIG)["reason"])
        self.assertIn("does not name Next::Done", self.driven(self.ONCE, laws={"law.json": "src/lib.rs f checked Next::Read"})["reason"])
        open_ = self.STEP.replace("pub fn checked", "/* open */ pub fn checked")
        self.assertIn("no verified step", self.driven(self.ONCE, extra=open_)["reason"])


def upper(text: str) -> tuple[bytes]:
    return (pickle.dumps(text.upper()),)


class OrphanTest(unittest.TestCase):
    """An impl on a type the source does not give, here one that a build script writes, stands in
    the way of a call only where the orphan rule of Rust lets it be the one that runs."""

    WIRE = ("pub struct Fault(pub u64);\npub struct Near(Fault);\npub struct Seen(pub u64);\n"
            "#[derive(Debug)]\npub struct Told(pub u64);\n"
            "impl From<Fault> for made::Effect { fn from(x: Fault) -> Self { if x.0 > 1 { Self::A } else { Self::B } } }\n"
            "impl std::fmt::Debug for made::Loss { fn fmt(&self, f: &mut Formatter) -> Result { if true { a } else { b } } }\n"
            "impl From<Fault> for Near { fn from(x: Fault) -> Self { Near(x) } }\n"
            "impl From<Seen> for Near { fn from(x: Seen) -> Self { Near(Fault(x.0)) } }\n"
            "pub fn same_source(x: Fault) -> Near { x.into() }\n"
            "pub fn other_source(x: Seen) -> Near { x.into() }\n"
            "pub fn shows_here(x: &Told) -> String { format!(\"{:?}\", x) }\n")
    APP = ("pub struct Small(pub u64);\npub struct Big(Small);\n#[derive(Debug)]\npub struct Told(pub u64);\n"
           "impl From<Small> for Big { fn from(x: Small) -> Self { Big(x) } }\n"
           "impl From<wire::Fault> for Big { fn from(x: wire::Fault) -> Self { Big(Small(x.0)) } }\n"
           "pub fn converts(x: Small) -> Big { x.into() }\n"
           "pub fn shows(x: &Told) -> String { format!(\"{:?}\", x) }\n"
           "pub fn from_wire(x: wire::Fault) -> Big { x.into() }\n"
           "pub fn shows_wire(x: &wire::Told) -> String { format!(\"{:?}\", x) }\n"
           "pub fn unknown(x: made::Thing) -> Big { x.into() }\n")

    def setUp(self):
        manifest = '[package]\nname = "{}"\n[dependencies]\n{}\n'
        self.rows = certified("", {
            "wire/Cargo.toml": manifest.format("wire", ""), "wire/src/lib.rs": self.WIRE,
            "app/Cargo.toml": manifest.format("app", 'wire = { path = "../wire" }'), "app/src/lib.rs": self.APP})

    def test_an_impl_of_another_crate_for_none_of_its_types_is_no_candidate(self):
        for name in ("converts", "shows"):
            self.assertEqual(self.rows[name]["status"], "glue", self.rows[name].get("reason"))

    def test_an_impl_from_another_source_is_no_candidate(self):
        self.assertEqual(self.rows["other_source"]["status"], "glue", self.rows["other_source"].get("reason"))

    def test_an_impl_that_may_be_the_one_still_counts(self):
        # Its type may be an alias of the target; the shown type may be the generated one; and a
        # source that the source text does not give may be any.
        for name, called in (("same_source", "from"), ("from_wire", "from"), ("shows_here", "fmt"),
                             ("shows_wire", "fmt")):
            self.assertEqual(self.rows[name]["status"], "open", name)
            self.assertIn(f"calls {called} (wire/src/lib.rs", self.rows[name]["reason"])
        self.assertIn("whose type the source does not give", self.rows["unknown"]["reason"])


class KeptTest(unittest.TestCase):
    """What `census_cache` keeps is only used for the content it was made from."""

    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.root = Path(held.name)
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        (self.root / "a.rs").write_text("one")

    def read(self) -> str:
        sources = Sources(self.root, upper, "engine")
        sources.prepare(["a.rs"])
        return sources.part("a.rs", 0)

    def test_an_edit_is_read(self):
        self.assertEqual([self.read(), self.read()], ["ONE", "ONE"])
        subprocess.run(["git", "add", "a.rs"], cwd=self.root, check=True)
        self.assertEqual(self.read(), "ONE")
        (self.root / "a.rs").write_text("two")
        self.assertEqual(self.read(), "TWO")

    def test_an_answer_made_during_an_edit_is_not_kept(self):
        results, inputs, made = Results(self.root, "engine"), ["before"], []

        def compute():
            made.append(inputs[0])
            inputs[0] = "after"
            return len(made)

        self.assertEqual(results.of("n", lambda: list(inputs), compute), 1)
        inputs[0] = "before"
        self.assertEqual(results.of("n", lambda: list(inputs), compute), 2)
        self.assertEqual(results.of("n", lambda: list(inputs), compute), 3)
        self.assertEqual(results.of("n", lambda: list(inputs), compute), 3)


class AssumedTest(unittest.TestCase):
    """A contract counts where some area verifies its module. A mounted module that no area
    verifies gives its callers a contract that nothing checked."""

    CONTRACT = "#[verus_spec(out => ensures out == 1)]\n"
    STEP = (CONTRACT + "pub fn step() -> u8 { 1 }\n"
            "pub mod inner {\n" + CONTRACT + "pub fn deep() -> u8 { 1 }\n}\n"
            "#[cfg(not(verus_keep_ghost))]\n" + CONTRACT + "pub fn native() -> u8 { 1 }\n"
            "pub fn plain() -> u8 { 1 }\n#[verus_verify(dual_spec)]\npub fn linked() -> u8 { 1 }\n")
    MOUNT = '#[path = "../../../src/step.rs"]\nmod step;\nmod laws;\n'

    def statuses(self, *flags: list[str], mount: str = MOUNT) -> dict[str, tuple[str, str]]:
        """The status and basis of each function of STEP, with one area for each list of flags."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            tree = {"Cargo.toml": '[package]\nname = "sample"\n', "src/step.rs": self.STEP,
                    "links.json": json.dumps({"registrations": [
                        {"source": "src/step.rs", "function": "linked", "lean": "Sample.linked"}]}),
                    "scope.json": json.dumps({"units": [], "exclude": ["verification/"], "links": ["links.json"],
                                              "verus_areas": ["verification/verus"]})}
            for number, selection in enumerate(flags):
                area = f"verification/verus/area{number}"
                tree |= {f"{area}/area.json": json.dumps({"flags": selection}), f"{area}/proof.rs": mount,
                         f"{area}/laws.rs": "proof fn law() {}\n"}
            for path, text in tree.items():
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_text(text)
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "add", "."], cwd=root, check=True)
            rows, _ = census.census(census.Repo(root, root / "scope.json"))
            return {r["name"]: (r["status"], r["basis"]) for r in rows}

    ASSUMED = ("open", census.ASSUMED_BASIS)

    def test_a_module_that_the_flags_leave_out_is_assumed(self):
        found = self.statuses(["--verify-module", "laws"])
        self.assertEqual((found["step"], found["deep"]), (self.ASSUMED, self.ASSUMED))
        self.assertEqual(found["plain"], ("open", "mounted without its own contract"))

    def test_a_selected_module_is_verified_with_what_it_holds(self):
        for flags in ([], ["--verify-module", "step"], ["--verify-module=step"]):
            found = self.statuses(flags)
            self.assertEqual((found["step"], found["deep"]), (("verified", "area0"), ("verified", "area0")), flags)

    def test_a_link_needs_the_body_verified(self):
        self.assertEqual(self.statuses(["--verify-module", "step"])["linked"], ("linked", "Sample.linked"))
        self.assertEqual(self.statuses(["--verify-module", "laws"])["linked"][0], "open")

    def test_an_inner_module_can_be_left_out(self):
        found = self.statuses(["--verify-only-module", "step"])
        self.assertEqual((found["step"], found["deep"]), (("verified", "area0"), self.ASSUMED))
        found = self.statuses(["--verify-module", "step::inner"])
        self.assertEqual((found["step"], found["deep"]), (self.ASSUMED, ("verified", "area0")))

    def test_only_the_areas_that_verify_are_named(self):
        self.assertEqual(self.statuses(["--verify-module", "laws"], ["--verify-module", "step"])["step"],
                         ("verified", "area1"))

    def test_code_that_verus_does_not_see_is_not_verified(self):
        self.assertEqual(self.statuses([])["native"], self.ASSUMED)
        hidden = "#[cfg(not(verus_keep_ghost))]\n" + self.MOUNT
        self.assertEqual(self.statuses([], mount=hidden)["step"], self.ASSUMED)


class MarkerTest(unittest.TestCase):
    """What a marker of Verus on an item means for the census, in a module that an area verifies."""

    CONTRACT = AssumedTest.CONTRACT

    def status(self, source: str) -> dict[str, tuple[str, str]]:
        case = AssumedTest()
        case.STEP = source
        return case.statuses([])

    def test_a_function_that_verus_passes_over_is_open(self):
        skipped = ("open", census.EXTERNAL_BASIS)
        step = "pub fn step(n: u8) -> u8 { if n > 1 { 1 } else { n } }\n"
        for marker in ("#[verifier::external]\n", "#[verifier(external)]\n", "#[verus_verify(external)]\n",
                       "#[cfg_attr(verus_keep_ghost, verifier::external)]\n"):
            self.assertEqual(self.status(marker + step)["step"], skipped, marker)
            # Its contract is read by nobody, so it changes nothing.
            self.assertEqual(self.status(marker + self.CONTRACT + step)["step"], skipped, marker)
        self.assertEqual(self.status("pub struct S;\n#[verifier::external]\nimpl S {\n" + self.CONTRACT + step + "}\n")
                         ["step"], skipped)
        self.assertEqual(self.status("#![verifier::external]\n" + self.CONTRACT + step)["step"], skipped)
        self.assertEqual(self.status(self.CONTRACT + step)["step"], ("verified", "area0"))

    def test_a_contract_taken_as_given_is_trusted(self):
        for marker in ("#[verifier::external_body]\n", "#[verifier::external_fn_specification]\n"):
            self.assertEqual(self.status(marker + self.CONTRACT + "pub fn step() -> u8 { 1 }\n")["step"],
                             ("trusted", "contract taken as given"), marker)

    def test_a_contract_of_a_trait_is_one_where_the_report_must_name_the_body(self):
        spec = "#[cfg_attr(verus_keep_ghost, verus_verify)]\n"
        source = (spec + "pub trait Plan { " + self.CONTRACT.strip() + " fn step() -> u8; }\n" + "%s"
                  "impl Plan for Read {\nfn step() -> u8 { if true { 1 } else { 1 } }\n}\n")
        found = census.scan(source % spec)
        self.assertEqual((found["declares"], found["items"][0]["of"]), ({"Plan": ["step"]}, "Plan"))
        self.assertIsNone(census.scan(source % "")["items"][0]["of"])
        # The area of this fixture requires no function by name, so the body stays open.
        self.assertEqual(self.status(source % spec)["step"][0], "open")

    def test_a_type_that_is_only_named_is_no_function(self):
        named = ("verus! {\n#[verifier::external_type_specification]\n#[verifier::external_body]\n"
                 "pub struct Named(Foreign);\n}\n")
        self.assertEqual(self.status(named), {})
        self.assertEqual(self.status(named + self.CONTRACT + "pub fn step() -> u8 { 1 }\n"),
                         {"step": ("verified", "area0")})



class NoMethod(unittest.TestCase):
    """A dot never calls a function without `self`."""

    def test_a_function_without_self_does_not_stand_for_a_method_of_a_collection(self):
        lib = """pub trait Get: Sized { fn get(n: usize) -> Option<Self>; }
impl Get for Vec<u64> { fn get(n: usize) -> Option<Self> { checked(n) } }
pub fn checked(n: usize) -> Option<Vec<u64>> { if n > 3 { None } else { Some(vec![]) } }
pub fn f(held: &Vec<u8>, n: usize) -> Option<&u8> { held.get(n) }
"""
        row = certified(lib)["f"]
        self.assertEqual(row["status"], "open")
        self.assertIn("calls Vec.get(), which is not a listed", row["reason"])


class Port(unittest.TestCase):
    """The port of a plan: each request goes to the method of its own name, and the answer comes back by that name."""

    LIB = """
pub enum Call { MoveTo { from: u64, onto: u64 }, Get, Drop { from: u64 } }
pub enum Reply { MoveTo(u64), Get(u64), Drop(u64) }
pub trait Store {
    async fn move_to(&self, key: u64, from: u64, onto: u64) -> u64;
    async fn get(&self, key: u64) -> u64;
    async fn drop(&self, key: u64, from: u64) -> u64;
}
pub struct Disk;
impl Store for Disk {
    async fn move_to(&self, key: u64, from: u64, onto: u64) -> u64 { checked(from) }
    async fn get(&self, key: u64) -> u64 { checked(key) }
    async fn drop(&self, key: u64, from: u64) -> u64 { %s(from) }
}
pub fn checked(n: u64) -> u64 { if n > 3 { 3 } else { n } }
pub fn unproved(n: u64) -> u64 { if n > 3 { 3 } else { n } }
"""
    PORT = """pub async fn perform(store: &dyn Store, key: u64, call: Call) -> Reply {
    match call {
        Call::MoveTo { from, onto } => Reply::MoveTo(store.move_to(key, from.clone(), onto).await),
        Call::Get => Reply::Get(store.get(key).await),
        Call::Drop { from } => Reply::Drop(store.drop(key, &from).await),
    }
}
"""

    def row(self, port: str, behind="checked") -> dict:
        return certified(self.LIB % behind + port)["perform"]

    def test_a_port_counts_over_covered_methods(self):
        row = self.row(self.PORT)
        self.assertEqual((row["status"], row["basis"]), ("glue", PORT_BASIS), row.get("reason"))

    def test_a_port_over_an_open_method_is_no_glue_but_its_names_are_held(self):
        row = self.row(self.PORT, "unproved")
        self.assertEqual((row["status"], row["port"]), ("open", True))
        self.assertIn("calls drop", row["reason"])

    def test_a_port_with_an_error_counts_for_nothing(self):
        for old, new in (
            ("Reply::Get(store.get(key)", "Reply::Get(store.drop(key, key)"),  # a swapped call
            ("Reply::Get(", "Reply::Drop("), ("Reply::Drop(", "Reply::Get("),  # a swapped reply
            ("from.clone(), onto)", "onto, from.clone())"),  # two swapped fields of one type
            ("(key, from.clone(), onto)", "(key, from.clone())"),  # a field left out
            ("(key, from.clone(), onto)", "(key, from.clone(), from)"),  # a field used twice
            ("Call::MoveTo { from, onto }", "Call::MoveTo { from, .. }"),
            ("Call::MoveTo { from, onto }", "Call::MoveTo { from: onto, onto: from }"),
            ("Call::Get =>", "_ =>"), ("Call::Get =>", "other =>"), ("Call::Get =>", "Call::Get if key > 1 =>"),
            ("        Call::Get => Reply::Get(store.get(key).await),\n", ""),
            ("Call::Get => Reply::Get(store.get(key).await)", "Call::Get => { store.get(key).await; Reply::Get(store.get(key).await) }"),
            ("store.get(key)", "store.get(7)"), ("store.get(key)", "store.get(checked(key))"),
            ("store.get(key).await)", "store.get(key).await?)"), ("store.get(key).await)", "checked(store.get(key).await))"),
            ("store.get(key).await)", "if key > 1 { 0 } else { store.get(key).await })"),
            ("    match call {", "    store.get(key).await;\n    match call {"),
            ("    match call {", "    let key = 7;\n    match call {"),
            ("    }\n}\n", "    };\n    Reply::Get(key)\n}\n"),
            ("(store: &dyn Store, key: u64, call: Call)", "(store: &dyn Store, key: u64, from: u64, call: Call)"),
            ("store: &dyn Store", "store: &Disk"),
        ):
            self.assertIn(old, self.PORT)
            row = self.row(self.PORT.replace(old, new, 1))
            self.assertEqual((row["status"], row.get("port", False)), ("open", False), new)


class Locked(unittest.TestCase):
    """The lock whose guard gives back the wake that it owes."""

    TEXT = """use std::ops::{Deref, DerefMut};
use parking_lot::{Mutex, MutexGuard};
use tokio::sync::{Notify, futures::Notified};
use super::Held;
pub(super) struct Gate { state: Mutex<Held>, roomy: Notify }
pub(super) struct Turn<'a> { state: MutexGuard<'a, Held>, wake: Wake<'a> }
struct Wake<'a> { roomy: &'a Notify, due: bool }
impl Gate {
    pub(super) fn new(state: Held) -> Self { Self { state: Mutex::new(state), roomy: Notify::new() } }
    pub(super) fn lock(&self) -> Turn<'_> { Turn { state: self.state.lock(), wake: Wake { roomy: &self.roomy, due: false } } }
    pub(super) fn roomy(&self) -> Notified<'_> { self.roomy.notified() }
}
impl Deref for Turn<'_> { type Target = Held; fn deref(&self) -> &Held { &self.state } }
impl DerefMut for Turn<'_> { fn deref_mut(&mut self) -> &mut Held { &mut self.state } }
impl Drop for Turn<'_> { fn drop(&mut self) { self.wake.due = self.state.take_wake(); } }
impl Drop for Wake<'_> { fn drop(&mut self) { if self.due { self.roomy.notify_waiters(); } } }
"""

    def test_the_drop_of_the_turn_counts_by_the_call_that_it_makes(self):
        lib = """mod locked;
pub struct Held { due: bool }
impl Held { %s pub fn take_wake(&mut self) -> bool { if self.due { self.due = false; true } else { false } } }
"""
        for marker, status in (("", "glue"), ("/* open */", "open")):
            with patch.dict(globals(), COVERED=COVERED | {"take_wake"}):
                rows = certified(lib % marker, {"src/locked.rs": self.TEXT}, each=True)
            turn = min((r for r in rows if r["name"] == "drop"), key=lambda r: r["line"])
            self.assertEqual(turn["status"], status)

    def found(self, text: str) -> list[str]:
        rows = certified("mod locked;\npub struct Held;\n", {"src/locked.rs": text}, each=True)
        return sorted(r["name"] for r in rows if r["basis"] == LOCKED_BASIS and r["status"] == "glue")

    def test_the_whole_shape_counts(self):
        self.assertEqual(self.found(self.TEXT), ["drop", "lock", "roomy"])
        self.assertEqual(self.found("//! What it is.\n" + self.TEXT.replace("struct Wake", "/// A wake.\nstruct Wake")),
                         ["drop", "lock", "roomy"])

    def test_a_shape_with_any_other_text_counts_for_nothing(self):
        for old, new in (
            ("notify_waiters", "notify_one"), ("due: false", "due: true"), ("if self.due", "if !self.due"),
            ("{ state: MutexGuard<'a, Held>, wake: Wake<'a> }", "{ wake: Wake<'a>, state: MutexGuard<'a, Held> }"),
            ("impl Deref for", "impl Gate { fn peek(&self) { self.state.try_lock(); } }\nimpl Deref for"),
            ("self.state.take_wake()", "false"), ("parking_lot::", "crate::other::"),
            ("use super::Held;", "use super::Held;\nuse crate::other::Notify;"),
        ):
            self.assertIn(old, self.TEXT)
            self.assertEqual(self.found(self.TEXT.replace(old, new, 1)), [], new)



class Timed(unittest.TestCase):
    """The lock under which each step gets the time that was read there."""

    TEXT = """use std::{sync::Arc, time::Duration};
use parking_lot::Mutex;
use crate::LeaseClock;
pub(crate) struct Timed<S> { state: Mutex<S>, clock: Arc<dyn LeaseClock> }
impl<S> Timed<S> {
    pub(crate) fn new(state: S, clock: Arc<dyn LeaseClock>) -> Self { Self { state: Mutex::new(state), clock } }
    pub(crate) fn step<R>(&self, step: impl FnOnce(&mut S, Duration) -> R) -> R {
        let mut state = self.state.lock();
        let now = self.clock.now();
        step(&mut state, now)
    }
}
"""
    TICKS = (TEXT.replace("use std::{sync::Arc, time::Duration};", "use std::sync::Arc;")
             .replace("use crate::LeaseClock;", "use bijection_effects::{Monotonic, Tick};")
             .replace("LeaseClock", "Monotonic").replace("Duration", "Tick"))

    def found(self, text: str, path="keyhome/src/leases/timed.rs") -> list[str]:
        rows = certified("", {path: text}, each=True)
        return sorted(r["name"] for r in rows if r["basis"] == TIMED_BASIS and r["status"] == "glue")

    def test_the_whole_shape_counts_over_its_two_clocks(self):
        self.assertEqual(self.found(self.TEXT), ["step"])
        self.assertEqual(self.found("//! What it is.\n" + self.TEXT.replace("    pub(crate) fn step", "    /// A step.\n    pub(crate) fn step")), ["step"])
        self.assertEqual(self.found(self.TICKS, "keeper/src/timed.rs"), ["step"])

    def test_a_clock_of_another_crate_or_file_counts_for_nothing(self):
        self.assertEqual(self.found(self.TEXT, "keeper/src/timed.rs"), [])
        self.assertEqual(self.found(self.TEXT, "keyhome/src/leases.rs"), [])

    def test_a_shape_with_any_other_text_counts_for_nothing(self):
        lock, now = "        let mut state = self.state.lock();\n", "        let now = self.clock.now();\n"
        for old, new in (
            (lock + now, now + lock),
            (now, now + now),
            (now, ""),
            (now, "        let now = self.now;\n"),
            ("(&self, step:", "(&self, now: Duration, step:"),
            ("step(&mut state, now)", "drop(state); step(&mut self.state.lock(), now)"),
            ("    pub(crate) fn step", "    pub(crate) fn held(&self) -> parking_lot::MutexGuard<'_, S> { self.state.lock() }\n    pub(crate) fn step"),
            ("{ state: Mutex<S>, clock", "{ pub(crate) state: Mutex<S>, clock"),
            (", clock: Arc<dyn LeaseClock> }", ", pub(crate) clock: Arc<dyn LeaseClock> }"),
            ("use parking_lot::Mutex;", "use std::sync::Mutex;"),
            ("use parking_lot::Mutex;", "use crate::other::Mutex;"),
            ("use crate::LeaseClock;", "use crate::other::LeaseClock;"),
            ("use crate::LeaseClock;", "use crate::LeaseClock;\nuse crate::other::Arc;"),
            ("    pub(crate) fn step", "    #[cfg(any())]\n    pub(crate) fn step"),
        ):
            self.assertIn(old, self.TEXT)
            self.assertEqual(self.found(self.TEXT.replace(old, new, 1)), [], new)
        self.assertEqual(self.found(self.TEXT.replace("LeaseClock", "OtherClock")), [])
        self.assertEqual(self.found(self.TEXT.replace("LeaseClock", "Monotonic")), [])



class PassedOver(unittest.TestCase):
    """An impl that Verus does not read, of a trait that states a contract."""

    TRAIT = "#[cfg_attr(verus_keep_ghost, verus_verify)]\ntrait Below {\n    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out))]\n    fn below(&self) -> bool;\n    fn plain(&self) -> bool;\n}\n"

    def test_the_scan_names_the_contract_and_each_impl_that_no_attribute_covers(self):
        body = "impl Below for u8 {\n    fn below(&self) -> bool { *self < 8 }\n}\n"
        for before, trait in (("", "Below"), ("#[cfg_attr(verus_keep_ghost, verus_verify)]\n", None),
                              ("#[cfg_attr(verus_keep_ghost, verifier::external)]\n", None)):
            found = census.scan(self.TRAIT + before + body)
            self.assertEqual(found["declares"], {"Below": ["below"]})
            self.assertEqual([item["unread"] for item in found["items"]], [trait], before)

    def test_an_impl_without_a_trait_and_a_type_in_a_signature_are_none(self):
        found = census.scan(self.TRAIT + "impl Wide { fn below(&self) -> bool { true } }\n"
                            "fn made() -> impl Iterator<Item = u8> { g() }\n")
        self.assertEqual([item["unread"] for item in found["items"]], [None, None])

    def test_its_methods_are_open_and_never_glue_and_have_a_count_of_their_own(self):
        below = "impl Below for u8 {\n    fn below(&self) -> bool { true }\n    fn plain(&self) -> bool { true }\n}\n"
        axiom = ("verus! {\naxiom fn taken() ensures 1 == 1;\n"
                 "#[verifier::external_body]\nproof fn given() ensures 1 == 1 {}\n}\n")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            for path, text in {"Cargo.toml": '[package]\nname = "sample"\n', "src/lib.rs": self.TRAIT + below + axiom,
                               "scope.json": json.dumps({"units": [], "mechanical_glue": {"methods": []}}),
                               "verification/verus/area/away.rs": "verus! {\n#[verifier::external_body]\nfn away() {}\n}\n"}.items():
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_text(text)
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "add", "."], cwd=root, check=True)
            rows, _ = census.census(census.Repo(root, root / "scope.json"))
            self.assertEqual([(r["status"], r["basis"]) for r in rows if r["name"] == "below"], [("open", census.UNREAD_IMPL)])
            self.assertEqual(census.assumed(rows), 1)
            trust = census.trust_line(root)
        self.assertIn("axioms 1 (in shipped files 1, in files of the proofs 0)", trust)
        self.assertIn("external bodies in shipped files 1", trust)
        self.assertIn("external bodies in stand-ins 1, in 1 files", trust)


class LawfulTypes(unittest.TestCase):
    """A contract that asks something of a type parameter counts only with a law that names the types that ship."""

    LIB = ("mod order;\n#[cfg(verus_keep_ghost)]\nuse order::stands;\n"
           "#[cfg_attr(verus_keep_ghost, verus_spec(out => requires stands::<K>(), ensures out))]\n"
           "pub fn told<K: Ord>(key: K) -> bool { true }\n"
           "#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out))]\npub fn free<K: Ord>(key: K) -> bool { true }\n")
    ORDER = ("verus! {\npub open spec fn stands<K: Ord>() -> bool { obeys_cmp::<K>() }\n"
             "pub open spec fn other<K: Ord>() -> bool { true }\n"
             "pub proof fn keys_stand() ensures obeys_cmp::<Key>() {}\n"
             "pub proof fn weak() ensures obeys_eq_spec::<Key>() {}\n"
             "pub proof fn any<K: Ord>() ensures obeys_cmp::<K>() {}\n}\n")

    def unmet(self, row: str | None, order=None):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            laws = {f"proof::order::{name}": "src/order.rs" for name in ("keys_stand", "weak", "any")}
            (root / "verus/keys").mkdir(parents=True)
            (root / "verus/keys/area.json").write_text(json.dumps({"required_functions": laws}))
            table = root / "laws.tsv"
            if row:
                table.write_text("path\tfunction\tlaw\ttypes\n" + row + "\n")
            said = {path: census.read_premises(text, census.scan(text)["items"])
                    for path, text in (("src/lib.rs", self.LIB), ("src/order.rs", order or self.ORDER))}
            drifted = []
            owed = census.premises.unmet(root, table, ["verus"], None, said, lambda path: "", lambda path: None, drifted)
            return sorted(name for _, _, name in owed), drifted

    def test_a_premise_behind_a_name_is_found_and_a_law_of_the_shipped_type_gives_it(self):
        self.assertEqual(self.unmet(None), (["told"], []))
        self.assertEqual(self.unmet("src/lib.rs\ttold\tkeys::keys_stand\tKey"), ([], []))

    def test_a_law_that_says_less_leaves_it_open(self):
        self.assertEqual(self.unmet("src/lib.rs\t*\tkeys::weak\tKey"), (["told"], []))

    def test_a_row_without_such_a_law_is_refused(self):
        for law, types, why in (("keys::any", "Key", "type parameter"), ("keys::gone", "Key", "no proof function"),
                                ("keys::keys_stand", "Other", "does not name Other"), ("keys::keys_stand", "", "does not name any type")):
            owed, drifted = self.unmet(f"src/lib.rs\ttold\t{law}\t{types}")
            self.assertEqual(owed, ["told"])
            self.assertIn(why, "".join(drifted))
        self.assertIn("no contract there", "".join(self.unmet("src/lib.rs\tfree\tkeys::keys_stand\tKey")[1]))


class VerusOnlyArguments(unittest.TestCase):
    """A contract that asks something of an argument that only Verus sees counts when every shipped call gives the argument."""

    WITH = ("#[cfg_attr(verus_keep_ghost, verus_spec(out =>\n    with Ghost(at): Ghost<int>\n    requires at < 3,\n    ensures out,\n))]\n"
            "pub fn told(key: u8) -> bool { true }\n")
    UNDER = ("#[cfg_attr(verus_keep_ghost, verus_spec(out => requires at@ < 3, ensures out))]\n"
             "pub fn told(key: u8, #[cfg(verus_keep_ghost)] at: Ghost<int>) -> bool { true }\n")
    CALLS = "fn near(at: u8) -> bool {\n    #[cfg(verus_keep_ghost)]\n    proof_with! { Ghost(2) }\n    let said = told(at);\n    said\n}\n"

    def ungiven(self, step: str, caller: str = ""):
        said = {path: census.read_premises(text, census.scan(text)["items"])
                for path, text in (("a/src/step.rs", step), ("a/src/lib.rs", caller))}
        return sorted(name for _, _, name in census.premises.ungiven(said, lambda path: path.partition("/")[0]))

    def test_both_spellings_are_found_and_a_call_that_gives_the_argument_settles_them(self):
        self.assertEqual(self.ungiven(self.WITH), ["told"])
        self.assertEqual(self.ungiven(self.UNDER), ["told"])
        self.assertEqual(self.ungiven(self.WITH + self.CALLS), [])
        self.assertEqual(self.ungiven(self.UNDER, "fn far() -> bool { step::told(1, #[cfg(verus_keep_ghost)] Ghost(2)) }\n"), [])

    def test_one_call_that_leaves_it_out_opens_the_function_again(self):
        for caller in ("fn far() -> bool { step::told(1) }\n", "use step::told;\nfn far() -> bool { told(1) }\n"):
            self.assertEqual(self.ungiven(self.WITH + self.CALLS, caller), ["told"])

    def test_a_call_in_a_test_or_of_another_function_says_nothing(self):
        for caller in ("#[cfg(test)]\nmod tests {\n    #[test]\n    fn far() { step::told(1); }\n}\n", "fn far() -> bool { other::told(1) }\n",
                       "fn told() -> bool { step::told(1, #[cfg(verus_keep_ghost)] Ghost(2)) }\nfn far() -> bool { told(1) }\n"):
            self.assertEqual(self.ungiven(self.WITH + self.CALLS, caller), [])

    def test_an_argument_that_nothing_is_asked_of_is_free(self):
        self.assertEqual(self.ungiven(self.WITH.replace("requires at < 3,", "requires key < 3,")), [])


class NotShipped(unittest.TestCase):
    """A package that a rule keeps out of every production build has a line of its own beside the total."""

    def counted(self, forbidden: str):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            unit = {"prefix": "engine/", "tier": "not-shipped", "reason": "a test engine", "rule": {"file": "rule.py", "list": "KEPT_OUT"}}
            for path, text in {"Cargo.toml": '[package]\nname = "sample"\n', "src/lib.rs": "fn shipped() {}\n",
                               "engine/Cargo.toml": '[package]\nname = "engine"\n', "engine/src/lib.rs": "fn apart() {}\n",
                               "rule.py": f'KEPT_OUT = frozenset({{"{forbidden}"}})\nOTHER = "engine"\n',
                               "scope.json": json.dumps({"units": [unit], "mechanical_glue": {"methods": []}})}.items():
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_text(text)
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "add", "."], cwd=root, check=True)
            rows, _ = census.census(census.Repo(root, root / "scope.json"))
            return rows, census.scoreboard("sample", rows)

    def test_its_functions_are_no_part_of_the_total_and_are_counted_beside_it(self):
        rows, said = self.counted("engine")
        self.assertEqual([r["name"] for r in census.shipped(rows)], ["shipped"])
        self.assertIn("/1 in scope", said)
        self.assertIn("every production build (engine): 1 functions", said)

    def test_a_package_that_the_rule_does_not_name_stays_in_the_total(self):
        with self.assertRaises(SystemExit):
            self.counted("another")


if __name__ == "__main__":
    unittest.main()
