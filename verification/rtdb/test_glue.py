#!/usr/bin/env python3
"""Cases of the mechanical glue rule: `python3 -m unittest test_glue` in this directory.

`rejected` cases are the ones that matter: each is a real decision, or a callee the source
does not determine, and must never be certified. `accepted` cases keep the rule useful.
"""

import json
import tempfile
import unittest
from pathlib import Path

import census
from glue import certify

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
    pub port: Arc<dyn Port>, pub even: Box<dyn Even>, pub open: bool, pub hook: fn(u64) -> u64,
}
pub fn checked(n: u64) -> u64 { if n > 3 { 3 } else { n } }
pub fn unproved(n: u64) -> u64 { if n > 3 { 3 } else { n } }
pub const LIMIT: u64 = 7;
"""
COVERED = {"checked", "arrives"}


def certified(source: str, files: dict[str, str] | None = None) -> dict[str, dict]:
    """The census rows of a one-crate repository after the rule ran, by function name."""
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        tree = {"src/lib.rs": source, **(files or {})}
        (root / "Cargo.toml").write_text('[package]\nname = "sample"\n[dependencies]\n'
                                         'parking_lot = "1"\ntokio = "1"\nanyhow = "1"\n')
        rows = []
        for path, text in tree.items():
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_text(text)
            for item in census.scan(text)["items"]:
                covered = item["name"] in COVERED
                rows.append({"path": path, "line": item["line"], "kind": item["kind"], "name": item["name"],
                             "tier": "kernel", "status": "verified" if covered else "open", "basis": "-",
                             "item": item})
        certify(rows, CONFIG, root, list(tree))
        return {r["name"]: r for r in rows}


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
                           "u64::min(n, 3)", "self.names.get(0).copied().unwrap_or_default()", "self.names.len()",
                           "self.names.iter().sum()", "self.names.first().map(checked).unwrap_or(n)"):
            self.reject("fn f(&self, n: u64) -> u64 { " + expression + " }")
        for expression in ("self.names.is_empty()", "self.names.contains(&n)", "n.eq(&3)", "matches!(n, 0)",
                           "self.names.iter().any(|x| true)"):
            self.reject("fn f(&self, n: u64) -> bool { " + expression + " }")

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
        self.reject("fn f(&self, n: u64) -> Result<u64, Wide> { self.inner.checked(n).map_err(|e| Wide(e)) }", "closure")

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

    def test_text(self):
        self.reject('fn f(&self) -> String { format!("{}", self.inner) }')
        self.reject('fn f<T: std::fmt::Display>(&self, x: T) -> String { format!("{x}") }')

    def test_rewritten_and_conditional_bodies(self):
        self.reject("#[memoize] fn f(&self, n: u64) -> u64 { checked(n) }", "may rewrite")
        self.reject('fn f(&self, n: u64) -> u64 { #[cfg(feature = "x")] return 0; checked(n) }')
        self.reject("fn f(&self, n: u64) -> u64 { unsafe { checked(n) } }", "unsafe")
        self.reject("fn f(&self, n: u64) -> u64 { fn checked(n: u64) -> u64 { 0 } checked(n) }", "declares an item")

    def test_retain_predicate(self):
        self.reject("fn f(&mut self) { self.names.retain(|x| true); }", "closure")
        self.reject("fn f(&mut self, keep: fn(&u64) -> bool) { self.names.retain(keep); }", "predicate")

    def test_words_in_text_do_not_hide_a_branch(self):
        self.reject('fn f(&self, n: u64) -> u64 { /* } */ let s = "}"; if self.open { checked(n) } else { 0 } }', "if")
        self.reject("fn f(&self, n: u64) -> u64 { let c = '{'; if self.open { checked(n) } else { 0 } }", "if")
        self.reject('fn f(&self, n: u64) -> u64 { let s = r#""}"#; if self.open { checked(n) } else { 0 } }', "if")


class Accepted(unittest.TestCase):
    def accept(self, function: str):
        row = certified(PRELUDE + "\nimpl Shell {\n" + function + "\n}\n")["f"]
        self.assertEqual(row["status"], "glue", f"{function}: {row.get('reason')}")

    def test_a_struct_pattern_it_cannot_read_ends(self):
        for pattern in ("Inner { #[cfg(test)] count, state: _ }", "Inner { count: n @ 1, .. }", "Inner { count: 1 | 2, .. }"):
            self.reject("fn f(&self, n: u64) -> u64 { let %s = self.inner; checked(n) }" % pattern, "outside the mechanical grammar")

    def test_projection_and_construction(self):
        self.accept("fn f(&self) -> u64 { self.inner.count }")
        self.accept("fn f(&self) -> &Inner { &self.shared }")
        self.accept("fn f(inner: Inner) -> Arc<Inner> { Arc::new(inner) }")
        self.accept("fn f(count: u64, state: State) -> Inner { Inner { count, state } }")
        self.accept("fn f(n: u64) -> State { State::Closed(n) }")
        self.accept("fn f(&mut self, n: u64) { self.inner.count = n; }")
        self.accept("fn f(&self) -> Inner { self.inner.clone() }")

    def test_forwarding(self):
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.inner.checked(n) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { let x = self.shared.checked(n)?; Ok(x) }")
        self.accept("async fn f(&self) -> Result<u64, Failure> { Ok(self.inner.arrives().await?) }")
        self.accept("fn f(&self, n: u64) -> impl std::future::Future<Output = u64> { async move { checked(n) } }")
        self.accept("fn f(&self, n: u64) -> u64 { crate::checked(n) }")
        self.accept("fn f(&self, n: u64) -> u64 { self.even.even(n) }")
        self.accept('fn f(&self, n: u64) -> u64 { tracing::info!(count = n, "asked"); checked(n) }')

    def test_guards_and_collections(self):
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.locked.lock().unwrap().checked(n) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.guarded.read().unwrap().checked(n) }")
        self.accept("fn f(&self, n: u64) -> Result<u64, Failure> { self.plain.lock().checked(n) }")
        self.accept("fn f(&mut self, n: u64) { self.names.push(n); }")


if __name__ == "__main__":
    unittest.main()
