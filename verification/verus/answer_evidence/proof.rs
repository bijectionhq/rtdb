#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/cut/judge.rs"]
mod judge;

use vstd::prelude::*;

verus! {

fn committed_answer<T>(tip: Option<judge::SignedTip>, opened_after: u64, cut: u64, answer: T) -> (out: Option<T>)
    ensures
        out is Some <==> (tip matches Some(signed) && cut <= signed.last && cut <= signed.commit),
        out is Some ==> out == Some(answer),
{
    match judge::reaches(tip, opened_after, cut) {
        Some(standing) => judge::committed_only(standing, answer),
        None => None,
    }
}

}

fn main() {}
