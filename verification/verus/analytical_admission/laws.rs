use crate::{lex, reply_step::{Envelope, Selection, advances, envelope, select_cut}};
use vstd::prelude::*;

verus! {

/// An exact selection cannot splice a cut from another database into an admitted envelope.
fn exact_identity<T>(
    request: &[u8], received: &[u8], outcome: Option<T>, cut: &[u8], position: u64, requested: u64, timed: bool,
) {
    let reply = envelope(received, request, outcome);
    let selection = select_cut(cut, request, position, requested, timed);
    if let Envelope::Addressed(value) = reply {
        assert(outcome == Some(value));
        if matches!(selection, Selection::Exact) {
            assert(received@ == cut@ && cut@ == request@ && request@.len() == 16);
            assert(position == requested && (position > 0 || !timed));
        }
    }
}

/// No pair of successful page transitions can return to the original cursor.
fn forward_only(a: &[u8], b: &[u8], x: Option<i64>, y: Option<i64>) {
    let forward = advances(a, b, x, y);
    let back = advances(b, a, y, x);
    proof! { lex::order(a@, b@); }
    assert(!(forward && back));
}

/// A continuation can skip an intermediate page without losing strict progress.
fn skip_page(a: &[u8], b: &[u8], c: &[u8], x: Option<i64>, y: Option<i64>, z: Option<i64>) {
    let first = advances(a, b, x, y);
    let second = advances(b, c, y, z);
    let direct = advances(a, c, x, z);
    proof! {
        if lex::before(a@, b@) && lex::before(b@, c@) {
            lex::transitive(a@, b@, c@);
        }
    }
    assert(first && second ==> direct);
}

}
