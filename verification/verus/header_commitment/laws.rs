//! What the writer and the reader of a header may conclude from one another.

use crate::commitment::{Commitment, commits, decision, named, names_decision, of_decision, recorded};
use vstd::prelude::*;

verus! {

/// The reader of a reply sees only the header. Whatever decision it names, a body that opened under the header records
/// that decision and no other. This is the last clause of `Faithful`.
fn opened_names_recorded<Idle>(header: &Option<Commitment<Idle>>, body: Option<[u8; 32]>, other: Option<[u8; 32]>) {
    let shown = decision(header);
    if names_decision(header, body) {
        assert(recorded(shown) == recorded(body));
        if names_decision(header, other) {
            assert(recorded(other) == recorded(body));
        }
    }
}

/// Every header the writer builds opens over the body it was built for.
fn written_opens<Idle>(body: Option<[u8; 32]>) -> (header: Option<Commitment<Idle>>)
    ensures commits(header, body), named(header) == recorded(body),
{
    let header = of_decision::<Idle>(body);
    let opens = names_decision(&header, body);
    assert(opens);
    header
}

/// A header built for one decision opens over no body that records another, and evidence of another kind over none
/// that records any.
fn foreign_is_refused<Idle>(body: Option<[u8; 32]>, other: Option<[u8; 32]>, restore: [u8; 32], idle: Idle) {
    let header = of_decision::<Idle>(body);
    let opens = names_decision(&header, other);
    assert(opens == (recorded(body) == recorded(other)));
    let restored = names_decision(&Some(Commitment::<Idle>::Restore(restore)), other);
    let idled = names_decision(&Some(Commitment::IdleTail(idle)), other);
    assert(!restored && !idled);
}

} // verus!
