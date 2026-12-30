//! What the writer and the reader of a header may conclude from one another.

use crate::commitment::{Commitment, commits, decision, named, names_decision, of_decision, recorded};
use crate::decided::Decided;
use crate::stated::stated;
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

/// The writer's seal of one recorded decision. The header names the statement made of the held decision, and the body is
/// the one encoded from that decision, so neither can come from another record.
fn sealed_header<T, D, B, E, Idle, State: FnOnce(&T) -> Result<Option<[u8; 32]>, E>>(
    held: Decided<T, D, B>, state: State,
) -> (out: Option<(Option<Commitment<Idle>>, B)>)
    requires call_requires(state, (&held.decision(),)),
    ensures
        out matches Some((header, body)) ==> held.body() == Some(body) && exists|digest: Option<[u8; 32]>|
            #[trigger] call_ensures(state, (&held.decision(),), Ok(digest)) && commits(header, digest),
{
    let (sealed, _rest) = held.seal(state);
    match sealed {
        Some((Ok(digest), body)) => {
            let header = of_decision::<Idle>(digest);
            assert(call_ensures(state, (&held.decision(),), Ok(digest)) && commits(header, digest));
            Some((header, body))
        }
        _ => None,
    }
}

/// Whether `body` reads back to a decision with the statement of `decision`. This is what the transaction codec owes
/// (`encode_tx_entry` and `EntryBatch::read`), and the only thing assumed of it here.
pub open spec fn keeps_the_statement<T, B>(
    decision: T, body: B, read: spec_fn(B) -> Option<T>, statement: spec_fn(T) -> Option<[u8; 32]>,
) -> bool {
    read(body) matches Some(back) && statement(back) == statement(decision)
}

/// `encode_decided`, from the decision the pipeline holds to the header it signs. The header names the statement of the
/// decision that a reader of the body finds. It is the clause on one record in Bijection's `OwnLog`: a header that names
/// `o` stands over a record whose decision commits to `o`.
fn names_what_its_body_reads<T, D, B, E, Idle, Encode: FnOnce(&T, &D) -> Result<B, E>, State: FnOnce(&T) -> Result<Option<[u8; 32]>, E>>(
    held: Decided<T, D, B>, encode: Encode, state: State,
    Ghost(read): Ghost<spec_fn(B) -> Option<T>>, Ghost(statement): Ghost<spec_fn(T) -> Option<[u8; 32]>>,
) -> (out: Option<(Option<Commitment<Idle>>, B)>)
    requires
        held.deferred() matches Some(parts) ==> call_requires(encode, (&held.decision(), &parts)),
        call_requires(state, (&held.decision(),)),
        held.body() matches Some(body) ==> keeps_the_statement(held.decision(), body, read, statement),
        forall|parts: &D, body: B| #[trigger] call_ensures(encode, (&held.decision(), parts), Ok(body)) ==>
            keeps_the_statement(held.decision(), body, read, statement),
        forall|digest: Option<[u8; 32]>| #[trigger] call_ensures(state, (&held.decision(),), Ok(digest)) ==>
            digest == statement(held.decision()),
    ensures
        out matches Some((header, body)) ==> (read(body) matches Some(back) && commits(header, statement(back))),
{
    let ghost decision = held.decision();
    let held = match held.materialized(encode) { Ok(held) => held, Err(_) => return None };
    assert(held.decision() == decision);
    let sealed = sealed_header::<T, D, B, E, Idle, State>(held, state);
    proof {
        let ghost sealed_g = sealed;
        if let Some((header, body)) = sealed_g {
            assert(keeps_the_statement(decision, body, read, statement));
            let digest = choose|digest: Option<[u8; 32]>|
                #[trigger] call_ensures(state, (&decision,), Ok(digest)) && commits(header, digest);
            assert(digest == statement(decision));
        }
    }
    sealed
}

/// The header of a record that carries a binding names the commitment to that record's own binding, key and outcome.
fn header_commits_record<B, K, O, Idle, Commit: FnOnce(&B, &K, &O) -> Option<[u8; 32]>>(
    binding: &B, key: &K, outcome: O, commit: Commit,
) -> (header: Option<Commitment<Idle>>)
    requires call_requires(commit, (binding, key, &outcome)),
    ensures header matches Some(header) ==> exists|digest: [u8; 32]|
        #[trigger] call_ensures(commit, (binding, key, &outcome), Some(digest)) && header == Commitment::<Idle>::Decision(digest),
{
    match stated(Some(binding), key, Some(outcome), commit) {
        Ok(Some(digest)) => {
            assert(call_ensures(commit, (binding, key, &outcome), Some(digest)));
            Some(Commitment::Decision(digest))
        }
        _ => None,
    }
}

} // verus!
