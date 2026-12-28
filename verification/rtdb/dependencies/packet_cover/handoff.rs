//! Compose the production path selector, Logkeeper traversal and overlap
//! check used by PacketSettlement::follows. Handle identity, verification
//! and the projection of Stand and SegmentRef remain caller obligations.
use crate::{advance::{self, SealStep}, path::{self, VerifiedSeal}};
use crate::append_packet::{VerifiedAppend, VerifiedPacket};
use crate::cover::{self, agrees};
use crate::roll::{self, Model, Opening};
use crate::{BatchSeal, Digest32, SegmentId, selection};
use vstd::prelude::*;

verus! {

type Owns = spec_fn(SegmentId) -> bool;

spec fn projection<T>(model: Model<T>, owns: Owns) -> selection::Link<T> {
    |s: T| {
        let opening = (model.read)(s);
        match opening.predecessor {
            Some(p) if owns(opening.id) => Some((opening.id.0, p.id.0)),
            _ => None,
        }
    }
}

spec fn admitted<T>(
    model: Model<T>, owns: Owns, same_opening: bool, sending: T, tail: Seq<T>,
    first: VerifiedPacket, previous: Seq<BatchSeal>, last: VerifiedPacket, links: Seq<BatchSeal>,
) -> bool {
    if first.segment == (model.read)(sending).id {
        &&& same_opening
        &&& roll::follows(model, last, first, Seq::empty(), sending)
        &&& agrees(previous, last, links)
    } else {
        &&& owns(first.segment)
        &&& exists |i: int|
            #[trigger] selection::path(first.segment.0, sending, tail, projection(model, owns), i)
            && roll::follows(model, last, first, tail.subrange(i, tail.len() as int), sending)
    }
}

fn receive<H, T, L: Fn(&T) -> Option<(u128, u128)>, P: Fn(&T) -> Opening,
    G: Fn(&T) -> SegmentId, C: Fn(SegmentId) -> Digest32>(
    earlier: VerifiedAppend<H>, later: VerifiedAppend<H>,
    same_opening: bool, owned: bool, sending: &T, tail: &[T],
    project: L, read: P, name: G, seed: C,
    model: Ghost<Model<T>>, owns: Ghost<Owns>,
    visited: &mut Ghost<nat>, scanned: &mut Ghost<nat>, compared: &mut Ghost<nat>,
) -> (ok: bool)
    requires
        earlier.valid(), later.valid(),
        owned == (owns@)(earlier.packet_id().segment),
        roll::bound(model@, read, name, seed),
        forall |entry: &T| #[trigger] project.requires((entry,)),
        forall |entry: &T, out: Option<(u128, u128)>|
            #[trigger] project.ensures((entry,), out) ==> out == projection(model@, owns@)(*entry),
    ensures
        ok == admitted(model@, owns@, same_opening, *sending, tail@,
            earlier.packet_id(), earlier.continuation(), later.packet_id(), later.continuation()),
        final(visited)@ <= tail@.len() + 1,
        final(scanned)@ <= tail@.len(),
        final(compared)@ <= earlier.continuation().len(),
        final(compared)@ <= later.continuation().len() + 1,
        ok ==> {
            let first = earlier.packet_id();
            let last = later.packet_id();
            &&& last.segment == (model@.read)(*sending).id
            &&& first.at.0 <= first.last.0 < last.at.0 <= last.last.0
            &&& first.last.0 + 1 == last.at.0
            &&& if first.segment == last.segment {
                &&& same_opening
                &&& final(visited)@ == 0 && final(scanned)@ == 0
                &&& (final(compared)@ == earlier.continuation().len()
                    || final(compared)@ == later.continuation().len() + 1)
            } else {
                &&& owned && (owns@)(last.segment)
                &&& final(compared)@ == 0
                &&& final(visited)@ == final(scanned)@ + 1
                &&& selection::path(first.segment.0, *sending, tail@, projection(model@, owns@),
                    tail@.len() - final(scanned)@)
                &&& forall |j: int| tail@.len() - final(scanned)@ <= j < tail@.len() ==> {
                    let middle = (model@.read)(#[trigger] tail@[j]);
                    &&& (owns@)(middle.id)
                    &&& middle.base.0 == first.last.0 + 1
                }
            }
        },
{
    proof {
        earlier.packet_span();
        later.packet_span();
        *visited = Ghost(0nat);
        *scanned = Ghost(0nat);
        *compared = Ghost(0nat);
    }
    let (first, _, previous) = earlier.into_evidence();
    let (last, _, links) = later.into_evidence();
    let sender = read(sending);
    proof {
        assert(read.ensures((sending,), sender));
        assert(sender == (model@.read)(*sending));
    }
    if first.segment.0 == sender.id.0 {
        if !same_opening { return false; }
        if !last.across(first, &[], sending, read, name, seed, model, scanned) {
            return false;
        }
        let carry = #[verus_spec(with compared)] cover::advance_cover(previous.as_slice(), last, links.as_slice());
        return carry.is_some();
    }
    if !owned { return false; }
    let ghost owner = projection(model@, owns@);
    assert(selection::links(project, owner));
    let path = selection::between(first.segment.0, sending, tail, project, visited);
    let Some(between) = path else { return false; };
    let ok = last.across(first, between, sending, read, name, seed, model, scanned);
    proof {
        let i = choose |i: int| #[trigger] selection::path(first.segment.0, *sending, tail@, owner, i)
            && between@ == tail@.subrange(i, tail@.len() as int);
        if ok {
            assert(admitted(model@, owns@, same_opening, *sending, tail@, first, previous@, last, links@));
            assert((owns@)(sender.id));
            assert forall |j: int| i <= j < tail@.len() implies {
                let middle = (model@.read)(#[trigger] tail@[j]);
                &&& (owns@)(middle.id)
                &&& middle.base.0 == first.last.0 + 1
            } by {
                assert(selection::connected(first.segment.0, *sending, tail@, owner, j));
                assert(roll::certified(model@, first.last, between@, *sending, j - i));
                assert(between@[j - i] == tail@[j]);
            }
        } else {
            assert forall |j: int| #[trigger] selection::path(first.segment.0, *sending, tail@, owner, j) implies
                !roll::follows(model@, last, first, tail@.subrange(j, tail@.len() as int), *sending) by {
                selection::unique(first.segment.0, *sending, tail@, owner, i, j);
            }
        }
    }
    ok
}

/// Replaying both authenticated notifications is a finite decision procedure
/// for equality of all future same-segment classifier replies. Relative to
/// path acceptance the additional observation is exactly the commit point.
fn retry_equivalence(a: &VerifiedSeal, b: &VerifiedSeal) -> (equal: bool)
    requires
        a.tip().segment == b.tip().segment,
        a.value().previous_last.0 < a.value().last.0,
        b.value().previous_last.0 < b.value().last.0,
    ensures
        equal == (path::same_batch(*a, *b) && a.value().commit == b.value().commit),
        equal == (forall|next: VerifiedSeal| next.tip().segment == a.tip().segment ==>
            #[trigger] advance::verdict(*a, next) == advance::verdict(*b, next)),
        equal == ((forall|tail: Seq<VerifiedSeal>, target: path::BatchEnd|
            #[trigger] path::from_held(*a, tail, target) == path::from_held(*b, tail, target))
            && a.value().commit == b.value().commit),
{
    let left = advance::classify(a, b);
    let right = advance::classify(b, a);
    let _ = a.end();
    let _ = b.end();
    proof {
        path::path_residual(*a, *b);
        advance::cursor_residual(*a, *b);
        assert(advance::same_cursor(*a, *b) ==
            (path::same_batch(*a, *b) && a.value().commit == b.value().commit));
        assert(advance::verdict(*a, *a) == Ok(SealStep::Duplicate));
        assert(advance::verdict(*b, *b) == Ok(SealStep::Duplicate));
        if !advance::same_cursor(*a, *b) {
            assert(exists|next: VerifiedSeal| next.tip().segment == a.tip().segment &&
                #[trigger] advance::verdict(*a, next) != advance::verdict(*b, next));
        }
    }
    matches!(left, Ok(SealStep::Duplicate)) && matches!(right, Ok(SealStep::Duplicate))
}
}
