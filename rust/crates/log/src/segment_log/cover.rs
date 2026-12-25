#![allow(unexpected_cfgs)]

use logkeeper_contract::{AppendCommitment, BatchSeal, VerifiedPacket};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which verified reply owns the outstanding path after one more packet.
pub(super) enum Cover<'a> {
    Held(&'a [BatchSeal]),
    Reply(&'a [BatchSeal]),
}

impl<'a> Cover<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self { Self::Held(path) | Self::Reply(path) => path }
    ))]
    pub(super) fn seals(self) -> &'a [BatchSeal] {
        match self { Self::Held(path) | Self::Reply(path) => path }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl<'a> Cover<'a> {
    pub(super) open spec fn path(self) -> Seq<BatchSeal> {
        match self { Self::Held(path) | Self::Reply(path) => path@ }
    }
}

// A re-signature can change the commit and signature. A future seal
// cannot constrain the next send's wall ceiling.
pub(super) open spec fn point(seal: BatchSeal) -> (int, u64, AppendCommitment) {
    (seal.previous_last.0 as int + 1, seal.last.0, AppendCommitment::Sealed {
        plain_root: seal.plain_root, previous: seal.previous, chain: seal.chain,
    })
}

pub(super) open spec fn request(packet: VerifiedPacket) -> (int, u64, AppendCommitment) {
    let claim = packet.request(true);
    (claim.at.0 as int, claim.last.0, claim.commitment)
}

pub(super) open spec fn agrees(old: Seq<BatchSeal>, packet: VerifiedPacket, links: Seq<BatchSeal>) -> bool {
    old.len() == 0 || (point(old[0]) == request(packet)
        && forall |i: int| 0 <= i < links.len() && i + 1 < old.len() ==>
            point(old[i + 1]) == point(#[trigger] links[i]))
}

pub(super) open spec fn matches_at(
    old: Seq<BatchSeal>, packet: VerifiedPacket, links: Seq<BatchSeal>, i: int,
) -> bool {
    point(old[i]) == if i == 0 { request(packet) } else { point(links[i - 1]) }
}
}

/// Both paths have passed Appended::verify under the same opening.
/// Compare all common packets and retain the longer unspent suffix.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    (out is Some) == agrees(outstanding@, packet, links@),
    out matches Some(carry) ==> merged(outstanding@, links@, carry.path()),
    out matches Some(Cover::Held(path)) ==> outstanding@.len() > links@.len() + 1
        && path@ == outstanding@.skip(1),
    out matches Some(Cover::Reply(path)) ==> outstanding@.len() <= links@.len() + 1 && path == links,
))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    (out is Some) == agrees(outstanding@, packet, links@),
    out matches Some(carry) ==> merged(outstanding@, links@, carry.path()),
    out matches Some(carry) ==> final(scanned)@ + carry.path().len() == outstanding@.len() + links@.len(),
    final(scanned)@ <= outstanding@.len() && final(scanned)@ <= links@.len() + 1,
    out is Some ==> (final(scanned)@ == outstanding@.len() || final(scanned)@ == links@.len() + 1),
    out is None ==> final(scanned)@ > 0
        && !matches_at(outstanding@, packet, links@, final(scanned)@ - 1),
    forall |i: int| 0 <= i < final(scanned)@ - 1 ==>
        #[trigger] matches_at(outstanding@, packet, links@, i),
    out matches Some(Cover::Held(path)) ==> outstanding@.len() > links@.len() + 1
        && path@ == outstanding@.skip(1),
    out matches Some(Cover::Reply(path)) ==> outstanding@.len() <= links@.len() + 1 && path == links,
))]
pub(super) fn advance_cover<'a>(
    outstanding: &'a [BatchSeal], packet: VerifiedPacket, links: &'a [BatchSeal],
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))] scanned: &mut Ghost<nat>,
) -> Option<Cover<'a>> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { *scanned = Ghost(0nat); }
    if outstanding.is_empty() { return Some(Cover::Reply(links)); }
    let first = &outstanding[0];
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { *scanned = Ghost(1nat); }
    let claim = packet.expectation();
    let AppendCommitment::Sealed { plain_root, previous, chain } = claim.commitment() else { return None };
    if first.previous_last.0.checked_add(1) != Some(claim.at().0)
        || first.last.0 != claim.last().0
        || first.plain_root != plain_root || first.previous != previous || first.chain != chain
    {
        return None;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(first.plain_root =~= plain_root);
        assert(first.previous =~= previous);
        assert(first.chain =~= chain);
    }
    let rest = outstanding.split_at(1).1;
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(
        invariant
            i <= rest.len(), i <= links.len(),
            outstanding@.len() == rest@.len() + 1,
            rest@ == outstanding@.skip(1),
            point(outstanding@[0]) == request(packet),
            forall |j: int| 0 <= j < i ==> point(outstanding@[j + 1]) == point(#[trigger] links@[j]),
        decreases rest.len() - i,
    ))]
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= rest.len(), i <= links.len(),
            scanned@ == i + 1,
            outstanding@.len() == rest@.len() + 1,
            rest@ == outstanding@.skip(1),
            point(outstanding@[0]) == request(packet),
            forall |j: int| 0 <= j < i ==> point(outstanding@[j + 1]) == point(#[trigger] links@[j]),
        decreases rest.len() - i,
    ))]
    while i < rest.len() && i < links.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { *scanned = Ghost(scanned@ + 1); }
        if !links[i].reseals(&rest[i]) { return None; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { survivor(outstanding@, packet, links@); }
    Some(if rest.len() > links.len() { Cover::Held(rest) } else { Cover::Reply(links) })
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn covers(path: Seq<BatchSeal>, claims: Seq<BatchSeal>) -> bool {
    &&& claims.len() <= path.len()
    &&& forall |i: int| 0 <= i < claims.len() ==> point(path[i]) == point(#[trigger] claims[i])
}

pub(super) open spec fn merged(old: Seq<BatchSeal>, links: Seq<BatchSeal>, path: Seq<BatchSeal>) -> bool {
    &&& covers(path, links)
    &&& old.len() > 0 ==> covers(path, old.skip(1))
    &&& path.len() == links.len() || path.len() + 1 == old.len()
}

pub(super) proof fn survivor(old: Seq<BatchSeal>, packet: VerifiedPacket, links: Seq<BatchSeal>)
    requires agrees(old, packet, links),
    ensures merged(old, links, if old.len() > links.len() + 1 { old.skip(1) } else { links }),
{
    if old.len() > links.len() + 1 {
        assert forall |i: int| 0 <= i < links.len() implies
            point(old.skip(1)[i]) == point(#[trigger] links[i]) by {
            assert(old.skip(1)[i] == old[i + 1]);
        }
    } else if old.len() > 0 {
        assert forall |i: int| 0 <= i < old.skip(1).len() implies
            point(links[i]) == point(#[trigger] old.skip(1)[i]) by {
            assert(old.skip(1)[i] == old[i + 1]);
        }
    }
}
}

/// The last reply's index is the number of earlier replies.
/// On a certified roll, only the new segment contributes.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    (out is Some) == (last < usize::MAX && (!same || (covering <= last
        && last - covering <= source@.len()
        && agrees(source@.skip(last - covering), packet, links@)))),
    out matches Some(index) ==> index <= last + 1 && (index == last + 1 || index == covering),
    out matches Some(index) ==> (!same ==> index == last + 1),
    out matches Some(index) ==> (same ==> {
        let old = source@.skip(last - covering);
        &&& (index == last + 1) == (old.len() <= links@.len() + 1)
        &&& index == covering ==> last + 1 - covering <= source@.len()
        &&& {
            let path = if index == last + 1 { links@ } else { source@.skip(last + 1 - covering) };
            merged(old, links@, path)
        }
    }),
))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    (out is Some) == (last < usize::MAX && (!same || (covering <= last
        && last - covering <= source@.len()
        && agrees(source@.skip(last - covering), packet, links@)))),
    final(scanned)@ <= links@.len() + 1,
    !same ==> final(scanned)@ == 0,
    covering <= last && last - covering <= source@.len()
        ==> final(scanned)@ <= source@.len() - (last - covering),
    out matches Some(index) ==> index <= last + 1 && (index == last + 1 || index == covering),
    out matches Some(index) ==> (!same ==> index == last + 1),
    out matches Some(index) ==> (same ==> {
        let old = source@.skip(last - covering);
        &&& final(scanned)@ <= old.len()
        &&& (final(scanned)@ == old.len() || final(scanned)@ == links@.len() + 1)
        &&& (index == last + 1) == (old.len() <= links@.len() + 1)
        &&& index == covering ==> last + 1 - covering <= source@.len()
        &&& {
            let path = if index == last + 1 { links@ } else { source@.skip(last + 1 - covering) };
            &&& merged(old, links@, path)
            &&& final(scanned)@ + path.len() == old.len() + links@.len()
        }
    }),
))]
pub(super) fn advance_index(
    source: &[BatchSeal], covering: usize, last: usize, same: bool, packet: VerifiedPacket, links: &[BatchSeal],
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))] scanned: &mut Ghost<nat>,
) -> Option<usize> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { *scanned = Ghost(0nat); }
    let next = last.checked_add(1)?;
    if !same { return Some(next); }
    let spent = last.checked_sub(covering)?;
    if spent > source.len() { return None; }
    let old = source.split_at(spent).1;
    let result = advance_cover(old, packet, links, #[cfg(all(verus_keep_ghost, not(feature = "verus")))] scanned)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        if old@.len() > 0 {
            assert(old@.skip(1) =~= source@.skip(last + 1 - covering));
        }
    }
    Some(match result { Cover::Held(_) => covering, Cover::Reply(_) => next })
}

#[cfg(verus_keep_ghost)]
verus! {
#[verifier::reject_recursive_types(T)]
pub(super) ghost struct Stream<T> {
    pub links: spec_fn(T) -> Seq<BatchSeal>,
    pub edge: spec_fn(T, T) -> Option<(bool, VerifiedPacket)>,
}

pub(super) open spec fn bound<'a, T: 'a, L: Fn(&'a T) -> &'a [BatchSeal],
    E: Fn(&T, &T) -> Option<(bool, VerifiedPacket)>>(m: Stream<T>, links: L, edge: E) -> bool {
    &&& forall |p: &'a T| #[trigger] links.requires((p,))
    &&& forall |p: &'a T, path: &'a [BatchSeal]| #[trigger] links.ensures((p,), path)
        ==> path@ == (m.links)(*p)
    &&& forall |p: &T, q: &T| #[trigger] edge.requires((p, q))
    &&& forall |p: &T, q: &T, out: Option<(bool, VerifiedPacket)>| #[trigger] edge.ensures((p, q), out)
        ==> out == (m.edge)(*p, *q)
}

pub(super) open spec fn history<T>(m: Stream<T>, packets: Seq<T>, n: int) -> Option<Seq<BatchSeal>>
    decreases n,
{
    if n <= 0 || n > packets.len() { None }
    else if n == 1 { Some((m.links)(packets[0])) }
    else {
        let earlier = history(m, packets, n - 1);
        let edge = (m.edge)(packets[n - 2], packets[n - 1]);
        let links = (m.links)(packets[n - 1]);
        if earlier is None || edge is None { None }
        else if !edge.unwrap().0 { Some(links) }
        else if !agrees(earlier.unwrap(), edge.unwrap().1, links) { None }
        else if earlier.unwrap().len() > links.len() + 1 { Some(earlier.unwrap().skip(1)) }
        else { Some(links) }
    }
}

pub(super) open spec fn supplied<T>(m: Stream<T>, packets: Seq<T>, n: int) -> nat
    decreases n,
{
    if n <= 0 || n > packets.len() { 0 }
    else { supplied(m, packets, n - 1) + (m.links)(packets[n - 1]).len() }
}

// A single index represents the whole unspent path of a nonempty prefix.
// The path remembers the original signed seals, even when re-signing is allowed.
pub(super) open spec fn represents<T>(m: Stream<T>, packets: Seq<T>, covering: int) -> bool {
    let path = (m.links)(packets[covering]);
    let used = packets.len() - 1 - covering;
    &&& 0 <= covering < packets.len()
    &&& 0 <= used <= path.len()
    &&& history(m, packets, packets.len() as int) == Some(path.skip(used))
}

pub(super) proof fn initial<T>(m: Stream<T>, first: T)
    ensures represents(m, seq![first], 0),
{
    assert((m.links)(first).skip(0) =~= (m.links)(first));
}

proof fn prefix<T>(m: Stream<T>, packets: Seq<T>, incoming: T, n: int)
    requires 0 <= n <= packets.len(),
    ensures history(m, packets.push(incoming), n) == history(m, packets, n),
    decreases n,
{
    if n > 1 {
        prefix(m, packets, incoming, n - 1);
    }
}

proof fn stopped<T>(m: Stream<T>, packets: Seq<T>, n: int)
    requires 0 < n <= packets.len(), history(m, packets, n) is None,
    ensures
        history(m, packets, packets.len() as int) is None,
        supplied(m, packets, n) <= supplied(m, packets, packets.len() as int),
    decreases packets.len() - n,
{
    if n < packets.len() {
        assert(history(m, packets, n + 1) is None);
        assert(supplied(m, packets, n) <= supplied(m, packets, n + 1));
        stopped(m, packets, n + 1);
    }
}
pub(super) open spec fn reads_stream<'a, T: 'a, L: Fn(&'a T) -> &'a [BatchSeal]>(
    read: L, model: Stream<T>,
) -> bool {
    forall |p: &'a T, path: &'a [BatchSeal]| #[trigger] read.ensures((p,), path)
        ==> path@ == (model.links)(*p)
}
}

/// Both deferred and already observed groups can split off the last
/// packet. Borrow the original reply that still covers this position.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    requires
        forall |p: &'a T| #[trigger] read.requires((p,)),
    ensures
        covering > earlier@.len() ==> out is None,
        forall|model: Stream<T>, incoming: T|
            #[trigger] reads_stream(read, model)
            && edge == (model.edge)(*last, incoming)
            && links@ == (model.links)(incoming)
            && covering <= earlier@.len()
            && #[trigger] represents(model, earlier@.push(*last), covering as int) ==> {
            let old = earlier@.push(*last);
            let packets = old.push(incoming);
            let next = history(model, packets, packets.len() as int);
            &&& (out is Some) == (earlier@.len() < usize::MAX && next is Some)
            &&& out matches Some(index) ==> represents(model, packets, index as int)
        },
))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall |p: &'a T| #[trigger] read.requires((p,)),
    ensures
        covering > earlier@.len() ==> out is None && final(scanned)@ == 0,
        forall|model: Stream<T>, incoming: T|
            #[trigger] reads_stream(read, model)
            && edge == #[trigger] (model.edge)(*last, incoming)
            && links@ == (model.links)(incoming)
            && covering <= earlier@.len()
            && #[trigger] represents(model, earlier@.push(*last), covering as int) ==> {
            let old = earlier@.push(*last);
            let packets = old.push(incoming);
            let held = history(model, old, old.len() as int).unwrap();
            let next = history(model, packets, packets.len() as int);
            &&& (out is Some) == (earlier@.len() < usize::MAX && next is Some)
            &&& out matches Some(index) ==> represents(model, packets, index as int)
            &&& final(scanned)@ <= held.len()
            &&& edge is None || !edge.unwrap().0 ==> final(scanned)@ == 0
            &&& out is Some ==> {
                let retired = if edge.unwrap().0 { 0nat } else { held.len() };
                final(scanned)@ + retired + next.unwrap().len() == held.len() + links@.len()
            }
        },
))]
pub(super) fn extend<'a, T: 'a, L: Fn(&'a T) -> &'a [BatchSeal]>(
    earlier: &'a [T], last: &'a T, covering: usize, read: L,
    edge: Option<(bool, VerifiedPacket)>, links: &[BatchSeal],
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))] scanned: &mut Ghost<nat>,
) -> Option<usize> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { *scanned = Ghost(0nat); }
    let (same, packet) = edge?;
    if covering > earlier.len() { return None; }
    let owner = if covering == earlier.len() { last } else { &earlier[covering] };
    let source = read(owner);
    let selected = advance_index(
        source, covering, earlier.len(), same, packet, links, #[cfg(all(verus_keep_ghost, not(feature = "verus")))] scanned,
    );
    #[cfg(all(verus_keep_ghost, feature = "verus"))]
    proof! {
        let held = source@.skip(earlier@.len() - covering);
        if held.len() > 0 {
            assert(held.skip(1) =~= source@.skip(earlier@.len() + 1 - covering));
        }
        assert(links@.skip(0) =~= links@);
        assert forall|model: Stream<T>, incoming: T|
            #[trigger] reads_stream(read, model)
            && edge == (model.edge)(*last, incoming)
            && links@ == (model.links)(incoming)
            && #[trigger] represents(model, earlier@.push(*last), covering as int) implies {
            let old = earlier@.push(*last);
            let packets = old.push(incoming);
            let next = history(model, packets, packets.len() as int);
            &&& (selected is Some) == (earlier@.len() < usize::MAX && next is Some)
            &&& selected matches Some(index) ==> represents(model, packets, index as int)
        } by {
            prefix(model, earlier@.push(*last), incoming, earlier@.len() as int + 1);
            assert(read.ensures((owner,), source));
            assert(*owner == earlier@.push(*last)[covering as int]);
            assert(source@ == (model.links)(*owner));
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        if earlier@.len() - covering < source@.len() {
            let held = source@.skip(earlier@.len() - covering);
            assert(held.skip(1) =~= source@.skip(earlier@.len() + 1 - covering));
        }
        assert(links@.skip(0) =~= links@);
        assert forall|model: Stream<T>, incoming: T|
            #[trigger] reads_stream(read, model)
            && edge == #[trigger] (model.edge)(*last, incoming)
            && links@ == (model.links)(incoming)
            && #[trigger] represents(model, earlier@.push(*last), covering as int) implies {
            let old = earlier@.push(*last);
            let packets = old.push(incoming);
            let h = history(model, old, old.len() as int).unwrap();
            let next = history(model, packets, packets.len() as int);
            &&& (selected is Some) == (earlier@.len() < usize::MAX && next is Some)
            &&& selected matches Some(index) ==> represents(model, packets, index as int)
            &&& scanned@ <= h.len()
            &&& edge is None || !edge.unwrap().0 ==> scanned@ == 0
            &&& selected is Some ==> {
                let retired = if edge.unwrap().0 { 0nat } else { h.len() };
                scanned@ + retired + next.unwrap().len() == h.len() + links@.len()
            }
        } by {
            prefix(model, earlier@.push(*last), incoming, earlier@.len() as int + 1);
            assert(read.ensures((owner,), source));
            assert(*owner == earlier@.push(*last)[covering as int]);
            assert(source@ == (model.links)(*owner));
        }
    }
    selected
}

/// Check the ordered submission once. The caller supplies the path on
/// each verified reply and checks each adjacent edge before its path is used.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    requires
        forall |p: &'a T| #[trigger] links.requires((p,)),
        forall |a: &T, b: &T| #[trigger] edge.requires((a, b)),
    ensures
        forall|model: Stream<T>| #[trigger] bound(model, links, edge) ==> {
            &&& (out is Some) == (history(model, packets@, packets@.len() as int) is Some)
            &&& out matches Some(path) ==> history(model, packets@, packets@.len() as int) == Some(path@)
        },
))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall |p: &'a T| #[trigger] links.requires((p,)),
        forall |a: &T, b: &T| #[trigger] edge.requires((a, b)),
    ensures
        forall|model: Stream<T>| #[trigger] bound(model, links, edge) ==> {
            &&& (out is Some) == (history(model, packets@, packets@.len() as int) is Some)
            &&& out matches Some(path) ==> history(model, packets@, packets@.len() as int) == Some(path@)
            &&& final(scanned)@ + final(retired)@ <= supplied(model, packets@, packets@.len() as int)
            &&& out matches Some(path) ==> final(scanned)@ + final(retired)@ + path@.len()
                == supplied(model, packets@, packets@.len() as int)
        },
))]
pub(super) fn remaining<'a, T: 'a, L: Fn(&'a T) -> &'a [BatchSeal],
    E: Fn(&T, &T) -> Option<(bool, VerifiedPacket)>>(
    packets: &'a [T], links: L, edge: E,
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))] scanned: &mut Ghost<nat>,
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))] retired: &mut Ghost<nat>,
) -> Option<&'a [BatchSeal]> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        *scanned = Ghost(0nat);
        *retired = Ghost(0nat);
    }
    if packets.is_empty() { return None; }
    let first = &packets[0];
    let mut path = links(first);
    #[cfg(all(verus_keep_ghost, feature = "verus"))]
    proof! {
        assert(links.ensures((first,), path));
        assert forall|model: Stream<T>| #[trigger] bound(model, links, edge) implies
            history(model, packets@, 1) == Some(path@) by {
            assert(path@ == (model.links)(*first));
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(links.ensures((first,), path));
        assert forall|model: Stream<T>| #[trigger] bound(model, links, edge) implies {
            &&& history(model, packets@, 1) == Some(path@)
            &&& scanned@ + retired@ + path@.len() == supplied(model, packets@, 1)
        } by {
            assert(path@ == (model.links)(*first));
            assert(supplied(model, packets@, 0) == 0);
        }
    }
    let mut i = 1;
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(
        invariant
            1 <= i <= packets.len(),
            forall |p: &'a T| #[trigger] links.requires((p,)),
            forall |a: &T, b: &T| #[trigger] edge.requires((a, b)),
            forall|model: Stream<T>| #[trigger] bound(model, links, edge) ==>
                history(model, packets@, i as int) == Some(path@),
        decreases packets.len() - i,
    ))]
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            1 <= i <= packets.len(),
            forall |p: &'a T| #[trigger] links.requires((p,)),
            forall |a: &T, b: &T| #[trigger] edge.requires((a, b)),
            forall|model: Stream<T>| #[trigger] bound(model, links, edge) ==> {
                &&& history(model, packets@, i as int) == Some(path@)
                &&& scanned@ + retired@ + path@.len() == supplied(model, packets@, i as int)
            },
        decreases packets.len() - i,
    ))]
    while i < packets.len() {
        let before = &packets[i - 1];
        let next = &packets[i];
        let adjacent = edge(before, next);
        let Some((same, receipt)) = adjacent else {
            #[cfg(all(verus_keep_ghost, feature = "verus"))]
            proof! {
                assert forall|model: Stream<T>| #[trigger] bound(model, links, edge) implies
                    history(model, packets@, packets@.len() as int) is None by {
                    assert(edge.ensures((before, next), adjacent));
                    assert(adjacent == (model.edge)(*before, *next));
                    stopped(model, packets@, i + 1);
                }
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|model: Stream<T>| #[trigger] bound(model, links, edge) implies {
                    &&& history(model, packets@, packets@.len() as int) is None
                    &&& scanned@ + retired@ <= supplied(model, packets@, packets@.len() as int)
                } by {
                    assert(edge.ensures((before, next), adjacent));
                    assert(adjacent == (model.edge)(*before, *next));
                    assert(supplied(model, packets@, i + 1)
                        == supplied(model, packets@, i as int) + (model.links)(*next).len());
                    stopped(model, packets@, i + 1);
                }
            }
            return None;
        };
        let incoming = links(next);
        if same {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            let mut cost = *scanned;
            let winner = advance_cover(path, receipt, incoming, #[cfg(all(verus_keep_ghost, not(feature = "verus")))] &mut cost);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { *scanned = Ghost(scanned@ + cost@); }
            let Some(winner) = winner else {
                #[cfg(all(verus_keep_ghost, feature = "verus"))]
                proof! {
                    assert forall|model: Stream<T>| #[trigger] bound(model, links, edge) implies
                        history(model, packets@, packets@.len() as int) is None by {
                        assert(edge.ensures((before, next), adjacent));
                        assert(links.ensures((next,), incoming));
                        stopped(model, packets@, i + 1);
                    }
                }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|model: Stream<T>| #[trigger] bound(model, links, edge) implies {
                        &&& history(model, packets@, packets@.len() as int) is None
                        &&& scanned@ + retired@ <= supplied(model, packets@, packets@.len() as int)
                    } by {
                        assert(edge.ensures((before, next), adjacent));
                        assert(links.ensures((next,), incoming));
                        assert(supplied(model, packets@, i + 1)
                            == supplied(model, packets@, i as int) + (model.links)(*next).len());
                        stopped(model, packets@, i + 1);
                    }
                }
                return None;
            };
            path = winner.seals();
        } else {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { *retired = Ghost(retired@ + path@.len()); }
            path = incoming;
        }
        #[cfg(all(verus_keep_ghost, feature = "verus"))]
        proof! {
            assert forall|model: Stream<T>| #[trigger] bound(model, links, edge) implies
                history(model, packets@, i + 1) == Some(path@) by {
                assert(edge.ensures((before, next), adjacent));
                assert(links.ensures((next,), incoming));
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|model: Stream<T>| #[trigger] bound(model, links, edge) implies {
                &&& history(model, packets@, i + 1) == Some(path@)
                &&& scanned@ + retired@ + path@.len() == supplied(model, packets@, i + 1)
            } by {
                assert(edge.ensures((before, next), adjacent));
                assert(links.ensures((next,), incoming));
                assert(supplied(model, packets@, i + 1)
                    == supplied(model, packets@, i as int) + (model.links)(*next).len());
            }
        }
        i += 1;
    }
    Some(path)
}
