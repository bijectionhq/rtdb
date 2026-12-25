//! What the reservation book holds after a record, and what it holds when it is read back from an image.
//!
//! [`fold`] is the one edit of the book, on the writer and on every replaying node. [`reopened`] is the one way back from
//! an image. A book that [`fold`] built reads back as it was, so an image and the log up to its position say the same
//! about every grant (`every_grant_is_read_back`).
//!
//! The maps of the book are behind [`Book`], and no proof reads the bytes of the image: that it lists the maps, each entry
//! once, is the contract of the ordered map and of the codec.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// A live turn's holder, lapse and canonical guard footprint.
/// `Ended` and `Lapsed` events remove the turn from the live register.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub struct LiveReservation<P = [u8; 32], F = Vec<u8>> {
    pub principal: P,
    pub lapse: i64,
    pub footprint: F,
    /// The lease the turn was charged at its grant. An image keeps it with the receipt only.
    pub(crate) lease_micros: Option<u64>,
}

/// A durable grant receipt, with its original charge of one reservation and `lease_micros` of lease time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct ReservationRedemption<P = [u8; 32]> {
    pub sequence: u64,
    pub lapse: i64,
    pub lease_micros: u64,
    /// The principal the grant was issued to; `None` for a receipt that predates the field, which is never replayed.
    pub principal: Option<P>,
}

/// What a record says of one turn.
pub(crate) enum Edit<K, P, F> {
    Reserved { principal: P, lapse: i64, footprint: F },
    Redeemed { conflict: K, principal: P, lapse: i64, footprint: F, lease_micros: u64 },
    /// The turn settled or lapsed.
    Ended,
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(crate) trait Held<K, P, F> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<K, P, F, B> Held<K, P, F> for B {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(crate) trait Placed {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<K> Placed for K {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    pub(crate) trait Held<K, P, F> {
        spec fn turn_at(&self, sequence: u64) -> Option<LiveReservation<P, F>>;
        spec fn receipt_of(&self, conflict: K) -> Option<ReservationRedemption<P>>;
    }

    /// The position a conflict was decided at.
    pub(crate) trait Placed {
        spec fn position(&self) -> u64;
    }

    pub(crate) open spec fn owned<T>(held: Option<&T>) -> Option<T> {
        match held { Some(one) => Some(*one), None => None }
    }

    /// Some receipt of `receipts` has the turn `sequence`.
    pub(crate) open spec fn redeems<K, P>(receipts: spec_fn(K) -> Option<ReservationRedemption<P>>, sequence: u64) -> bool {
        exists|conflict: K| (#[trigger] receipts(conflict)) matches Some(receipt) && receipt.sequence == sequence
    }

    pub(crate) open spec fn receipts_of<K, P, F, B: Held<K, P, F>>(book: B) -> spec_fn(K) -> Option<ReservationRedemption<P>> {
        |conflict: K| book.receipt_of(conflict)
    }

    /// `receipt`, unless its conflict is closed and its turn has ended.
    pub(crate) open spec fn kept<K: Placed, P, F>(
        conflict: K, receipt: Option<ReservationRedemption<P>>, turns: spec_fn(u64) -> Option<LiveReservation<P, F>>, closed: u64,
    ) -> Option<ReservationRedemption<P>> {
        match receipt {
            Some(held) => if conflict.position() >= closed || turns(held.sequence) is Some { receipt } else { None },
            None => None,
        }
    }
}

/// The live turns by sequence and the receipts by conflict.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(crate) trait Book<K: Placed, P, F>: Held<K, P, F> + Sized {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures owned(out) == self.turn_at(sequence)))]
    fn turn(&self, sequence: u64) -> Option<&LiveReservation<P, F>>;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures owned(out) == self.receipt_of(*conflict)))]
    fn receipt(&self, conflict: &K) -> Option<&ReservationRedemption<P>>;

    /// Whether a receipt has the turn `sequence`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == redeems(receipts_of::<K, P, F, Self>(*self), sequence)))]
    fn redeemed(&self, sequence: u64) -> bool;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        ensures
            forall|s: u64| #[trigger] final(self).turn_at(s) == if s == sequence { Some(turn) } else { old(self).turn_at(s) },
            forall|k: K| #[trigger] final(self).receipt_of(k) == old(self).receipt_of(k),
    ))]
    fn hold(&mut self, sequence: u64, turn: LiveReservation<P, F>);

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        ensures
            forall|s: u64| #[trigger] final(self).turn_at(s) == if s == sequence { None } else { old(self).turn_at(s) },
            forall|k: K| #[trigger] final(self).receipt_of(k) == old(self).receipt_of(k),
    ))]
    fn end(&mut self, sequence: u64);

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        ensures
            forall|s: u64| #[trigger] final(self).turn_at(s) == old(self).turn_at(s),
            forall|k: K| #[trigger] final(self).receipt_of(k) == if k == conflict { Some(receipt) } else { old(self).receipt_of(k) },
    ))]
    fn record(&mut self, conflict: K, receipt: ReservationRedemption<P>);

    /// Gives the live turn `sequence`, if there is one, the charge of its grant.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        ensures
            forall|s: u64| #[trigger] final(self).turn_at(s) == match old(self).turn_at(s) {
                Some(turn) => if s == sequence { Some(LiveReservation { lease_micros: Some(lease_micros), ..turn }) } else { Some(turn) },
                None => None,
            },
            forall|k: K| #[trigger] final(self).receipt_of(k) == old(self).receipt_of(k),
    ))]
    fn charge(&mut self, sequence: u64, lease_micros: u64);

    /// Drops every receipt of a conflict below `closed` whose turn is not live.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        ensures
            forall|s: u64| #[trigger] final(self).turn_at(s) == old(self).turn_at(s),
            forall|k: K| #[trigger] final(self).receipt_of(k)
                == kept(k, old(self).receipt_of(k), |s: u64| old(self).turn_at(s), closed),
    ))]
    fn forget(&mut self, closed: u64);
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// The book as the log sees it: its maps, the highest turn a record named, and the highest turn a restore ended.
    #[verifier::reject_recursive_types(K)]
    pub(crate) ghost struct Grants<K, P, F> {
        pub turns: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        pub receipts: spec_fn(K) -> Option<ReservationRedemption<P>>,
        pub through: u64,
        pub fence: Option<u64>,
    }

    pub(crate) open spec fn grants_of<K, P, F, B: Held<K, P, F>>(book: B, through: u64, fence: Option<u64>) -> Grants<K, P, F> {
        Grants { turns: |s: u64| book.turn_at(s), receipts: receipts_of::<K, P, F, B>(book), through, fence }
    }

    pub(crate) open spec fn alike<K, P, F>(a: Grants<K, P, F>, b: Grants<K, P, F>) -> bool {
        &&& forall|s: u64| #[trigger] (a.turns)(s) == (b.turns)(s)
        &&& forall|k: K| #[trigger] (a.receipts)(k) == (b.receipts)(k)
        &&& a.through == b.through
        &&& a.fence == b.fence
    }

    pub(crate) open spec fn fenced(fence: Option<u64>, sequence: u64) -> bool {
        fence matches Some(through) && sequence <= through
    }

    /// The turn as an image writes it: without its charge.
    pub(crate) open spec fn bare<P, F>(turn: LiveReservation<P, F>) -> LiveReservation<P, F> {
        LiveReservation { lease_micros: None, ..turn }
    }

    /// The live turn of a receipt keeps the holder, the lapse and the charge of its grant.
    pub(crate) open spec fn tied<P, F>(turn: LiveReservation<P, F>, receipt: ReservationRedemption<P>) -> bool {
        &&& turn.lapse == receipt.lapse
        &&& receipt.principal == Some(turn.principal)
        &&& turn.lease_micros == Some(receipt.lease_micros)
    }

    /// What every book that [`fold`] built satisfies, and what [`reopened`] asks of an image.
    #[verifier::opaque]
    pub(crate) open spec fn sound<K, P, F>(book: Grants<K, P, F>) -> bool {
        &&& forall|s: u64| (#[trigger] (book.turns)(s)) is Some ==> 0 < s <= book.through && !fenced(book.fence, s)
        &&& forall|k: K| (#[trigger] (book.receipts)(k)) matches Some(receipt)
            ==> 0 < receipt.sequence <= book.through && receipt.lease_micros > 0
        &&& forall|a: K, b: K| a != b && (#[trigger] (book.receipts)(a)) is Some && (#[trigger] (book.receipts)(b)) is Some
            ==> (book.receipts)(a)->Some_0.sequence != (book.receipts)(b)->Some_0.sequence
        &&& forall|k: K| (#[trigger] (book.receipts)(k)) matches Some(receipt)
            ==> ((book.turns)(receipt.sequence) matches Some(turn) ==> tied(turn, receipt))
        &&& forall|s: u64| (#[trigger] (book.turns)(s)) matches Some(turn)
            ==> (turn.lease_micros is Some ==> redeems(book.receipts, s))
    }

    pub(crate) open spec fn higher(a: u64, b: u64) -> u64 { if a >= b { a } else { b } }

    /// The book after a record of the turn `sequence`. Conflicts below `closed` can no longer be redeemed.
    pub(crate) open spec fn folded<K: Placed, P, F>(
        book: Grants<K, P, F>, sequence: u64, edit: Edit<K, P, F>, closed: u64,
    ) -> Grants<K, P, F> {
        let through = higher(book.through, sequence);
        match edit {
            Edit::Reserved { principal, lapse, footprint } => if sequence > book.through {
                let turn = LiveReservation { principal, lapse, footprint, lease_micros: None };
                Grants { turns: |s: u64| if s == sequence { Some(turn) } else { (book.turns)(s) }, through, ..book }
            } else {
                book
            },
            Edit::Redeemed { conflict, principal, lapse, footprint, lease_micros } => if (book.receipts)(conflict) is Some {
                book
            } else {
                let receipt = ReservationRedemption { sequence, lapse, lease_micros, principal: Some(principal) };
                let turn = LiveReservation { principal, lapse, footprint, lease_micros: Some(lease_micros) };
                Grants {
                    turns: |s: u64| if s == sequence && !fenced(book.fence, s) { Some(turn) } else { (book.turns)(s) },
                    receipts: |k: K| if k == conflict { Some(receipt) } else { kept(k, (book.receipts)(k), book.turns, closed) },
                    through,
                    ..book
                }
            },
            Edit::Ended => Grants { turns: |s: u64| if s == sequence { None } else { (book.turns)(s) }, through, ..book },
        }
    }

    pub(crate) open spec fn decides<P, Same: Fn(&P, &P) -> bool>(same: Same) -> bool {
        &&& forall|a: &P, b: &P| #[trigger] same.requires((a, b))
        &&& forall|a: &P, b: &P, out: bool| #[trigger] same.ensures((a, b), out) ==> out == (*a == *b)
    }

    /// `turns` and `receipts` list the maps of `book`, each entry once and each turn without its charge.
    #[verifier::opaque]
    pub(crate) open spec fn lists<K, P, F>(
        turns: Seq<(u64, LiveReservation<P, F>)>, receipts: Seq<(K, ReservationRedemption<P>)>, book: Grants<K, P, F>,
    ) -> bool {
        &&& forall|i: int| 0 <= i < turns.len() ==>
            ((book.turns)((#[trigger] turns[i]).0) matches Some(turn) && turns[i].1 == bare(turn))
        &&& forall|i: int, j: int| 0 <= i < j < turns.len() ==> (#[trigger] turns[i]).0 != (#[trigger] turns[j]).0
        &&& forall|s: u64| (#[trigger] (book.turns)(s)) is Some ==> exists|i: int| 0 <= i < turns.len() && (#[trigger] turns[i]).0 == s
        &&& forall|i: int| 0 <= i < receipts.len() ==> (book.receipts)((#[trigger] receipts[i]).0) == Some(receipts[i].1)
        &&& forall|i: int, j: int| 0 <= i < j < receipts.len() ==> (#[trigger] receipts[i]).0 != (#[trigger] receipts[j]).0
        &&& forall|k: K| (#[trigger] (book.receipts)(k)) is Some
            ==> exists|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).0 == k
    }
}

/// Whether a restore ended the turn `sequence`, whose turns up to `fence` it ended.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == fenced(fence, sequence)))]
pub(crate) fn is_fenced(fence: Option<u64>, sequence: u64) -> bool {
    match fence { Some(through) => sequence <= through, None => false }
}

/// Folds what a record says of the turn `sequence` and answers whether the book takes it. A refusal leaves `book` as it
/// was. `through` is the highest turn a record named and `fence` the highest one a restore ended. A conflict below
/// `closed` is refused before the book is asked, so a grant drops the receipts of those whose turn has ended.
///
/// A `Reserved` of a turn at or below `through` changes nothing: the book holds it already, or it ended. A conflict is
/// redeemed once, and no two conflicts redeem one turn, because an image is read back only under the same two rules.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        decides(same), sound(grants_of::<K, P, F, B>(*old(book), *old(through), fence)),
    ensures
        out ==> sound(grants_of::<K, P, F, B>(*final(book), *final(through), fence))
            && alike(
                grants_of::<K, P, F, B>(*final(book), *final(through), fence),
                folded(grants_of::<K, P, F, B>(*old(book), *old(through), fence), sequence, edit, closed),
            ),
        !out ==> *final(book) == *old(book) && *final(through) == *old(through),
))]
pub(crate) fn fold<K: Placed, P: Copy, F, B: Book<K, P, F>, Same: Fn(&P, &P) -> bool>(
    book: &mut B, through: &mut u64, fence: Option<u64>, closed: u64, sequence: u64, edit: Edit<K, P, F>, same: Same,
) -> bool {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = grants_of::<K, P, F, B>(*book, *through, fence); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { reveal(sound); }
    if sequence == 0 { return false; }
    match edit {
        Edit::Reserved { principal, lapse, footprint } => {
            if sequence <= *through { return true; }
            if is_fenced(fence, sequence) { return false; }
            book.hold(sequence, LiveReservation { principal, lapse, footprint, lease_micros: None });
            *through = sequence;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let after = grants_of::<K, P, F, B>(*book, *through, fence);
                assert forall|s: u64| (#[trigger] (after.turns)(s)) is Some implies 0 < s <= after.through && !fenced(after.fence, s) by {
                    if s != sequence {
                        assert((before.turns)(s) == (after.turns)(s));
                    }
                }
                assert forall|k: K| match #[trigger] (after.receipts)(k) {
                    Some(receipt) => 0 < receipt.sequence <= after.through && receipt.lease_micros > 0
                        && ((after.turns)(receipt.sequence) matches Some(turn) ==> tied(turn, receipt)),
                    None => true,
                } by {
                    if let Some(receipt) = (after.receipts)(k) {
                        assert((before.receipts)(k) == Some(receipt));
                        assert((after.turns)(receipt.sequence) == (before.turns)(receipt.sequence));
                    }
                }
                assert forall|s: u64| (#[trigger] (after.turns)(s)) matches Some(turn)
                    && turn.lease_micros is Some implies redeems(after.receipts, s) by {
                    assert(s != sequence && (after.turns)(s) == (before.turns)(s));
                    same_redeemed(before.receipts, after.receipts, s);
                }
                assert forall|a: K, b: K| a != b && (#[trigger] (after.receipts)(a)) is Some && (#[trigger] (after.receipts)(b)) is Some
                    implies (after.receipts)(a)->Some_0.sequence != (after.receipts)(b)->Some_0.sequence by {
                    assert((before.receipts)(a) == (after.receipts)(a) && (before.receipts)(b) == (after.receipts)(b));
                }
            }
            true
        }
        Edit::Redeemed { conflict, principal, lapse, footprint, lease_micros } => {
            if let Some(granted) = book.receipt(&conflict) {
                return granted.sequence == sequence && granted.lapse == lapse && granted.lease_micros == lease_micros
                    && match &granted.principal { Some(holder) => same(holder, &principal), None => false };
            }
            if lease_micros == 0 || book.turn(sequence).is_some() || book.redeemed(sequence) { return false; }
            book.forget(closed);
            book.record(conflict, ReservationRedemption { sequence, lapse, lease_micros, principal: Some(principal) });
            let ended = is_fenced(fence, sequence);
            if !ended {
                book.hold(sequence, LiveReservation { principal, lapse, footprint, lease_micros: Some(lease_micros) });
            }
            if *through < sequence { *through = sequence; }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let after = grants_of::<K, P, F, B>(*book, *through, fence);
                assert(!redeems(before.receipts, sequence));
                assert forall|s: u64| (#[trigger] (after.turns)(s)) is Some implies 0 < s <= after.through && !fenced(after.fence, s) by {
                    if s != sequence {
                        assert((before.turns)(s) == (after.turns)(s));
                    }
                }
                assert forall|k: K| k != conflict && (#[trigger] (after.receipts)(k)) is Some implies
                    (before.receipts)(k) == (after.receipts)(k) && (after.receipts)(k)->Some_0.sequence != sequence by {
                    assert((after.receipts)(k) == kept(k, (before.receipts)(k), |s: u64| old(book).turn_at(s), closed));
                }
                assert forall|a: K, b: K| a != b && (#[trigger] (after.receipts)(a)) is Some && (#[trigger] (after.receipts)(b)) is Some
                    implies (after.receipts)(a)->Some_0.sequence != (after.receipts)(b)->Some_0.sequence by {
                    if a != conflict && b != conflict {
                        assert((before.receipts)(a) == (after.receipts)(a) && (before.receipts)(b) == (after.receipts)(b));
                    }
                }
                assert forall|k: K| match #[trigger] (after.receipts)(k) {
                    Some(receipt) => 0 < receipt.sequence <= after.through && receipt.lease_micros > 0
                        && ((after.turns)(receipt.sequence) matches Some(turn) ==> tied(turn, receipt)),
                    None => true,
                } by {
                    if k != conflict {
                        if let Some(receipt) = (after.receipts)(k) {
                            assert((before.receipts)(k) == Some(receipt));
                            assert((after.turns)(receipt.sequence) == (before.turns)(receipt.sequence));
                        }
                    }
                }
                assert forall|s: u64| (#[trigger] (after.turns)(s)) matches Some(turn)
                    && turn.lease_micros is Some implies redeems(after.receipts, s) by {
                    if s == sequence {
                        assert((after.receipts)(conflict)->Some_0.sequence == s);
                    } else {
                        assert((after.turns)(s) == (before.turns)(s));
                        let held = choose|k: K| (#[trigger] (before.receipts)(k)) matches Some(receipt) && receipt.sequence == s;
                        assert(held != conflict);
                        assert((after.receipts)(held) == (before.receipts)(held));
                    }
                }
                assert forall|k: K| #[trigger] (after.receipts)(k)
                    == (folded(before, sequence, edit, closed).receipts)(k) by {
                    if k != conflict && (before.receipts)(k) is Some {
                        let s = (before.receipts)(k)->Some_0.sequence;
                        assert((before.turns)(s) == old(book).turn_at(s));
                    }
                }
            }
            true
        }
        Edit::Ended => {
            book.end(sequence);
            if *through < sequence { *through = sequence; }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let after = grants_of::<K, P, F, B>(*book, *through, fence);
                assert forall|s: u64| (#[trigger] (after.turns)(s)) is Some implies 0 < s <= after.through && !fenced(after.fence, s) by {
                    assert((before.turns)(s) == (after.turns)(s));
                }
                assert forall|s: u64| (#[trigger] (after.turns)(s)) matches Some(turn)
                    && turn.lease_micros is Some implies redeems(after.receipts, s) by {
                    assert((after.turns)(s) == (before.turns)(s));
                    same_redeemed(before.receipts, after.receipts, s);
                }
                assert forall|k: K| match #[trigger] (after.receipts)(k) {
                    Some(receipt) => 0 < receipt.sequence <= after.through && receipt.lease_micros > 0
                        && ((after.turns)(receipt.sequence) matches Some(turn) ==> tied(turn, receipt)),
                    None => true,
                } by {
                    if let Some(receipt) = (after.receipts)(k) {
                        assert((before.receipts)(k) == Some(receipt));
                        if receipt.sequence != sequence {
                            assert((after.turns)(receipt.sequence) == (before.turns)(receipt.sequence));
                        }
                    }
                }
                assert forall|a: K, b: K| a != b && (#[trigger] (after.receipts)(a)) is Some && (#[trigger] (after.receipts)(b)) is Some
                    implies (after.receipts)(a)->Some_0.sequence != (after.receipts)(b)->Some_0.sequence by {
                    assert((before.receipts)(a) == (after.receipts)(a) && (before.receipts)(b) == (after.receipts)(b));
                }
            }
            true
        }
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    proof fn same_redeemed<K, P>(
        a: spec_fn(K) -> Option<ReservationRedemption<P>>, b: spec_fn(K) -> Option<ReservationRedemption<P>>, sequence: u64,
    )
        requires forall|k: K| #[trigger] a(k) == b(k),
        ensures redeems(a, sequence) ==> redeems(b, sequence),
    {
        if redeems(a, sequence) {
            let held = choose|k: K| (#[trigger] a(k)) matches Some(receipt) && receipt.sequence == sequence;
            assert(b(held) == a(held));
        }
    }

    /// The turns listed from `from` on are the ones `book` holds, and no other.
    pub(crate) open spec fn holds_from<K, P, F, B: Held<K, P, F>>(
        book: B, turns: Seq<(u64, LiveReservation<P, F>)>, from: int,
    ) -> bool {
        &&& forall|i: int| from <= i < turns.len() ==> book.turn_at((#[trigger] turns[i]).0) == Some(turns[i].1)
        &&& forall|s: u64| (#[trigger] book.turn_at(s)) is Some
            ==> exists|i: int| from <= i < turns.len() && (#[trigger] turns[i]).0 == s
    }

    pub(crate) open spec fn records_from<K, P, F, B: Held<K, P, F>>(
        book: B, receipts: Seq<(K, ReservationRedemption<P>)>, from: int,
    ) -> bool {
        &&& forall|i: int| from <= i < receipts.len() ==> book.receipt_of((#[trigger] receipts[i]).0) == Some(receipts[i].1)
        &&& forall|k: K| (#[trigger] book.receipt_of(k)) is Some
            ==> exists|i: int| from <= i < receipts.len() && (#[trigger] receipts[i]).0 == k
    }

    /// `book` holds the turns of `base`, each with the charge of its receipt among those from `from` on, if it has one.
    pub(crate) open spec fn charged_from<K, P, F, B: Held<K, P, F>>(
        book: B, base: spec_fn(u64) -> Option<LiveReservation<P, F>>, receipts: Seq<(K, ReservationRedemption<P>)>, from: int,
    ) -> bool {
        &&& forall|s: u64| match (#[trigger] book.turn_at(s)) {
            Some(turn) => base(s) matches Some(was) && bare(turn) == was,
            None => base(s) is None,
        }
        &&& forall|i: int| from <= i < receipts.len()
            ==> (book.turn_at((#[trigger] receipts[i]).1.sequence) matches Some(turn) ==> tied(turn, receipts[i].1))
        &&& forall|s: u64| (#[trigger] book.turn_at(s)) matches Some(turn) ==> (turn.lease_micros is Some
            ==> exists|i: int| from <= i < receipts.len() && (#[trigger] receipts[i]).1.sequence == s)
    }

    #[verifier::opaque]
    pub(crate) open spec fn checked_from<K, P>(receipts: Seq<(K, ReservationRedemption<P>)>, from: int, through: u64) -> bool {
        &&& forall|i: int| from <= i < receipts.len()
            ==> 0 < (#[trigger] receipts[i]).1.sequence <= through && receipts[i].1.lease_micros > 0
        &&& forall|i: int, j: int| from <= i < j < receipts.len()
            ==> (#[trigger] receipts[i]).1.sequence != (#[trigger] receipts[j]).1.sequence
    }

    proof fn checked_from_empty<K, P>(receipts: Seq<(K, ReservationRedemption<P>)>, through: u64)
        ensures checked_from(receipts, receipts.len() as int, through),
    {
        reveal(checked_from);
    }

    proof fn checked_from_step<K, P>(receipts: Seq<(K, ReservationRedemption<P>)>, at: int, through: u64)
        requires
            0 <= at < receipts.len(),
            checked_from(receipts, at + 1, through),
            0 < receipts[at].1.sequence <= through && receipts[at].1.lease_micros > 0,
            forall|j: int| at < j < receipts.len() ==> (#[trigger] receipts[j]).1.sequence != receipts[at].1.sequence,
        ensures checked_from(receipts, at, through),
    {
        reveal(checked_from);
    }

    #[verifier::opaque]
    pub(crate) open spec fn base_ok<P, F>(
        base: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        all: Seq<(u64, LiveReservation<P, F>)>,
        through: u64,
        fence: Option<u64>,
    ) -> bool {
        &&& forall|i: int| 0 <= i < all.len() ==> base((#[trigger] all[i]).0) == Some(all[i].1)
        &&& forall|s: u64| (#[trigger] base(s)) is Some ==> 0 < s <= through && !fenced(fence, s)
        &&& forall|s: u64| (#[trigger] base(s)) is Some ==> exists|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0 == s
    }

    /// A book rebuilt from the whole list is sound, and it is the one the list was made from.
    proof fn rebuilt<K, P, F, B: Held<K, P, F>>(
        book: B, turns: Seq<(u64, LiveReservation<P, F>)>, base: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        receipts: Seq<(K, ReservationRedemption<P>)>, through: u64, fence: Option<u64>, saved: Grants<K, P, F>,
    )
        requires
            forall|s: u64| (#[trigger] base(s)) is Some ==> 0 < s <= through && !fenced(fence, s),
            forall|s: u64| (#[trigger] base(s)) is Some ==> exists|i: int| 0 <= i < turns.len() && (#[trigger] turns[i]).0 == s,
            forall|i: int| 0 <= i < turns.len() ==> base((#[trigger] turns[i]).0) == Some(turns[i].1),
            records_from(book, receipts, 0), checked_from(receipts, 0, through), charged_from(book, base, receipts, 0),
        ensures
            sound(grants_of::<K, P, F, B>(book, through, fence)),
            sound(saved) && lists(turns, receipts, saved) && saved.through == through && saved.fence == fence
                ==> alike(grants_of::<K, P, F, B>(book, through, fence), saved),
    {
        reveal(sound);
        reveal(lists);
        reveal(checked_from);
        let made = grants_of::<K, P, F, B>(book, through, fence);
        assert forall|s: u64| (#[trigger] (made.turns)(s)) is Some implies 0 < s <= through && !fenced(fence, s) by {
            assert(book.turn_at(s) is Some && base(s) is Some);
        }
        assert forall|k: K| match #[trigger] (made.receipts)(k) {
            Some(receipt) => 0 < receipt.sequence <= through && receipt.lease_micros > 0
                && ((made.turns)(receipt.sequence) matches Some(turn) ==> tied(turn, receipt)),
            None => true,
        } by {
            if let Some(receipt) = (made.receipts)(k) {
                assert(book.receipt_of(k) is Some);
                let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).0 == k;
                assert(receipts[i].1 == receipt);
                assert((made.turns)(receipts[i].1.sequence) == book.turn_at(receipts[i].1.sequence));
            }
        }
        assert forall|a: K, b: K| a != b && (#[trigger] (made.receipts)(a)) is Some && (#[trigger] (made.receipts)(b)) is Some
            implies (made.receipts)(a)->Some_0.sequence != (made.receipts)(b)->Some_0.sequence by {
            assert(book.receipt_of(a) is Some && book.receipt_of(b) is Some);
            let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).0 == a;
            let j = choose|j: int| 0 <= j < receipts.len() && (#[trigger] receipts[j]).0 == b;
            assert(i != j);
            if i < j { assert(receipts[i].1.sequence != receipts[j].1.sequence); }
            else { assert(receipts[j].1.sequence != receipts[i].1.sequence); }
        }
        assert forall|s: u64| (#[trigger] (made.turns)(s)) matches Some(turn) && turn.lease_micros is Some
            implies redeems(made.receipts, s) by {
            assert(book.turn_at(s) is Some);
            let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).1.sequence == s;
            assert((made.receipts)(receipts[i].0) == Some(receipts[i].1));
        }
        if sound(saved) && lists(turns, receipts, saved) && saved.through == through && saved.fence == fence {
            assert forall|k: K| #[trigger] (made.receipts)(k) == (saved.receipts)(k) by {
                assert((made.receipts)(k) == book.receipt_of(k));
                if book.receipt_of(k) is Some {
                    let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).0 == k;
                    assert(book.receipt_of(receipts[i].0) == Some(receipts[i].1));
                } else if (saved.receipts)(k) is Some {
                    let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).0 == k;
                    assert(book.receipt_of(receipts[i].0) == Some(receipts[i].1));
                }
            }
            assert forall|s: u64| #[trigger] (made.turns)(s) == (saved.turns)(s) by {
                assert((made.turns)(s) == book.turn_at(s));
                saved_turn(book, turns, base, receipts, saved, s);
            }
        }
    }

    proof fn saved_turn<K, P, F, B: Held<K, P, F>>(
        book: B, turns: Seq<(u64, LiveReservation<P, F>)>, base: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        receipts: Seq<(K, ReservationRedemption<P>)>, saved: Grants<K, P, F>, s: u64,
    )
        requires
            forall|i: int| 0 <= i < turns.len() ==> base((#[trigger] turns[i]).0) == Some(turns[i].1),
            forall|t: u64| (#[trigger] base(t)) is Some ==> exists|i: int| 0 <= i < turns.len() && (#[trigger] turns[i]).0 == t,
            charged_from(book, base, receipts, 0), sound(saved), lists(turns, receipts, saved),
        ensures book.turn_at(s) == (saved.turns)(s),
    {
        reveal(sound);
        reveal(lists);
        match (saved.turns)(s) {
            Some(was) => {
                let i = choose|i: int| 0 <= i < turns.len() && (#[trigger] turns[i]).0 == s;
                assert(turns[i].1 == bare(was) && base(s) == Some(bare(was)));
                assert(book.turn_at(s) is Some);
                let turn = book.turn_at(s)->Some_0;
                assert(bare(turn) == bare(was));
                if was.lease_micros is Some {
                    let k = choose|k: K| (#[trigger] (saved.receipts)(k)) matches Some(receipt) && receipt.sequence == s;
                    let j = choose|j: int| 0 <= j < receipts.len() && (#[trigger] receipts[j]).0 == k;
                    assert((saved.receipts)(receipts[j].0) == Some(receipts[j].1));
                    assert(tied(was, receipts[j].1) && tied(turn, receipts[j].1));
                } else if turn.lease_micros is Some {
                    let j = choose|j: int| 0 <= j < receipts.len() && (#[trigger] receipts[j]).1.sequence == s;
                    assert((saved.receipts)(receipts[j].0) == Some(receipts[j].1));
                    assert(tied(was, receipts[j].1));
                }
                assert(turn.lease_micros == was.lease_micros);
                assert(turn == was);
            }
            None => {
                if book.turn_at(s) is Some {
                    assert(base(s) is Some);
                    let i = choose|i: int| 0 <= i < turns.len() && (#[trigger] turns[i]).0 == s;
                    assert((saved.turns)(turns[i].0) is Some);
                }
            }
        }
    }
}

/// The book that an image lists, or `None` where no fold makes such a book. `book` is empty, and `turns` carry no charge:
/// a live turn takes it from its receipt.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    with Ghost(saved): Ghost<Grants<K, P, F>>
    requires
        decides(same),
        forall|s: u64| (#[trigger] book.turn_at(s)) is None,
        forall|k: K| (#[trigger] book.receipt_of(k)) is None,
        forall|i: int| 0 <= i < turns@.len() ==> (#[trigger] turns@[i]).1.lease_micros is None,
    ensures
        out matches Some(made) ==> sound(grants_of::<K, P, F, B>(made, through, fence)),
        sound(saved) && lists(turns@, receipts@, saved) && saved.through == through && saved.fence == fence
            ==> (out matches Some(made) && alike(grants_of::<K, P, F, B>(made, through, fence), saved)),
))]
pub(crate) fn reopened<K: Placed + Copy, P: Copy, F, B: Book<K, P, F>, Same: Fn(&P, &P) -> bool>(
    book: B, through: u64, fence: Option<u64>, turns: Vec<(u64, LiveReservation<P, F>)>,
    receipts: Vec<(K, ReservationRedemption<P>)>, same: Same,
) -> Option<B> {
    let mut book = book;
    let mut cur_turns = turns;
    let mut cur_receipts = receipts;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost all = cur_turns@;
        let ghost given = cur_receipts@;
        let ghost faithful = sound(saved) && lists(all, given, saved) && saved.through == through && saved.fence == fence;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(all.take(all.len() as int) =~= all); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            all == turns@, given == receipts@,
            cur_turns@.len() <= all.len(), cur_turns@ == all.take(cur_turns@.len() as int), given == cur_receipts@,
            faithful == (sound(saved) && lists(all, given, saved) && saved.through == through && saved.fence == fence),
            forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i]).1.lease_micros is None,
            forall|k: K| (#[trigger] book.receipt_of(k)) is None,
            holds_from(book, all, cur_turns@.len() as int),
            forall|i: int| cur_turns@.len() <= i < all.len()
                ==> 0 < (#[trigger] all[i]).0 <= through && !fenced(fence, all[i].0),
        ensures cur_turns@.len() == 0,
        decreases cur_turns@.len(),
    ))]
    loop {
        let Some((sequence, turn)) = cur_turns.pop() else { break };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost at = cur_turns@.len() as int; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(all[at] == (sequence, turn));
            assert(cur_turns@ =~= all.take(at));
            if faithful { reveal(sound); reveal(lists); assert((saved.turns)(all[at].0) is Some); }
        }
        if sequence == 0 || sequence > through || is_fenced(fence, sequence) { return None; }
        if book.turn(sequence).is_some() {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                reveal(lists);
                let j = choose|j: int| at < j < all.len() && (#[trigger] all[j]).0 == sequence;
                assert(all[at].0 == all[j].0);
            }
            return None;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost earlier = book; }
        book.hold(sequence, turn);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int| at <= i < all.len() implies book.turn_at((#[trigger] all[i]).0) == Some(all[i].1) by {
                if i > at {
                    assert(earlier.turn_at(all[i].0) == Some(all[i].1));
                    assert(all[i].0 != sequence);
                }
            }
            assert forall|s: u64| (#[trigger] book.turn_at(s)) is Some
                implies exists|i: int| at <= i < all.len() && (#[trigger] all[i]).0 == s by {
                if s == sequence { assert(all[at].0 == s); } else {
                    assert(earlier.turn_at(s) is Some);
                    let i = choose|i: int| at + 1 <= i < all.len() && (#[trigger] all[i]).0 == s;
                    assert(all[i].0 == s);
                }
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost listed = book;
        let ghost base = |s: u64| listed.turn_at(s);
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(given.take(given.len() as int) =~= given);
        assert forall|s: u64| (#[trigger] base(s)) is Some implies 0 < s <= through && !fenced(fence, s)
            && base(s)->Some_0.lease_micros is None
            && exists|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0 == s by {
            assert(listed.turn_at(s) is Some);
            let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0 == s;
            assert(listed.turn_at(all[i].0) == Some(all[i].1));
        }
        assert forall|s: u64| match (#[trigger] book.turn_at(s)) {
            Some(turn) => base(s) matches Some(was) && bare(turn) == was,
            None => base(s) is None,
        } by {
            if book.turn_at(s) is Some {
                assert(base(s) is Some);
                assert(bare(book.turn_at(s)->Some_0) == book.turn_at(s)->Some_0);
            }
        }
        reveal(base_ok);
        assert(base_ok(base, all, through, fence));
        checked_from_empty(given, through);
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            decides(same),
            all == turns@, given == receipts@,
            cur_receipts@.len() <= given.len(), cur_receipts@ == given.take(cur_receipts@.len() as int),
            faithful == (sound(saved) && lists(all, given, saved) && saved.through == through && saved.fence == fence),
            base_ok(base, all, through, fence),
            records_from(book, given, cur_receipts@.len() as int),
            checked_from(given, cur_receipts@.len() as int, through),
            charged_from(book, base, given, cur_receipts@.len() as int),
        ensures cur_receipts@.len() == 0,
        decreases cur_receipts@.len(),
    ))]
    loop {
        let Some((conflict, receipt)) = cur_receipts.pop() else { break };
        let sequence = receipt.sequence;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost at = cur_receipts@.len() as int;
            let ghost earlier = book;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(given[at] == (conflict, receipt));
            assert(cur_receipts@ =~= given.take(at));
        }
        if sequence == 0 || sequence > through || receipt.lease_micros == 0 {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { if faithful { reveal(sound); reveal(lists); assert((saved.receipts)(given[at].0) == Some(receipt)); } }
            return None;
        }
        if book.receipt(&conflict).is_some() {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                reveal(lists);
                let j = choose|j: int| at < j < given.len() && (#[trigger] given[j]).0 == conflict;
                assert(given[at].0 == given[j].0);
            }
            return None;
        }
        if book.redeemed(sequence) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let held = receipts_of::<K, P, F, B>(book);
                let k = choose|k: K| (#[trigger] held(k)) matches Some(other) && other.sequence == sequence;
                assert(book.receipt_of(k) is Some && k != conflict);
                let j = choose|j: int| at < j < given.len() && (#[trigger] given[j]).0 == k;
                assert(book.receipt_of(given[j].0) == Some(given[j].1));
                if faithful {
                    reveal(sound);
                    reveal(lists);
                    assert((saved.receipts)(given[at].0) == Some(receipt));
                    assert((saved.receipts)(given[j].0) == Some(given[j].1));
                    assert((saved.receipts)(k) is Some && (saved.receipts)(conflict) is Some);
                }
            }
            return None;
        }
        let live = match book.turn(sequence) {
            Some(turn) => {
                let kept = turn.lapse == receipt.lapse && match &receipt.principal {
                    Some(holder) => same(holder, &turn.principal),
                    None => false,
                };
                if !kept {
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof! {
                        if faithful {
                            reveal(sound);
                            reveal(lists);
                            reveal(base_ok);
                            assert((saved.receipts)(given[at].0) == Some(receipt));
                            let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0 == sequence;
                            assert(base(all[i].0) == Some(all[i].1));
                            assert((saved.turns)(all[i].0) is Some);
                            assert(tied((saved.turns)(sequence)->Some_0, receipt));
                            assert(bare(*turn) == bare((saved.turns)(sequence)->Some_0));
                        }
                    }
                    return None;
                }
                true
            }
            None => false,
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|j: int| at < j < given.len() implies (#[trigger] given[j]).1.sequence != sequence by {
                let held = receipts_of::<K, P, F, B>(earlier);
                assert(earlier.receipt_of(given[j].0) == Some(given[j].1));
                assert(held(given[j].0) == Some(given[j].1));
            }
            checked_from_step(given, at, through);
        }
        if live { book.charge(sequence, receipt.lease_micros); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if live {
                assert(book.turn_at(sequence) matches Some(turn) && tied(turn, receipt));
            }
        }
        book.record(conflict, receipt);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int| at <= i < given.len() implies book.receipt_of((#[trigger] given[i]).0) == Some(given[i].1) by {
                if i > at { assert(earlier.receipt_of(given[i].0) == Some(given[i].1)); }
            }
            assert forall|k: K| (#[trigger] book.receipt_of(k)) is Some
                implies exists|i: int| at <= i < given.len() && (#[trigger] given[i]).0 == k by {
                if k == conflict { assert(given[at].0 == k); } else {
                    assert(earlier.receipt_of(k) is Some);
                    let i = choose|i: int| at + 1 <= i < given.len() && (#[trigger] given[i]).0 == k;
                    assert(given[i].0 == k);
                }
            }
            assert forall|s: u64| match (#[trigger] book.turn_at(s)) {
                Some(turn) => base(s) matches Some(was) && bare(turn) == was,
                None => base(s) is None,
            } by {
                assert(earlier.turn_at(s) is Some == book.turn_at(s) is Some);
                if s == sequence && live {
                    assert(bare(book.turn_at(s)->Some_0) == bare(earlier.turn_at(s)->Some_0));
                }
            }
            assert forall|i: int| at <= i < given.len()
                implies (book.turn_at((#[trigger] given[i]).1.sequence) matches Some(turn) ==> tied(turn, given[i].1)) by {
                if i > at {
                    assert(given[i].1.sequence != sequence);
                    assert(book.turn_at(given[i].1.sequence) == earlier.turn_at(given[i].1.sequence));
                }
            }
            assert forall|s: u64| (#[trigger] book.turn_at(s)) matches Some(turn) && turn.lease_micros is Some
                implies exists|i: int| at <= i < given.len() && (#[trigger] given[i]).1.sequence == s by {
                if s == sequence { assert(given[at].1.sequence == s); } else {
                    assert(earlier.turn_at(s) == book.turn_at(s));
                    let i = choose|i: int| at + 1 <= i < given.len() && (#[trigger] given[i]).1.sequence == s;
                    assert(given[i].1.sequence == s);
                }
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { reveal(base_ok); rebuilt(book, all, base, given, through, fence, saved); }
    Some(book)
}
