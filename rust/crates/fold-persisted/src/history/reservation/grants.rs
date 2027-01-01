//! What the reservation book holds after a record, and what it holds when it is read back from an image.
//!
//! [`fold`] is the one edit of the book, on the writer and on every replaying node. [`reopened`] is the one way back from
//! an image. A book that [`fold`] built reads back as it was, so an image and the log up to its position say the same
//! about every grant (`every_grant_is_read_back`).
//!
//! The maps of the book are behind [`BookOps`], and no proof reads the bytes of the image: that it lists the maps, each entry
//! once, is the contract of the ordered map and of the codec.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, fold_area))]
use vstd::prelude::*;

/// A live turn's holder, lapse and canonical guard footprint.
/// `Ended` and `Lapsed` events remove the turn from the live register.
#[cfg_attr(all(verus_keep_ghost, fold_area), verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveReservation<P = [u8; 32], F = Vec<u8>> {
    pub principal: P,
    pub lapse: i64,
    pub footprint: F,
    /// The lease the turn was charged at its grant. An image keeps it with the receipt only.
    pub(crate) lease_micros: Option<u64>,
}

/// A durable grant receipt, with its original charge of one reservation and `lease_micros` of lease time.
#[cfg_attr(all(verus_keep_ghost, fold_area), verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg(not(all(verus_keep_ghost, fold_area)))]
pub(crate) trait Placed {}

/// How [`fold`] and [`reopened`] read and edit the book's maps.
#[derive(Clone, Copy)]
pub(crate) struct BookOps<Turn, Receipt, Redeemed, Hold, End, Record, Charge, Forget> {
    pub(crate) turn: Turn,
    pub(crate) receipt: Receipt,
    pub(crate) redeemed: Redeemed,
    pub(crate) hold: Hold,
    pub(crate) end: End,
    pub(crate) record: Record,
    pub(crate) charge: Charge,
    pub(crate) forget: Forget,
}

#[cfg(all(verus_keep_ghost, fold_area))]
verus! {
    /// The position a conflict was decided at.
    pub(crate) trait Placed {
        spec fn position(&self) -> u64;
    }

    pub(crate) type TurnsMap<B, P, F> = spec_fn(B) -> spec_fn(u64) -> Option<LiveReservation<P, F>>;
    pub(crate) type ReceiptsMap<B, K, P> = spec_fn(B) -> spec_fn(K) -> Option<ReservationRedemption<P>>;

    /// Some receipt of `receipts` has the turn `sequence`.
    pub(crate) open spec fn redeems<K, P>(receipts: spec_fn(K) -> Option<ReservationRedemption<P>>, sequence: u64) -> bool {
        exists|conflict: K| (#[trigger] receipts(conflict)) matches Some(receipt) && receipt.sequence == sequence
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

    pub(crate) closed spec fn ops_callable<
        K: Placed, P, F, B,
        Turn: Fn(&B, u64) -> Option<(P, i64)>,
        Receipt: Fn(&B, &K) -> Option<ReservationRedemption<P>>,
        Redeemed: Fn(&B, u64) -> bool,
        Hold: Fn(B, u64, LiveReservation<P, F>) -> B,
        End: Fn(B, u64) -> B,
        Record: Fn(B, K, ReservationRedemption<P>) -> B,
        Charge: Fn(B, u64, u64) -> B,
        Forget: Fn(B, u64) -> B,
    >(ops: BookOps<Turn, Receipt, Redeemed, Hold, End, Record, Charge, Forget>) -> bool {
        &&& forall|b: &B, s: u64| #[trigger] ops.turn.requires((b, s))
        &&& forall|b: &B, k: &K| #[trigger] ops.receipt.requires((b, k))
        &&& forall|b: &B, s: u64| #[trigger] ops.redeemed.requires((b, s))
        &&& forall|b: B, s: u64, turn: LiveReservation<P, F>| #[trigger] ops.hold.requires((b, s, turn))
        &&& forall|b: B, s: u64| #[trigger] ops.end.requires((b, s))
        &&& forall|b: B, k: K, r: ReservationRedemption<P>| #[trigger] ops.record.requires((b, k, r))
        &&& forall|b: B, s: u64, lease: u64| #[trigger] ops.charge.requires((b, s, lease))
        &&& forall|b: B, closed: u64| #[trigger] ops.forget.requires((b, closed))
    }

    pub(crate) open spec fn empty_book<K, P, F, B>(
        book: B, turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>,
    ) -> bool {
        &&& forall|s: u64| (#[trigger] turns_of(book)(s)) is None
        &&& forall|k: K| (#[trigger] receipts_of(book)(k)) is None
    }

    pub(crate) closed spec fn ops_ready<
        K: Placed, P, F, B,
        Turn: Fn(&B, u64) -> Option<(P, i64)>,
        Receipt: Fn(&B, &K) -> Option<ReservationRedemption<P>>,
        Redeemed: Fn(&B, u64) -> bool,
        Hold: Fn(B, u64, LiveReservation<P, F>) -> B,
        End: Fn(B, u64) -> B,
        Record: Fn(B, K, ReservationRedemption<P>) -> B,
        Charge: Fn(B, u64, u64) -> B,
        Forget: Fn(B, u64) -> B,
    >(
        ops: BookOps<Turn, Receipt, Redeemed, Hold, End, Record, Charge, Forget>,
        turns_of: TurnsMap<B, P, F>,
        receipts_of: ReceiptsMap<B, K, P>,
    ) -> bool {
        &&& forall|b: &B, s: u64| #[trigger] ops.turn.requires((b, s))
        &&& forall|b: &B, s: u64, out: Option<(P, i64)>| #[trigger] ops.turn.ensures((b, s), out) ==>
            out == match turns_of(*b)(s) { Some(t) => Some((t.principal, t.lapse)), None => None }
        &&& forall|b: &B, k: &K| #[trigger] ops.receipt.requires((b, k))
        &&& forall|b: &B, k: &K, out: Option<ReservationRedemption<P>>| #[trigger] ops.receipt.ensures((b, k), out) ==>
            out == receipts_of(*b)(*k)
        &&& forall|b: &B, s: u64| #[trigger] ops.redeemed.requires((b, s))
        &&& forall|b: &B, s: u64, out: bool| #[trigger] ops.redeemed.ensures((b, s), out) ==>
            out == redeems(receipts_of(*b), s)
        &&& forall|b: B, s: u64, turn: LiveReservation<P, F>| #[trigger] ops.hold.requires((b, s, turn))
        &&& forall|b: B, s: u64, turn: LiveReservation<P, F>, out: B| #[trigger] ops.hold.ensures((b, s, turn), out) ==> {
            &&& forall|q: u64| #[trigger] turns_of(out)(q) == if q == s { Some(turn) } else { turns_of(b)(q) }
            &&& forall|k: K| #[trigger] receipts_of(out)(k) == receipts_of(b)(k)
        }
        &&& forall|b: B, s: u64| #[trigger] ops.end.requires((b, s))
        &&& forall|b: B, s: u64, out: B| #[trigger] ops.end.ensures((b, s), out) ==> {
            &&& forall|q: u64| #[trigger] turns_of(out)(q) == if q == s { None } else { turns_of(b)(q) }
            &&& forall|k: K| #[trigger] receipts_of(out)(k) == receipts_of(b)(k)
        }
        &&& forall|b: B, k: K, r: ReservationRedemption<P>| #[trigger] ops.record.requires((b, k, r))
        &&& forall|b: B, k: K, r: ReservationRedemption<P>, out: B| #[trigger] ops.record.ensures((b, k, r), out) ==> {
            &&& forall|q: u64| #[trigger] turns_of(out)(q) == turns_of(b)(q)
            &&& forall|c: K| #[trigger] receipts_of(out)(c) == if c == k { Some(r) } else { receipts_of(b)(c) }
        }
        &&& forall|b: B, s: u64, lease: u64| #[trigger] ops.charge.requires((b, s, lease))
        &&& forall|b: B, s: u64, lease: u64, out: B| #[trigger] ops.charge.ensures((b, s, lease), out) ==> {
            &&& forall|q: u64| #[trigger] turns_of(out)(q) == match turns_of(b)(q) {
                Some(t) => if q == s { Some(LiveReservation { lease_micros: Some(lease), ..t }) } else { Some(t) },
                None => None,
            }
            &&& forall|c: K| #[trigger] receipts_of(out)(c) == receipts_of(b)(c)
        }
        &&& forall|b: B, closed: u64| #[trigger] ops.forget.requires((b, closed))
        &&& forall|b: B, closed: u64, out: B| #[trigger] ops.forget.ensures((b, closed), out) ==> {
            &&& forall|q: u64| #[trigger] turns_of(out)(q) == turns_of(b)(q)
            &&& forall|c: K| #[trigger] receipts_of(out)(c) == kept(c, receipts_of(b)(c), turns_of(b), closed)
        }
    }
}

#[cfg(all(verus_keep_ghost, fold_area))]
verus! {
    /// The book as the log sees it: its maps, the highest turn a record named, and the highest turn a restore ended.
    #[verifier::reject_recursive_types(K)]
    pub(crate) ghost struct Grants<K, P, F> {
        pub turns: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        pub receipts: spec_fn(K) -> Option<ReservationRedemption<P>>,
        pub through: u64,
        pub fence: Option<u64>,
    }

    pub(crate) closed spec fn grants_of<K, P, F>(
        turns: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        receipts: spec_fn(K) -> Option<ReservationRedemption<P>>,
        through: u64,
        fence: Option<u64>,
    ) -> Grants<K, P, F> {
        Grants { turns, receipts, through, fence }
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
#[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out => ensures out == fenced(fence, sequence)))]
pub(crate) fn is_fenced(fence: Option<u64>, sequence: u64) -> bool {
    match fence { Some(through) => sequence <= through, None => false }
}

/// Folds what a record says of the turn `sequence` and answers whether the book takes it. A refusal leaves `book` as it
/// was. `through` is the highest turn a record named and `fence` the highest one a restore ended. A conflict below
/// `closed` is refused before the book is asked, so a grant drops the receipts of those whose turn has ended.
///
/// A `Reserved` of a turn at or below `through` changes nothing: the book holds it already, or it ended. A conflict is
/// redeemed once, and no two conflicts redeem one turn, because an image is read back only under the same two rules.
#[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out =>
    requires
        decides(same),
        ops_callable(ops),
    ensures
        !out.1 ==> out.0 == book && *final(through) == *old(through),
        forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
            #[trigger] ops_ready(ops, turns_of, receipts_of)
            && sound(grants_of(turns_of(book), receipts_of(book), *old(through), fence)) ==> {
            out.1 ==> sound(grants_of(turns_of(out.0), receipts_of(out.0), *final(through), fence))
                && alike(
                    grants_of(turns_of(out.0), receipts_of(out.0), *final(through), fence),
                    folded(grants_of(turns_of(book), receipts_of(book), *old(through), fence), sequence, edit, closed),
                )
        },
))]
pub(crate) fn fold<
    K: Placed, P: Copy, F, B, Same: Fn(&P, &P) -> bool,
    Turn: Fn(&B, u64) -> Option<(P, i64)>,
    Receipt: Fn(&B, &K) -> Option<ReservationRedemption<P>>,
    Redeemed: Fn(&B, u64) -> bool,
    Hold: Fn(B, u64, LiveReservation<P, F>) -> B,
    End: Fn(B, u64) -> B,
    Record: Fn(B, K, ReservationRedemption<P>) -> B,
    Charge: Fn(B, u64, u64) -> B,
    Forget: Fn(B, u64) -> B,
>(
    mut book: B, through: &mut u64, fence: Option<u64>, closed: u64, sequence: u64, edit: Edit<K, P, F>, same: Same,
    ops: BookOps<Turn, Receipt, Redeemed, Hold, End, Record, Charge, Forget>,
) -> (B, bool) {
    #[cfg(all(verus_keep_ghost, fold_area))]
    proof_decl! {
        let ghost init_book = book;
        let ghost init_through = *through;
    }
    #[cfg(all(verus_keep_ghost, fold_area))]
    proof! { reveal(sound); }
    if sequence == 0 { return (book, false); }
    match edit {
        Edit::Reserved { principal, lapse, footprint } => {
            if sequence <= *through { return (book, true); }
            if is_fenced(fence, sequence) { return (book, false); }
            book = (ops.hold)(book, sequence, LiveReservation { principal, lapse, footprint, lease_micros: None });
            *through = sequence;
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! {
                assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                    #[trigger] ops_ready(ops, turns_of, receipts_of)
                    && sound(grants_of(turns_of(init_book), receipts_of(init_book), init_through, fence)) implies
                    sound(grants_of(turns_of(book), receipts_of(book), *through, fence))
                    && alike(
                        grants_of(turns_of(book), receipts_of(book), *through, fence),
                        folded(grants_of(turns_of(init_book), receipts_of(init_book), init_through, fence), sequence, edit, closed),
                    ) by {
                    let before = grants_of(turns_of(init_book), receipts_of(init_book), init_through, fence);
                    let after = grants_of(turns_of(book), receipts_of(book), *through, fence);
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
            }
            (book, true)
        }
        Edit::Redeemed { conflict, principal, lapse, footprint, lease_micros } => {
            if let Some(granted) = (ops.receipt)(&book, &conflict) {
                let matches = granted.sequence == sequence && granted.lapse == lapse && granted.lease_micros == lease_micros
                    && match &granted.principal { Some(holder) => same(holder, &principal), None => false };
                return (book, matches);
            }
            if lease_micros == 0 || (ops.turn)(&book, sequence).is_some() || (ops.redeemed)(&book, sequence) { return (book, false); }
            book = (ops.forget)(book, closed);
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof_decl! { let ghost after_forget = book; }
            book = (ops.record)(book, conflict, ReservationRedemption { sequence, lapse, lease_micros, principal: Some(principal) });
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof_decl! { let ghost after_record = book; }
            let ended = is_fenced(fence, sequence);
            if !ended {
                book = (ops.hold)(book, sequence, LiveReservation { principal, lapse, footprint, lease_micros: Some(lease_micros) });
            }
            if *through < sequence { *through = sequence; }
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! {
                assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                    #[trigger] ops_ready(ops, turns_of, receipts_of)
                    && sound(grants_of(turns_of(init_book), receipts_of(init_book), init_through, fence)) implies
                    sound(grants_of(turns_of(book), receipts_of(book), *through, fence))
                    && alike(
                        grants_of(turns_of(book), receipts_of(book), *through, fence),
                        folded(grants_of(turns_of(init_book), receipts_of(init_book), init_through, fence), sequence, edit, closed),
                    ) by {
                    let before = grants_of(turns_of(init_book), receipts_of(init_book), init_through, fence);
                    let after = grants_of(turns_of(book), receipts_of(book), *through, fence);
                    assert(!redeems(before.receipts, sequence));
                    assert(forall|s: u64| #[trigger] turns_of(after_forget)(s) == (before.turns)(s));
                    assert(forall|s: u64| #[trigger] turns_of(after_record)(s) == (before.turns)(s));
                    assert(forall|k: K| #[trigger] receipts_of(after_record)(k) == (after.receipts)(k));
                    assert forall|s: u64| (#[trigger] (after.turns)(s)) is Some implies 0 < s <= after.through && !fenced(after.fence, s) by {
                        if s != sequence {
                            assert((before.turns)(s) == (after.turns)(s));
                        }
                    }
                    assert forall|k: K| k != conflict && (#[trigger] (after.receipts)(k)) is Some implies
                        (before.receipts)(k) == (after.receipts)(k) && (after.receipts)(k)->Some_0.sequence != sequence by {
                        assert((after.receipts)(k) == kept(k, (before.receipts)(k), before.turns, closed));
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
                            assert((before.turns)(s) == turns_of(book)(s) || s == sequence);
                        }
                    }
                }
            }
            (book, true)
        }
        Edit::Ended => {
            book = (ops.end)(book, sequence);
            if *through < sequence { *through = sequence; }
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! {
                assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                    #[trigger] ops_ready(ops, turns_of, receipts_of)
                    && sound(grants_of(turns_of(init_book), receipts_of(init_book), init_through, fence)) implies
                    sound(grants_of(turns_of(book), receipts_of(book), *through, fence))
                    && alike(
                        grants_of(turns_of(book), receipts_of(book), *through, fence),
                        folded(grants_of(turns_of(init_book), receipts_of(init_book), init_through, fence), sequence, edit, closed),
                    ) by {
                    let before = grants_of(turns_of(init_book), receipts_of(init_book), init_through, fence);
                    let after = grants_of(turns_of(book), receipts_of(book), *through, fence);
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
            }
            (book, true)
        }
    }
}

#[cfg(all(verus_keep_ghost, fold_area))]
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

    /// The turns listed from `from` on are the ones `book_turns` holds, and no other.
    pub(crate) open spec fn holds_from<P, F>(
        book_turns: spec_fn(u64) -> Option<LiveReservation<P, F>>, turns: Seq<(u64, LiveReservation<P, F>)>, from: int,
    ) -> bool {
        &&& forall|i: int| from <= i < turns.len() ==> book_turns((#[trigger] turns[i]).0) == Some(turns[i].1)
        &&& forall|s: u64| (#[trigger] book_turns(s)) is Some
            ==> exists|i: int| from <= i < turns.len() && (#[trigger] turns[i]).0 == s
    }

    pub(crate) closed spec fn records_from<K, P>(
        book_receipts: spec_fn(K) -> Option<ReservationRedemption<P>>, receipts: Seq<(K, ReservationRedemption<P>)>, from: int,
    ) -> bool {
        &&& forall|i: int| from <= i < receipts.len() ==> book_receipts((#[trigger] receipts[i]).0) == Some(receipts[i].1)
        &&& forall|k: K| (#[trigger] book_receipts(k)) is Some
            ==> exists|i: int| from <= i < receipts.len() && (#[trigger] receipts[i]).0 == k
    }

    /// `book_turns` holds the turns of `base`, each with the charge of its receipt among those from `from` on, if it has one.
    pub(crate) closed spec fn charged_from<K, P, F>(
        book_turns: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        base: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        receipts: Seq<(K, ReservationRedemption<P>)>,
        from: int,
    ) -> bool {
        &&& forall|s: u64| match (#[trigger] book_turns(s)) {
            Some(turn) => base(s) matches Some(was) && bare(turn) == was,
            None => base(s) is None,
        }
        &&& forall|i: int| from <= i < receipts.len()
            ==> (book_turns((#[trigger] receipts[i]).1.sequence) matches Some(turn) ==> tied(turn, receipts[i].1))
        &&& forall|s: u64| (#[trigger] book_turns(s)) matches Some(turn) ==> (turn.lease_micros is Some
            ==> exists|i: int| from <= i < receipts.len() && (#[trigger] receipts[i]).1.sequence == s)
    }

    #[verifier::opaque]
    pub(crate) closed spec fn checked_from<K, P>(receipts: Seq<(K, ReservationRedemption<P>)>, from: int, through: u64) -> bool {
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
    pub(crate) closed spec fn base_ok<P, F>(
        base: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        all: Seq<(u64, LiveReservation<P, F>)>,
        through: u64,
        fence: Option<u64>,
    ) -> bool {
        &&& forall|i: int| 0 <= i < all.len() ==> base((#[trigger] all[i]).0) == Some(all[i].1)
        &&& forall|s: u64| (#[trigger] base(s)) is Some ==> 0 < s <= through && !fenced(fence, s)
        &&& forall|s: u64| (#[trigger] base(s)) is Some ==> exists|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0 == s
    }

    #[verifier::spinoff_prover]
    proof fn rebuilt_sound<K, P, F>(
        book_turns: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        book_receipts: spec_fn(K) -> Option<ReservationRedemption<P>>,
        turns: Seq<(u64, LiveReservation<P, F>)>,
        base: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        receipts: Seq<(K, ReservationRedemption<P>)>,
        through: u64,
        fence: Option<u64>,
    )
        requires
            forall|s: u64| (#[trigger] base(s)) is Some ==> 0 < s <= through && !fenced(fence, s),
            forall|s: u64| (#[trigger] base(s)) is Some ==> exists|i: int| 0 <= i < turns.len() && (#[trigger] turns[i]).0 == s,
            forall|i: int| 0 <= i < turns.len() ==> base((#[trigger] turns[i]).0) == Some(turns[i].1),
            records_from(book_receipts, receipts, 0), checked_from(receipts, 0, through), charged_from(book_turns, base, receipts, 0),
        ensures
            sound(grants_of(book_turns, book_receipts, through, fence))
    {
        reveal(sound);
        reveal(checked_from);
        let made = grants_of(book_turns, book_receipts, through, fence);
        assert forall|s: u64| (#[trigger] (made.turns)(s)) is Some implies 0 < s <= through && !fenced(fence, s) by {
            assert(book_turns(s) is Some && base(s) is Some);
        }
        assert forall|k: K| match #[trigger] (made.receipts)(k) {
            Some(receipt) => 0 < receipt.sequence <= through && receipt.lease_micros > 0
                && ((made.turns)(receipt.sequence) matches Some(turn) ==> tied(turn, receipt)),
            None => true,
        } by {
            if let Some(receipt) = (made.receipts)(k) {
                assert(book_receipts(k) is Some);
                let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).0 == k;
                assert(receipts[i].1 == receipt);
                assert((made.turns)(receipts[i].1.sequence) == book_turns(receipts[i].1.sequence));
            }
        }
        assert forall|a: K, b: K| a != b && (#[trigger] (made.receipts)(a)) is Some && (#[trigger] (made.receipts)(b)) is Some
            implies (made.receipts)(a)->Some_0.sequence != (made.receipts)(b)->Some_0.sequence by {
            assert(book_receipts(a) is Some && book_receipts(b) is Some);
            let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).0 == a;
            let j = choose|j: int| 0 <= j < receipts.len() && (#[trigger] receipts[j]).0 == b;
            assert(i != j);
            if i < j { assert(receipts[i].1.sequence != receipts[j].1.sequence); }
            else { assert(receipts[j].1.sequence != receipts[i].1.sequence); }
        }
        assert forall|s: u64| (#[trigger] (made.turns)(s)) matches Some(turn) && turn.lease_micros is Some
            implies redeems(made.receipts, s) by {
            assert(book_turns(s) is Some);
            let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).1.sequence == s;
            assert((made.receipts)(receipts[i].0) == Some(receipts[i].1));
        }
    }

    /// A book rebuilt from the whole list is sound, and it is the one the list was made from.
    #[verifier::spinoff_prover]
    proof fn rebuilt<K, P, F>(
        book_turns: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        book_receipts: spec_fn(K) -> Option<ReservationRedemption<P>>,
        turns: Seq<(u64, LiveReservation<P, F>)>,
        base: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        receipts: Seq<(K, ReservationRedemption<P>)>,
        through: u64,
        fence: Option<u64>,
        saved: Grants<K, P, F>,
    )
        requires
            forall|s: u64| (#[trigger] base(s)) is Some ==> 0 < s <= through && !fenced(fence, s),
            forall|s: u64| (#[trigger] base(s)) is Some ==> exists|i: int| 0 <= i < turns.len() && (#[trigger] turns[i]).0 == s,
            forall|i: int| 0 <= i < turns.len() ==> base((#[trigger] turns[i]).0) == Some(turns[i].1),
            records_from(book_receipts, receipts, 0), checked_from(receipts, 0, through), charged_from(book_turns, base, receipts, 0),
        ensures
            sound(grants_of(book_turns, book_receipts, through, fence)),
            sound(saved) && lists(turns, receipts, saved) && saved.through == through && saved.fence == fence
                ==> alike(grants_of(book_turns, book_receipts, through, fence), saved),
    {
        rebuilt_sound(book_turns, book_receipts, turns, base, receipts, through, fence);
        let made = grants_of(book_turns, book_receipts, through, fence);
        if sound(saved) && lists(turns, receipts, saved) && saved.through == through && saved.fence == fence {
            reveal(lists);
            assert forall|k: K| #[trigger] (made.receipts)(k) == (saved.receipts)(k) by {
                assert((made.receipts)(k) == book_receipts(k));
                if book_receipts(k) is Some {
                    let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).0 == k;
                    assert(book_receipts(receipts[i].0) == Some(receipts[i].1));
                } else if (saved.receipts)(k) is Some {
                    let i = choose|i: int| 0 <= i < receipts.len() && (#[trigger] receipts[i]).0 == k;
                    assert(book_receipts(receipts[i].0) == Some(receipts[i].1));
                }
            }
            assert forall|s: u64| #[trigger] (made.turns)(s) == (saved.turns)(s) by {
                assert((made.turns)(s) == book_turns(s));
                saved_turn(book_turns, turns, base, receipts, saved, s);
            }
        }
    }

    #[verifier::spinoff_prover]
    proof fn saved_turn<K, P, F>(
        book_turns: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        turns: Seq<(u64, LiveReservation<P, F>)>,
        base: spec_fn(u64) -> Option<LiveReservation<P, F>>,
        receipts: Seq<(K, ReservationRedemption<P>)>,
        saved: Grants<K, P, F>,
        s: u64,
    )
        requires
            forall|i: int| 0 <= i < turns.len() ==> base((#[trigger] turns[i]).0) == Some(turns[i].1),
            forall|t: u64| (#[trigger] base(t)) is Some ==> exists|i: int| 0 <= i < turns.len() && (#[trigger] turns[i]).0 == t,
            charged_from(book_turns, base, receipts, 0), sound(saved), lists(turns, receipts, saved),
        ensures book_turns(s) == (saved.turns)(s),
    {
        reveal(sound);
        reveal(lists);
        match (saved.turns)(s) {
            Some(was) => {
                let i = choose|i: int| 0 <= i < turns.len() && (#[trigger] turns[i]).0 == s;
                assert(turns[i].1 == bare(was) && base(s) == Some(bare(was)));
                assert(book_turns(s) is Some);
                let turn = book_turns(s)->Some_0;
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
                if book_turns(s) is Some {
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
#[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out =>
    requires
        decides(same),
        ops_callable(ops),
        forall|i: int| 0 <= i < turns@.len() ==> (#[trigger] turns@[i]).1.lease_micros is None,
    ensures
        forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
            #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) ==> {
            &&& (out matches Some(made) ==> sound(grants_of(turns_of(made), receipts_of(made), through, fence)))
            &&& forall|saved: Grants<K, P, F>|
                #[trigger] lists(turns@, receipts@, saved) && sound(saved) && saved.through == through && saved.fence == fence
                ==> (out matches Some(made) && alike(grants_of(turns_of(made), receipts_of(made), through, fence), saved))
        },
))]
pub(crate) fn reopened<
    K: Placed + Copy, P: Copy, F, B, Same: Fn(&P, &P) -> bool,
    Turn: Fn(&B, u64) -> Option<(P, i64)>,
    Receipt: Fn(&B, &K) -> Option<ReservationRedemption<P>>,
    Redeemed: Fn(&B, u64) -> bool,
    Hold: Fn(B, u64, LiveReservation<P, F>) -> B,
    End: Fn(B, u64) -> B,
    Record: Fn(B, K, ReservationRedemption<P>) -> B,
    Charge: Fn(B, u64, u64) -> B,
    Forget: Fn(B, u64) -> B,
>(
    empty: B, through: u64, fence: Option<u64>, turns: Vec<(u64, LiveReservation<P, F>)>,
    receipts: Vec<(K, ReservationRedemption<P>)>, same: Same,
    ops: BookOps<Turn, Receipt, Redeemed, Hold, End, Record, Charge, Forget>,
) -> Option<B> {
    let mut book = empty;
    let mut cur_turns = turns;
    let mut cur_receipts = receipts;
    #[cfg(all(verus_keep_ghost, fold_area))]
    proof_decl! {
        let ghost all = cur_turns@;
        let ghost given = cur_receipts@;
    }
    #[cfg(all(verus_keep_ghost, fold_area))]
    proof! { assert(all.take(all.len() as int) =~= all); }
    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(
        invariant
            ops_callable(ops),
            all == turns@, given == receipts@,
            cur_turns@.len() <= all.len(), cur_turns@ == all.take(cur_turns@.len() as int), given == cur_receipts@,
            forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i]).1.lease_micros is None,
            forall|i: int| cur_turns@.len() <= i < all.len()
                ==> 0 < (#[trigger] all[i]).0 <= through && !fenced(fence, all[i].0),
            forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) ==> {
                &&& (forall|k: K| (#[trigger] receipts_of(book)(k)) is None)
                &&& holds_from(turns_of(book), all, cur_turns@.len() as int)
            },
        ensures cur_turns@.len() == 0,
        decreases cur_turns@.len(),
    ))]
    loop {
        let Some((sequence, turn)) = cur_turns.pop() else { break };
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof_decl! { let ghost at = cur_turns@.len() as int; }
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! {
            assert(all[at] == (sequence, turn));
            assert(cur_turns@ =~= all.take(at));
        }
        if sequence == 0 || sequence > through || is_fenced(fence, sequence) {
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! {
                assert forall|saved: Grants<K, P, F>|
                    #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                    implies false by {
                    reveal(sound);
                    reveal(lists);
                    assert((saved.turns)(all[at].0) is Some);
                }
            }
            return None;
        }
        if (ops.turn)(&book, sequence).is_some() {
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! {
                assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                    #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) implies
                    forall|saved: Grants<K, P, F>|
                        #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                        ==> false by {
                    assert forall|saved: Grants<K, P, F>|
                        #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                        implies false by {
                        reveal(lists);
                        assert(turns_of(book)(sequence) is Some);
                        let j = choose|j: int| at < j < all.len() && (#[trigger] all[j]).0 == sequence;
                        assert(all[at].0 == all[j].0);
                    }
                }
            }
            return None;
        }
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof_decl! { let ghost earlier = book; }
        book = (ops.hold)(book, sequence, turn);
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! {
            assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) implies {
                &&& (forall|k: K| (#[trigger] receipts_of(book)(k)) is None)
                &&& holds_from(turns_of(book), all, at)
            } by {
                assert forall|i: int| at <= i < all.len() implies turns_of(book)((#[trigger] all[i]).0) == Some(all[i].1) by {
                    if i > at {
                        assert(turns_of(earlier)(all[i].0) == Some(all[i].1));
                        assert(all[i].0 != sequence);
                    }
                }
                assert forall|s: u64| (#[trigger] turns_of(book)(s)) is Some
                    implies exists|i: int| at <= i < all.len() && (#[trigger] all[i]).0 == s by {
                    if s == sequence { assert(all[at].0 == s); } else {
                        assert(turns_of(earlier)(s) is Some);
                        let i = choose|i: int| at + 1 <= i < all.len() && (#[trigger] all[i]).0 == s;
                        assert(all[i].0 == s);
                    }
                }
            }
        }
    }
    #[cfg(all(verus_keep_ghost, fold_area))]
    proof_decl! { let ghost listed = book; }
    #[cfg(all(verus_keep_ghost, fold_area))]
    proof! {
        assert(given.take(given.len() as int) =~= given);
        checked_from_empty(given, through);
        assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
            #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) implies {
            let base = turns_of(listed);
            &&& base_ok(base, all, through, fence)
            &&& records_from(receipts_of(book), given, given.len() as int)
            &&& charged_from(turns_of(book), base, given, given.len() as int)
        } by {
            let base = turns_of(listed);
            assert forall|s: u64| (#[trigger] base(s)) is Some implies 0 < s <= through && !fenced(fence, s)
                && base(s)->Some_0.lease_micros is None
                && exists|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0 == s by {
                assert(turns_of(listed)(s) is Some);
                let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0 == s;
                assert(turns_of(listed)(all[i].0) == Some(all[i].1));
            }
            assert forall|s: u64| match (#[trigger] turns_of(book)(s)) {
                Some(turn) => base(s) matches Some(was) && bare(turn) == was,
                None => base(s) is None,
            } by {
                if turns_of(book)(s) is Some {
                    assert(base(s) is Some);
                    assert(bare(turns_of(book)(s)->Some_0) == turns_of(book)(s)->Some_0);
                }
            }
            reveal(base_ok);
            assert(base_ok(base, all, through, fence));
        }
    }
    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(
        invariant
            decides(same),
            ops_callable(ops),
            all == turns@, given == receipts@,
            cur_receipts@.len() <= given.len(), cur_receipts@ == given.take(cur_receipts@.len() as int),
            forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) ==> {
                &&& base_ok(turns_of(listed), all, through, fence)
                &&& records_from(receipts_of(book), given, cur_receipts@.len() as int)
                &&& checked_from(given, cur_receipts@.len() as int, through)
                &&& charged_from(turns_of(book), turns_of(listed), given, cur_receipts@.len() as int)
            },
        ensures cur_receipts@.len() == 0,
        decreases cur_receipts@.len(),
    ))]
    loop {
        let Some((conflict, receipt)) = cur_receipts.pop() else { break };
        let sequence = receipt.sequence;
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof_decl! {
            let ghost at = cur_receipts@.len() as int;
            let ghost earlier = book;
        }
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! {
            assert(given[at] == (conflict, receipt));
            assert(cur_receipts@ =~= given.take(at));
        }
        if sequence == 0 || sequence > through || receipt.lease_micros == 0 {
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! {
                assert forall|saved: Grants<K, P, F>|
                    #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                    implies false by {
                    reveal(sound);
                    reveal(lists);
                    assert((saved.receipts)(given[at].0) == Some(receipt));
                }
            }
            return None;
        }
        if (ops.receipt)(&book, &conflict).is_some() {
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! {
                assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                    #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) implies
                    forall|saved: Grants<K, P, F>|
                        #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                        ==> false by {
                    assert forall|saved: Grants<K, P, F>|
                        #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                        implies false by {
                        reveal(lists);
                        assert(receipts_of(book)(conflict) is Some);
                        let j = choose|j: int| at < j < given.len() && (#[trigger] given[j]).0 == conflict;
                        assert(given[at].0 == given[j].0);
                    }
                }
            }
            return None;
        }
        if (ops.redeemed)(&book, sequence) {
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! {
                assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                    #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) implies
                    forall|saved: Grants<K, P, F>|
                        #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                        ==> false by {
                    assert forall|saved: Grants<K, P, F>|
                        #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                        implies false by {
                        let held = receipts_of(book);
                        let k = choose|k: K| (#[trigger] held(k)) matches Some(other) && other.sequence == sequence;
                        assert(receipts_of(book)(k) is Some && k != conflict);
                        let j = choose|j: int| at < j < given.len() && (#[trigger] given[j]).0 == k;
                        assert(receipts_of(book)(given[j].0) == Some(given[j].1));
                        reveal(sound);
                        reveal(lists);
                        assert((saved.receipts)(given[at].0) == Some(receipt));
                        assert((saved.receipts)(given[j].0) == Some(given[j].1));
                        assert((saved.receipts)(k) is Some && (saved.receipts)(conflict) is Some);
                    }
                }
            }
            return None;
        }
        let live = match (ops.turn)(&book, sequence) {
            Some((turn_principal, turn_lapse)) => {
                let kept = turn_lapse == receipt.lapse && match &receipt.principal {
                    Some(holder) => same(holder, &turn_principal),
                    None => false,
                };
                if !kept {
                    #[cfg(all(verus_keep_ghost, fold_area))]
                    proof! {
                        assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                            #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) implies
                            forall|saved: Grants<K, P, F>|
                                #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                                ==> false by {
                            assert forall|saved: Grants<K, P, F>|
                                #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                                implies false by {
                                reveal(sound);
                                reveal(lists);
                                reveal(base_ok);
                                let base = turns_of(listed);
                                assert((saved.receipts)(given[at].0) == Some(receipt));
                                let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0 == sequence;
                                assert(base(all[i].0) == Some(all[i].1));
                                assert((saved.turns)(all[i].0) is Some);
                                let turn = turns_of(book)(sequence)->Some_0;
                                assert(tied((saved.turns)(sequence)->Some_0, receipt));
                                assert(bare(turn) == bare((saved.turns)(sequence)->Some_0));
                            }
                        }
                    }
                    return None;
                }
                true
            }
            None => false,
        };
        if live { book = (ops.charge)(book, sequence, receipt.lease_micros); }
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof_decl! { let ghost after_charge = book; }
        book = (ops.record)(book, conflict, receipt);
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! {
            assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
                #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) implies {
                &&& base_ok(turns_of(listed), all, through, fence)
                &&& records_from(receipts_of(book), given, at)
                &&& checked_from(given, at, through)
                &&& charged_from(turns_of(book), turns_of(listed), given, at)
            } by {
                let base = turns_of(listed);
                assert forall|j: int| at < j < given.len() implies (#[trigger] given[j]).1.sequence != sequence by {
                    let held = receipts_of(earlier);
                    assert(receipts_of(earlier)(given[j].0) == Some(given[j].1));
                    assert(held(given[j].0) == Some(given[j].1));
                }
                checked_from_step(given, at, through);
                if live {
                    assert(turns_of(after_charge)(sequence) matches Some(turn) && tied(turn, receipt));
                }
                assert(forall|s: u64| #[trigger] turns_of(book)(s) == turns_of(after_charge)(s));
                assert(forall|k: K| #[trigger] receipts_of(after_charge)(k) == receipts_of(earlier)(k));
                assert(receipts_of(book)(conflict) == Some(receipt)) by {};
                assert forall|i: int| at <= i < given.len() implies receipts_of(book)((#[trigger] given[i]).0) == Some(given[i].1) by {
                    if i > at { assert(receipts_of(earlier)(given[i].0) == Some(given[i].1)); }
                }
                assert forall|k: K| (#[trigger] receipts_of(book)(k)) is Some
                    implies exists|i: int| at <= i < given.len() && (#[trigger] given[i]).0 == k by {
                    if k == conflict { assert(given[at].0 == k); } else {
                        assert(receipts_of(earlier)(k) is Some);
                        let i = choose|i: int| at + 1 <= i < given.len() && (#[trigger] given[i]).0 == k;
                        assert(given[i].0 == k);
                    }
                }
                assert forall|s: u64| match (#[trigger] turns_of(book)(s)) {
                    Some(turn) => base(s) matches Some(was) && bare(turn) == was,
                    None => base(s) is None,
                } by {
                    assert(turns_of(earlier)(s) is Some == turns_of(book)(s) is Some);
                    if s == sequence && live {
                        assert(bare(turns_of(book)(s)->Some_0) == bare(turns_of(earlier)(s)->Some_0));
                    }
                }
                assert forall|i: int| at <= i < given.len()
                    implies (turns_of(book)((#[trigger] given[i]).1.sequence) matches Some(turn) ==> tied(turn, given[i].1)) by {
                    if i > at {
                        assert(given[i].1.sequence != sequence);
                        assert(turns_of(book)(given[i].1.sequence) == turns_of(earlier)(given[i].1.sequence));
                    }
                }
                assert forall|s: u64| (#[trigger] turns_of(book)(s)) matches Some(turn) && turn.lease_micros is Some
                    implies exists|i: int| at <= i < given.len() && (#[trigger] given[i]).1.sequence == s by {
                    if s == sequence { assert(given[at].1.sequence == s); } else {
                        assert(turns_of(earlier)(s) == turns_of(book)(s));
                        let i = choose|i: int| at + 1 <= i < given.len() && (#[trigger] given[i]).1.sequence == s;
                        assert(given[i].1.sequence == s);
                    }
                }
            }
        }
    }
    #[cfg(all(verus_keep_ghost, fold_area))]
    proof! {
        reveal(base_ok);
        assert forall|turns_of: TurnsMap<B, P, F>, receipts_of: ReceiptsMap<B, K, P>|
            #[trigger] ops_ready(ops, turns_of, receipts_of) && empty_book(empty, turns_of, receipts_of) implies {
            &&& sound(grants_of(turns_of(book), receipts_of(book), through, fence))
            &&& forall|saved: Grants<K, P, F>|
                #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                ==> alike(grants_of(turns_of(book), receipts_of(book), through, fence), saved)
        } by {
            let base = turns_of(listed);
            assert forall|saved: Grants<K, P, F>|
                #[trigger] lists(all, given, saved) && sound(saved) && saved.through == through && saved.fence == fence
                implies alike(grants_of(turns_of(book), receipts_of(book), through, fence), saved) by {
                rebuilt(turns_of(book), receipts_of(book), all, base, given, through, fence, saved);
            }
            let any_saved: Grants<K, P, F> = grants_of(turns_of(book), receipts_of(book), through, fence);
            rebuilt(turns_of(book), receipts_of(book), all, base, given, through, fence, any_saved);
        }
    }
    Some(book)
}
