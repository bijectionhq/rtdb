//! The turns that an ordering owner has granted and not yet ended.
//!
//! `verification/verus/reservation_book` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, btree_map};

use rtdb_storage_encoding::hash::Digest;
use rtdb_value::timestamp::Timestamp;
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::{btree::*, cmp::OrdSpec, iter::IteratorSpec}};

use super::{Footprint, Limits, ticket::{AfterConflict, Grant, Refusal, RestoreFence, Succession, Ticket}};

/// An earlier live turn a submission yields to, as the book holds it: where it stands in the sequence, when it lapses and what it
/// guards. The durable record of a turn is exactly this and its principal, so a remote owner judges a decision against the
/// rivals home answers without the decision's rows crossing the network.
#[cfg_attr(not(typed_area), derive(Clone, Debug))]
pub struct Rival {
    pub sequence: u64,
    pub lapse: Timestamp,
    pub footprint: Vec<Footprint>,
}

/// What the ordering owner's book answers one decision that carries a turn (SHARD-v2 R40): the attempt's own turn once admitted,
/// when that turn lapses, and the earlier live turns the submission yields to, in sequence order. It judges a decision's
/// candidate without the book ([`Check::defer`]).
#[cfg_attr(not(typed_area), derive(Clone, Debug))]
pub struct Check {
    /// The sequence of the attempt's own turn; `None` for a submission that holds no attempt.
    pub turn: Option<u64>,
    /// When the attempt's own turn lapses.
    pub lapse: Option<Timestamp>,
    pub rivals: Vec<Rival>,
}

#[allow(clippy::derivable_impls, reason = "The mounted proof needs the contract of a check without a turn.")]
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl Default for Check {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out.turn is None, out.lapse is None, out.rivals@.len() == 0,
    ))]
    fn default() -> Self { Self { turn: None, lapse: None, rivals: Vec::new() } }
}

/// One live turn of a [`Book`]: whose it is, the footprint it holds and the instant it lapses.
#[cfg_attr(not(typed_area), derive(Clone, Debug))]
pub struct Reservation {
    pub principal: Digest,
    pub footprint: Vec<Footprint>,
    pub lapse: Timestamp,
}

/// The ordering owner holds the queue and calls this value at admission and decision.
/// The same sequence orders every pair of intersecting turns.
#[cfg_attr(not(typed_area), derive(Clone))]
pub struct Book {
    sequence: u64,
    entries: BTreeMap<u64, Reservation>,
    /// The newest in-place restore that fenced this book (SHARD-v2 R60): its tickets at or below `through` are refused.
    fence: Option<RestoreFence>,
    /// The database this book's database succeeded, if it is a fork child or a home-loss successor (SHARD-v2 R60).
    succession: Option<Succession>,
}

/// What ends turns without their holders.
#[derive(Clone, Copy)]
pub enum Ended {
    /// Their own instant has come.
    By(Timestamp),
    /// A restore ended every turn up to this one.
    Through(u64),
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
pub type Turns = Map<u64, Reservation>;

impl Ended {
    pub open spec fn over(self, sequence: u64, turn: Reservation) -> bool {
        match self {
            Ended::By(now) => turn.lapse.0 <= now.0,
            Ended::Through(through) => sequence <= through,
        }
    }
}

/// `after` holds just the turns of `before` that `ended` does not end.
pub open spec fn left(before: Turns, after: Turns, ended: Ended) -> bool {
    &&& forall|at: u64| #[trigger] after.contains_key(at) <==> before.contains_key(at) && !ended.over(at, before[at])
    &&& forall|at: u64| #[trigger] after.contains_key(at) ==> after[at] == before[at]
}

pub open spec fn ascending(sequences: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < sequences.len() ==> sequences[i] < sequences[j]
}

/// `gone` names each turn of `before` that `ended` ends, once and in order.
pub open spec fn names(gone: Seq<u64>, before: Turns, ended: Ended) -> bool {
    &&& ascending(gone)
    &&& forall|at: u64| #[trigger] gone.contains(at) <==> before.contains_key(at) && ended.over(at, before[at])
}

/// Whether a decision under the turn `own` yields to the turn `sequence`. One without a turn yields to every turn.
pub open spec fn is_earlier(own: Option<u64>, sequence: u64) -> bool {
    match own {
        Some(own) => sequence < own,
        None => true,
    }
}

/// `answered` is a copy of the footprint `held`, guard by guard.
pub open spec fn copies(held: Seq<Footprint>, answered: Seq<Footprint>) -> bool {
    held.len() == answered.len() && forall|i: int| 0 <= i < held.len() ==> cloned(#[trigger] held[i], answered[i])
}

/// The refusal at the book of `database` of what belongs to another database.
pub closed spec fn refused_as_foreign(succession: Option<Succession>, database: [u8; 16], other: [u8; 16]) -> Refusal {
    match succession {
        Some(one) => if one.successor == database && one.predecessor == other { Refusal::Succeeded(one) } else { Refusal::InvalidTicket },
        None => Refusal::InvalidTicket,
    }
}

/// `rivals` are just the turns that a decision under `own` yields to, in order.
pub open spec fn yields_to(rivals: Seq<Rival>, turns: Turns, own: Option<u64>) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < rivals.len() ==> (#[trigger] rivals[i]).sequence < (#[trigger] rivals[j]).sequence
    &&& forall|i: int| 0 <= i < rivals.len() ==> {
        let rival = #[trigger] rivals[i];
        &&& turns.contains_key(rival.sequence) && is_earlier(own, rival.sequence)
        &&& rival.lapse == turns[rival.sequence].lapse && copies(turns[rival.sequence].footprint@, rival.footprint@)
    }
    &&& forall|at: u64| #[trigger] turns.contains_key(at) && is_earlier(own, at)
        ==> exists|i: int| 0 <= i < rivals.len() && (#[trigger] rivals[i]).sequence == at
}

impl Book {
    pub closed spec fn held(self) -> Turns { self.entries@ }
    pub closed spec fn issued(self) -> u64 { self.sequence }
    pub closed spec fn fenced(self) -> Option<RestoreFence> { self.fence }
    pub closed spec fn succeeds(self) -> Option<Succession> { self.succession }

    /// Whether a restore ended the turn `at`.
    pub open spec fn fences(self, at: u64) -> bool { self.fenced() matches Some(fence) && at <= fence.through }

    /// No turn is held above the newest sequence issued, or at or below the restore fence.
    pub closed spec fn sound(self) -> bool {
        &&& btree_map_inv(&self.entries)
        &&& forall|at: u64| #[trigger] self.entries@.contains_key(at) ==> at <= self.sequence && !self.fences(at)
        &&& self.fence matches Some(fence) ==> fence.through <= self.sequence
    }

    /// Only the turns differ.
    pub closed spec fn issues_as(self, other: Self) -> bool {
        self.issued() == other.issued() && self.fenced() == other.fenced() && self.succeeds() == other.succeeds()
    }
}

/// A walk of the turns meets each of them once, in order.
spec fn walks(all: Seq<(&u64, &Reservation)>, turns: Turns) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> turns.contains_key(*(#[trigger] all[k]).0) && turns[*all[k].0] == *all[k].1
    &&& forall|at: u64| #[trigger] turns.contains_key(at) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == at
    &&& forall|i: int, j: int| 0 <= i < j < all.len() ==> *(#[trigger] all[i]).0 < *(#[trigger] all[j]).0
}

/// Whether one of the first `n` of `gone` is `at`.
spec fn among(gone: Seq<u64>, n: int, at: u64) -> bool { exists|g: int| 0 <= g < n && #[trigger] gone[g] == at }

proof fn sequences_are_ordered()
    ensures obeys_cmp::<u64>(), obeys_cmp::<&u64>(), obeys_cmp_concrete_eq::<u64>(), key_obeys_cmp_spec::<u64>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

proof fn turns_walk(all: Seq<(&u64, &Reservation)>, turns: Turns)
    requires
        forall|k: int| 0 <= k < all.len() ==> #[trigger] turns.contains_key(*all[k].0) && turns[*all[k].0] == *all[k].1,
        forall|at: u64| #[trigger] turns.contains_key(at) ==> all.contains((&at, &turns[at])),
        increasing_seq(all.map_values(|kv: (&u64, &Reservation)| *kv.0)),
    ensures walks(all, turns),
{
    sequences_are_ordered();
    let keys = all.map_values(|kv: (&u64, &Reservation)| *kv.0);
    axiom_increasing_seq_meaning(keys);
    assert forall|k: int| 0 <= k < all.len() implies turns.contains_key(*(#[trigger] all[k]).0) && turns[*all[k].0] == *all[k].1 by {
        let _ = turns.contains_key(*all[k].0);
    }
    assert forall|at: u64| #[trigger] turns.contains_key(at) implies
        exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == at by {
        let k = choose|k: int| 0 <= k < all.len() && all[k] == (&at, &turns[at]);
        assert(*all[k].0 == at);
    }
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies *(#[trigger] all[i]).0 < *(#[trigger] all[j]).0 by {
        assert(keys[i] == *all[i].0 && keys[j] == *all[j].0);
        assert(keys[i].cmp_spec(&keys[j]) is Less);
    }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == (*left == *right)))]
fn same<const N: usize>(left: &[u8; N], right: &[u8; N]) -> bool {
    let same = *left == *right;
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { if same { assert(*left =~= *right); } }
    same
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl Ended {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.over(sequence, *turn)))]
    fn ends(self, sequence: u64, turn: &Reservation) -> bool {
        match self {
            Self::By(now) => turn.lapse.0 <= now.0,
            Self::Through(through) => sequence <= through,
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl Default for Book {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out.sound(), out.issued() == 0, out.held() == Map::<u64, Reservation>::empty(),
        out.fenced() is None, out.succeeds() is None,
    ))]
    fn default() -> Self { Self::empty() }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl Book {
    /// A book that has issued no turn.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out.sound(), out.held() == Map::<u64, Reservation>::empty(), out.issued() == 0, out.fenced() is None, out.succeeds() is None,
    ))]
    pub fn empty() -> Self {
        Self { sequence: 0, entries: BTreeMap::new(), fence: None, succession: None }
    }

    /// Grants the turn after every one issued, which lapses at the deadline or after the longest lease, whichever comes first.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).fenced() == old(self).fenced(), final(self).succeeds() == old(self).succeeds(),
            out matches Ok(grant) ==> {
                &&& conflict.of() == database && conflict.under() == incarnation && conflict.over() is Ok
                &&& grant.ticket.of() == database && grant.ticket.until() == grant.lapse && grant.count == 1
                &&& grant.ticket.at() == old(self).issued() + 1 && final(self).issued() == grant.ticket.at()
                &&& now.0 < grant.lapse.0 <= deadline.0 && grant.lease_micros == grant.lapse.0 - now.0
                &&& grant.lease_micros <= limits.attempt_lease_micros@
                &&& final(self).held().contains_key(grant.ticket.at())
                &&& final(self).held()[grant.ticket.at()]
                    == (Reservation { principal: conflict.by(), footprint: conflict.over()->Ok_0, lapse: grant.lapse })
                &&& left(old(self).held(), final(self).held().remove(grant.ticket.at()), Ended::By(now))
            },
            conflict.of() == database && conflict.under() < incarnation && old(self).fenced() is Some ==>
                (out matches Err(refusal) && refusal == (Refusal::Restored { database, fence: old(self).fenced()->0 })),
            out is Err ==> final(self).issued() == old(self).issued()
                && (final(self).held() == old(self).held() || left(old(self).held(), final(self).held(), Ended::By(now))),
    ))]
    pub fn reserve(
        &mut self, database: [u8; 16], incarnation: u64, conflict: AfterConflict,
        now: Timestamp, deadline: Timestamp, limits: Limits,
    ) -> Result<Grant, Refusal> {
        let conflict_db = conflict.database();
        if !same(&conflict_db, &database) { return Err(self.foreign(database, conflict_db)); }
        let conflict_incarnation = conflict.incarnation();
        if conflict_incarnation != incarnation {
            // A conflict of an earlier incarnation was ended by a restore (SHARD-v2 R60 §3): refused naming its marker.
            return Err(match self.fence {
                Some(fence) if conflict_incarnation < incarnation => Refusal::Restored { database, fence },
                _ => Refusal::InvalidTicket,
            });
        }
        let principal = conflict.principal();
        let footprint = match conflict.into_footprint() {
            Ok(footprint) => footprint,
            Err(refusal) => return Err(refusal),
        };
        if footprint.is_empty() { return Err(Refusal::EmptyFootprint); }
        let latest = now.after_at_the_latest(limits.attempt_lease_micros.get());
        let lapse = if deadline.0 < latest.0 { deadline } else { latest };
        if lapse.0 <= now.0 { return Err(Refusal::Expired); }
        let _ = self.lapse(now);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { sequences_are_ordered(); }
        if self.sequence == u64::MAX { return Err(Refusal::SequenceExhausted); }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost standing = self.entries@; }
        let sequence = self.sequence + 1;
        self.sequence = sequence;
        self.entries.insert(sequence, Reservation { principal, footprint, lapse });
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            assert(!standing.contains_key(sequence));
            assert(self.entries@.dom() =~= standing.dom().insert(sequence));
            assert(self.entries@.remove(sequence) =~= standing);
        }
        Ok(Grant { ticket: Ticket::new(database, sequence, lapse), lapse, count: 1, lease_micros: now.micros_until(lapse) })
    }

    /// Ends the turns that `ended` ends, and answers them in order.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(gone =>
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).issues_as(*old(self)),
            left(old(self).held(), final(self).held(), ended), names(gone@, old(self).held(), ended),
    ))]
    fn end(&mut self, ended: Ended) -> Vec<u64> {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! {
            let ghost before = self.entries@;
            let ghost book = *self;
        }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { sequences_are_ordered(); }
        let mut gone: Vec<u64> = Vec::new();
        let entries = self.entries.iter();
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost all = entries.remaining(); }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { turns_walk(all, before); }
        #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(iter =>
            invariant
                iter.seq() == all, walks(all, before), ascending(gone@),
                forall|g: int| 0 <= g < gone@.len() ==>
                    before.contains_key(#[trigger] gone@[g]) && ended.over(gone@[g], before[gone@[g]]),
                forall|g: int, k: int| 0 <= g < gone@.len() && iter.index@ <= k < all.len() ==>
                    #[trigger] gone@[g] < *(#[trigger] all[k]).0,
                forall|k: int| 0 <= k < iter.index@ && ended.over(*(#[trigger] all[k]).0, *all[k].1) ==> gone@.contains(*all[k].0),
        ))]
        for (sequence, turn) in entries {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! { assert(*all[iter.index@ as int].0 == *sequence && *all[iter.index@ as int].1 == *turn); }
            if ended.ends(*sequence, turn) {
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof_decl! { let ghost prior = gone@; }
                gone.push(*sequence);
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! {
                    assert(gone@[prior.len() as int] == *sequence);
                    assert forall|k: int| 0 <= k < iter.index@ && ended.over(*(#[trigger] all[k]).0, *all[k].1)
                        implies gone@.contains(*all[k].0) by {
                        let g = choose|g: int| 0 <= g < prior.len() && prior[g] == *all[k].0;
                        assert(gone@[g] == *all[k].0);
                    }
                }
            }
        }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            assert forall|at: u64| #[trigger] gone@.contains(at) <==> before.contains_key(at) && ended.over(at, before[at]) by {
                if before.contains_key(at) && ended.over(at, before[at]) {
                    let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == at;
                    assert(ended.over(*all[k].0, *all[k].1));
                }
            }
        }
        let mut at: usize = 0;
        #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
            invariant
                at <= gone@.len(), btree_map_inv(&self.entries),
                obeys_cmp::<u64>(), obeys_cmp::<&u64>(), obeys_cmp_concrete_eq::<u64>(), key_obeys_cmp_spec::<u64>(),
                self.sequence == book.sequence, self.fence == book.fence, self.succession == book.succession,
                forall|s: u64| #[trigger] self.entries@.contains_key(s) <==> before.contains_key(s) && !among(gone@, at as int, s),
                forall|s: u64| #[trigger] self.entries@.contains_key(s) ==> self.entries@[s] == before[s],
            decreases gone@.len() - at,
        ))]
        while at < gone.len() {
            let sequence = gone[at];
            self.entries.remove(&sequence);
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert forall|s: u64| among(gone@, at + 1, s) <==> #[trigger] among(gone@, at as int, s) || s == sequence by {
                    if among(gone@, at as int, s) {
                        let g = choose|g: int| 0 <= g < at && #[trigger] gone@[g] == s;
                        assert(gone@[g] == s);
                    }
                    if s == sequence { assert(gone@[at as int] == s); }
                }
            }
            at += 1;
        }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            assert forall|s: u64| #[trigger] self.entries@.contains_key(s) <==> before.contains_key(s) && !ended.over(s, before[s]) by {
                assert(among(gone@, gone@.len() as int, s) <==> gone@.contains(s));
            }
        }
        gone
    }

    /// The ticket's own turn, once the turns that lapsed by `now` have ended.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).issues_as(*old(self)), left(old(self).held(), final(self).held(), Ended::By(now)),
            out matches Ok(own) ==> match attempt {
                None => own is None,
                Some(ticket) => {
                    &&& own == Some(ticket.at()) && ticket.of() == database && final(self).held().contains_key(ticket.at())
                    &&& final(self).held()[ticket.at()].principal == principal
                    &&& final(self).held()[ticket.at()].lapse == ticket.until()
                },
            },
            attempt is None ==> out is Ok,
            attempt matches Some(ticket) && ticket.of() == database && old(self).fences(ticket.at()) ==>
                out == Err::<Option<u64>, Refusal>(Refusal::Restored { database, fence: old(self).fenced()->0 }),
            attempt matches Some(ticket) && ticket.of() == database && final(self).held().contains_key(ticket.at())
                && final(self).held()[ticket.at()].principal == principal
                && final(self).held()[ticket.at()].lapse == ticket.until() ==> out is Ok,
    ))]
    pub fn admit(
        &mut self, database: [u8; 16], principal: Digest, attempt: Option<&Ticket>, now: Timestamp,
    ) -> Result<Option<u64>, Refusal> {
        let _ = self.lapse(now);
        let Some(ticket) = attempt else { return Ok(None); };
        if let Err(refusal) = self.require_current(database, ticket) { return Err(refusal); }
        if ticket.lapse().0 <= now.0 { return Err(Refusal::Expired); }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { sequences_are_ordered(); }
        match self.entries.get(&ticket.sequence()) {
            Some(turn) => if same(&turn.principal, &principal) && turn.lapse.0 == ticket.lapse().0 {
                Ok(Some(ticket.sequence()))
            } else {
                Err(Refusal::InvalidTicket)
            },
            None => Err(Refusal::InvalidTicket),
        }
    }

    /// Refuses `ticket` where this book, the ordering owner's of `database`, holds no turn of its incarnation (SHARD-v2 R60 §3):
    /// a ticket of the database this one succeeded is refused [`Refusal::Succeeded`], one of any other database
    /// [`Refusal::InvalidTicket`], and one issued at or below the restore fence [`Refusal::Restored`], whether its turn was live,
    /// settled or lapsed. Judged before the ticket's lapse and before any receipt is replayed, so no pre-restore ticket is ever
    /// answered.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out is Ok <==> ticket.of() == database && !self.fences(ticket.at()),
        out matches Err(refusal) ==> refusal == if ticket.of() != database {
            refused_as_foreign(self.succeeds(), database, ticket.of())
        } else {
            Refusal::Restored { database, fence: self.fenced()->0 }
        },
    ))]
    pub fn require_current(&self, database: [u8; 16], ticket: &Ticket) -> Result<(), Refusal> {
        if !same(&ticket.database(), &database) { return Err(self.foreign(database, ticket.database())); }
        match self.fence {
            Some(fence) if ticket.sequence() <= fence.through => Err(Refusal::Restored { database, fence }),
            _ => Ok(()),
        }
    }

    /// The refusal of a ticket or conflict of `other` at the book of `database`: the succession, if `database` succeeded `other`.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == refused_as_foreign(self.succeeds(), database, other)))]
    fn foreign(&self, database: [u8; 16], other: [u8; 16]) -> Refusal {
        match self.succession {
            Some(succession) => if same(&succession.successor, &database) && same(&succession.predecessor, &other) {
                Refusal::Succeeded(succession)
            } else {
                Refusal::InvalidTicket
            },
            None => Refusal::InvalidTicket,
        }
    }

    /// Fences the book by the in-place restore `fence` (SHARD-v2 R60 §3): every live turn at or below `fence.through` lapses,
    /// answered in sequence order (their waiters may go on), and no sequence at or below it is issued again. A fence of an older
    /// restore than the one held changes nothing.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(gone =>
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).succeeds() == old(self).succeeds(),
            old(self).fenced() matches Some(held) ==> (held.marker > fence.marker ==>
                gone@.len() == 0 && final(self).issues_as(*old(self)) && final(self).held() == old(self).held()),
            !(old(self).fenced() matches Some(held) && held.marker > fence.marker) ==> {
                &&& final(self).fenced() matches Some(now) && now.marker == fence.marker && now.cap == fence.cap
                    && now.cap_time == fence.cap_time && now.through >= fence.through
                &&& forall|at: u64| old(self).fences(at) ==> #[trigger] final(self).fences(at)
                &&& final(self).issued() >= old(self).issued()
                &&& left(old(self).held(), final(self).held(), Ended::Through(final(self).fenced()->0.through))
                &&& names(gone@, old(self).held(), Ended::Through(final(self).fenced()->0.through))
            },
    ))]
    pub fn fence(&mut self, fence: RestoreFence) -> Vec<u64> {
        let through = match self.fence {
            Some(held) => {
                if held.marker > fence.marker { return Vec::new(); }
                if held.through > fence.through { held.through } else { fence.through }
            }
            None => fence.through,
        };
        let gone = self.end(Ended::Through(through));
        self.resume_above(through);
        self.fence = Some(RestoreFence { through, marker: fence.marker, cap: fence.cap, cap_time: fence.cap_time });
        gone
    }

    /// The newest restore that fenced this book, if any.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.fenced()))]
    pub fn restore_fence(&self) -> Option<RestoreFence> { self.fence }

    /// Marks this book as the successor's of `succession` (SHARD-v2 R60 §3): a ticket or conflict of its predecessor is refused
    /// [`Refusal::Succeeded`] from now on.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(ensures
        old(self).sound() ==> final(self).sound(),
        final(self).succeeds() == Some(succession), final(self).held() == old(self).held(),
        final(self).issued() == old(self).issued(), final(self).fenced() == old(self).fenced(),
    ))]
    pub fn succeed(&mut self, succession: Succession) { self.succession = Some(succession); }

    /// The succession this book's database holds, if any.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.succeeds()))]
    pub fn succession(&self) -> Option<Succession> { self.succession }

    /// Earlier live turns in sequence order. The decision tests their guard footprints for overlap.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        requires self.sound(),
        ensures
            out.turn == own_turn,
            out.lapse == match own_turn {
                Some(own) => if self.held().contains_key(own) { Some(self.held()[own].lapse) } else { None },
                None => None,
            },
            yields_to(out.rivals@, self.held(), own_turn),
    ))]
    pub fn check(&self, own_turn: Option<u64>) -> Check {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { sequences_are_ordered(); }
        let lapse = match own_turn {
            Some(own) => match self.entries.get(&own) {
                Some(turn) => Some(turn.lapse),
                None => None,
            },
            None => None,
        };
        let mut rivals: Vec<Rival> = Vec::new();
        let entries = self.entries.iter();
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! {
            let ghost turns = self.entries@;
            let ghost all = entries.remaining();
        }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { turns_walk(all, turns); }
        #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(iter =>
            invariant
                iter.seq() == all, walks(all, turns),
                forall|i: int, j: int| 0 <= i < j < rivals@.len() ==>
                    (#[trigger] rivals@[i]).sequence < (#[trigger] rivals@[j]).sequence,
                forall|i: int, k: int| 0 <= i < rivals@.len() && iter.index@ <= k < all.len() ==>
                    (#[trigger] rivals@[i]).sequence < *(#[trigger] all[k]).0,
                forall|i: int| 0 <= i < rivals@.len() ==> {
                    let rival = #[trigger] rivals@[i];
                    &&& turns.contains_key(rival.sequence) && is_earlier(own_turn, rival.sequence)
                    &&& rival.lapse == turns[rival.sequence].lapse && copies(turns[rival.sequence].footprint@, rival.footprint@)
                },
                forall|k: int| 0 <= k < iter.index@ && is_earlier(own_turn, *(#[trigger] all[k]).0) ==>
                    exists|i: int| 0 <= i < rivals@.len() && (#[trigger] rivals@[i]).sequence == *all[k].0,
        ))]
        for (sequence, turn) in entries {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! { assert(*all[iter.index@ as int].0 == *sequence && *all[iter.index@ as int].1 == *turn); }
            if earlier(own_turn, *sequence) {
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof_decl! { let ghost prior = rivals@; }
                rivals.push(Rival { sequence: *sequence, lapse: turn.lapse, footprint: turn.footprint.clone() });
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! {
                    assert(rivals@[prior.len() as int].sequence == *sequence);
                    assert forall|k: int| 0 <= k < iter.index@ && is_earlier(own_turn, *(#[trigger] all[k]).0)
                        implies exists|i: int| 0 <= i < rivals@.len() && (#[trigger] rivals@[i]).sequence == *all[k].0 by {
                        let i = choose|i: int| 0 <= i < prior.len() && (#[trigger] prior[i]).sequence == *all[k].0;
                        assert(rivals@[i].sequence == *all[k].0);
                    }
                }
            }
        }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            assert forall|at: u64| #[trigger] turns.contains_key(at) && is_earlier(own_turn, at)
                implies exists|i: int| 0 <= i < rivals@.len() && (#[trigger] rivals@[i]).sequence == at by {
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == at;
                assert(is_earlier(own_turn, *all[k].0));
            }
        }
        Check { turn: own_turn, lapse, rivals }
    }

    /// Ends the turn that its holder has used.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).issues_as(*old(self)),
            final(self).held() == match turn { Some(at) => old(self).held().remove(at), None => old(self).held() },
    ))]
    pub fn finish(&mut self, turn: Option<u64>) {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { sequences_are_ordered(); }
        if let Some(turn) = turn { self.entries.remove(&turn); }
    }

    /// Ends every turn. What was issued stays issued.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).issues_as(*old(self)), final(self).held() == Map::<u64, Reservation>::empty(),
    ))]
    pub fn clear(&mut self) { self.entries.clear(); }

    /// The live turn with `sequence`, if the book holds it.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        requires self.sound(),
        ensures
            out is Some <==> self.held().contains_key(sequence),
            out matches Some(turn) ==> *turn == self.held()[sequence],
    ))]
    pub fn get(&self, sequence: u64) -> Option<&Reservation> {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { sequences_are_ordered(); }
        self.entries.get(&sequence)
    }

    /// Every live turn, in sequence order: the book home's durable records rebuild.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        requires self.sound(),
        ensures
            out.remaining().len() == self.held().len(),
            forall|at: u64| #[trigger] self.held().contains_key(at) ==> out.remaining().contains((&at, &self.held()[at])),
    ))]
    pub fn live(&self) -> btree_map::Iter<'_, u64, Reservation> {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { sequences_are_ordered(); }
        self.entries.iter()
    }

    /// Holds `reservation` as the turn with `sequence`, which a durable record of the book names (SHARD-v2 R40): a book rebuilt by
    /// replay holds the turns the book it replaces held, in their order, and issues no sequence at or below one it restored.
    /// Answers whether it does: a turn that a restore ended is not held again.
    #[must_use]
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(), out == !old(self).fences(sequence),
            final(self).fenced() == old(self).fenced(), final(self).succeeds() == old(self).succeeds(),
            final(self).held() == if out { old(self).held().insert(sequence, reservation) } else { old(self).held() },
            final(self).issued() == if out && sequence > old(self).issued() { sequence } else { old(self).issued() },
    ))]
    pub fn restore(&mut self, sequence: u64, reservation: Reservation) -> bool {
        match self.fence {
            Some(fence) if sequence <= fence.through => return false,
            _ => {}
        }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { sequences_are_ordered(); }
        self.resume_above(sequence);
        self.entries.insert(sequence, reservation);
        true
    }

    /// The newest sequence issued: no ticket names a later one.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.issued()))]
    pub fn sequence(&self) -> u64 { self.sequence }

    /// Issues no sequence at or below `sequence` from now on: an owner resumed over a durable bound of the sequence its
    /// predecessor could issue continues above it, so no ticket ever names two reservations.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(ensures
        old(self).sound() ==> final(self).sound(),
        final(self).issued() == if sequence > old(self).issued() { sequence } else { old(self).issued() },
        final(self).held() == old(self).held(), final(self).fenced() == old(self).fenced(),
        final(self).succeeds() == old(self).succeeds(),
    ))]
    pub fn resume_above(&mut self, sequence: u64) {
        if sequence > self.sequence { self.sequence = sequence; }
    }

    /// Ends every turn that lapsed by `now`, answering their sequences in order: their waiters may go on. A turn lapses at its
    /// own instant, judged on the time the caller witnessed; the book reads no clock.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(gone =>
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).issues_as(*old(self)),
            left(old(self).held(), final(self).held(), Ended::By(now)), names(gone@, old(self).held(), Ended::By(now)),
    ))]
    pub fn lapse(&mut self, now: Timestamp) -> Vec<u64> { self.end(Ended::By(now)) }

    /// How many turns are live.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.held().len()))]
    pub fn len(&self) -> usize {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { sequences_are_ordered(); }
        self.entries.len()
    }

    /// Whether no turn is live.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.held().is_empty()))]
    pub fn is_empty(&self) -> bool { self.entries.is_empty() }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == is_earlier(own, sequence)))]
fn earlier(own: Option<u64>, sequence: u64) -> bool {
    match own {
        Some(own) => sequence < own,
        None => true,
    }
}
