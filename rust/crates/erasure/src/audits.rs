//! What the audits of one erase found, and which passes an audit that passed has answered.
//!
//! An audit that passed proves nothing while a failure stands that no later audit answered, so each reading of a passed
//! audit asks for such a failure too. The order comes from what a pass read before it began, never from a time.
//!
//! Verus area `erase_audits`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::members::{pushed, taken_grows};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Audits {
    /// The latest keeper-witnessed time by which a pass whose audit passed settled the erase. `None` until one did.
    settled: Option<i64>,
    /// Committed family masks under which the retained-object audit passed.
    masks: Vec<[u8; 32]>,
    /// The passes whose audit failed, whatever a later one found.
    failed: Vec<[u8; 16]>,
    /// The passes that a later pass answered with an audit that passed, or that passed their own.
    answered: Vec<[u8; 16]>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A pass stands against a proof: it owes an answer, and the proof does not give one.
// lean-link: failed_audit = RTDB.Erase.FailedAudit.stands
pub open spec fn stands(owed: bool, answered: bool) -> bool { owed && !answered }

/// `answers` names each pass of `passes`.
pub open spec fn answers_all(passes: Seq<[u8; 16]>, answers: Seq<[u8; 16]>) -> bool {
    forall|i: int| 0 <= i < passes.len() ==> !stands(true, answers.contains(#[trigger] passes[i]))
}

pub open spec fn later(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(if left < right { right } else { left }),
        (None, right) => right,
        (left, None) => left,
    }
}

impl Audits {
    pub closed spec fn settled_by(self) -> Option<i64> { self.settled }

    pub closed spec fn passed_mask(self, mask: [u8; 32]) -> bool { self.masks@.contains(mask) }

    pub closed spec fn has_failed(self, pass: [u8; 16]) -> bool { self.failed@.contains(pass) }

    pub closed spec fn has_answered(self, pass: [u8; 16]) -> bool { self.answered@.contains(pass) }

    /// Some audit failed and no audit that passed answers it.
    pub open spec fn reached(self) -> bool {
        exists|pass: [u8; 16]| stands(#[trigger] self.has_failed(pass), self.has_answered(pass))
    }
}

}

/// Whether `ids` names `id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ids@.contains(*id)))]
fn names<const N: usize>(ids: &[[u8; N]], id: &[u8; N]) -> bool {
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= ids@.len(),
            forall|i: int| 0 <= i < read ==> #[trigger] ids@[i] != *id,
        decreases ids@.len() - read,
    ))]
    while read < ids.len() {
        let held = ids[read];
        if held == *id {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(held =~= *id);
                assert(ids@[read as int] == *id);
            }
            return true;
        }
        read += 1;
    }
    false
}

/// `held` and each of `more`, without repeating one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|id: [u8; N]| #[trigger] out@.contains(id) == (held@.contains(id) || more@.contains(id)),
))]
fn joined<const N: usize>(held: &[[u8; N]], more: &[[u8; N]]) -> Vec<[u8; N]> {
    let mut out: Vec<[u8; N]> = Vec::new();
    let count = held.len();
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            count == held@.len(), read <= count,
            forall|id: [u8; N]| #[trigger] out@.contains(id) == held@.take(read as int).contains(id),
        decreases count - read,
    ))]
    while read < count {
        let id = held[read];
        #[cfg(verus_keep_ghost)]
        proof! { taken_grows(held@, read as int); pushed(out@, id); }
        out.push(id);
        read += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(held@.take(count as int) =~= held@); }
    let count = more.len();
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            count == more@.len(), read <= count,
            forall|id: [u8; N]| #[trigger] out@.contains(id)
                == (held@.contains(id) || more@.take(read as int).contains(id)),
        decreases count - read,
    ))]
    while read < count {
        let id = more[read];
        #[cfg(verus_keep_ghost)]
        proof! { taken_grows(more@, read as int); pushed(out@, id); }
        if !names(out.as_slice(), &id) { out.push(id); }
        read += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(more@.take(count as int) =~= more@); }
    out
}

/// Whether `answers` names each pass of `passes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answers_all(passes@, answers@)))]
pub(crate) fn answers_each(passes: &[[u8; 16]], answers: &[[u8; 16]]) -> bool {
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= passes@.len(),
            forall|i: int| 0 <= i < read ==> answers@.contains(#[trigger] passes@[i]),
        decreases passes@.len() - read,
    ))]
    while read < passes.len() {
        let pass = passes[read];
        if !names(answers, &pass) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!answers@.contains(passes@[read as int])); }
            return false;
        }
        read += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Audits {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.settled_by() is None,
            forall|mask: [u8; 32]| !(#[trigger] out.passed_mask(mask)),
            forall|pass: [u8; 16]| !(#[trigger] out.has_failed(pass)),
            forall|pass: [u8; 16]| !(#[trigger] out.has_answered(pass)),
    ))]
    fn default() -> Self {
        Self { settled: None, masks: Vec::new(), failed: Vec::new(), answered: Vec::new() }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Audits {
    /// Records a pass whose audit passed. `answers` names what it answers: the passes whose writes and failed audits it had
    /// read before it began, and itself. Without a witnessed time nothing is recorded, so no answer is older than its date.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).settled_by() == later(old(self).settled_by(), Some(at_micros)),
            forall|held: [u8; 32]| #[trigger] final(self).passed_mask(held) == (old(self).passed_mask(held) || mask == Some(held)),
            forall|pass: [u8; 16]| #[trigger] final(self).has_failed(pass) == old(self).has_failed(pass),
            forall|pass: [u8; 16]| #[trigger] final(self).has_answered(pass)
                == (old(self).has_answered(pass) || answers@.contains(pass)),
    ))]
    pub(crate) fn record_passed(&mut self, at_micros: i64, mask: Option<[u8; 32]>, answers: &[[u8; 16]]) {
        self.settled = Some(match self.settled {
            Some(held) => if held < at_micros { at_micros } else { held },
            None => at_micros,
        });
        if let Some(mask) = mask {
            #[cfg(verus_keep_ghost)]
            proof! { pushed(self.masks@, mask); }
            if !names(self.masks.as_slice(), &mask) { self.masks.push(mask); }
        }
        self.answered = joined(self.answered.as_slice(), answers);
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).settled_by() == old(self).settled_by(),
            forall|mask: [u8; 32]| #[trigger] final(self).passed_mask(mask) == old(self).passed_mask(mask),
            forall|held: [u8; 16]| #[trigger] final(self).has_failed(held) == (old(self).has_failed(held) || held == pass),
            forall|held: [u8; 16]| #[trigger] final(self).has_answered(held) == old(self).has_answered(held),
    ))]
    pub(crate) fn record_failed(&mut self, pass: [u8; 16]) {
        #[cfg(verus_keep_ghost)]
        proof! { pushed(self.failed@, pass); }
        if !names(self.failed.as_slice(), &pass) { self.failed.push(pass); }
    }

    /// Whether an audit found a row of the erase reachable and no audit that began later has passed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reached()))]
    pub fn still_reached(&self) -> bool {
        let answered = answers_each(self.failed.as_slice(), self.answered.as_slice());
        #[cfg(verus_keep_ghost)]
        proof! {
            if answered {
                assert forall|pass: [u8; 16]| #[trigger] self.has_failed(pass) implies self.has_answered(pass) by {
                    let i = choose|i: int| 0 <= i < self.failed@.len() && self.failed@[i] == pass;
                    assert(self.answered@.contains(self.failed@[i]));
                }
            } else {
                let i = choose|i: int| 0 <= i < self.failed@.len() && !self.answered@.contains(#[trigger] self.failed@[i]);
                assert(self.has_failed(self.failed@[i]) && !self.has_answered(self.failed@[i]));
            }
        }
        !answered
    }

    /// Whether an audit is owed: one failed, or one of `writers` changed the erase's files, and no audit that passed
    /// answers it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.reached() || exists|i: int| 0 <= i < writers@.len() && !self.has_answered(#[trigger] writers@[i])),
    ))]
    pub(crate) fn owed_after(&self, writers: &[[u8; 16]]) -> bool {
        self.still_reached() || !answers_each(writers, self.answered.as_slice())
    }

    /// Whether an audit passed, and none that failed is left without an answer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == ((exists|mask: [u8; 32]| #[trigger] self.passed_mask(mask)) && !self.reached()),
    ))]
    pub fn passed(&self) -> bool {
        let clean = self.masks.len() > 0;
        #[cfg(verus_keep_ghost)]
        proof! { if clean { assert(self.passed_mask(self.masks@[0])); } }
        clean && !self.still_reached()
    }

    /// [`Self::passed`] for an audit under the family mask `mask`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.passed_mask(*mask) && !self.reached())))]
    pub fn passed_under(&self, mask: &[u8; 32]) -> bool { names(self.masks.as_slice(), mask) && !self.still_reached() }

    /// The latest witnessed time by which a passed audit settled the erase. `None` while a failure has no answer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (if self.reached() { None::<i64> } else { self.settled_by() }),
    ))]
    pub fn passed_at(&self) -> Option<i64> { if self.still_reached() { None } else { self.settled } }

    /// Every pass whose audit failed. An answer never withdraws one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|pass: [u8; 16]| #[trigger] self.has_failed(pass) == out@.contains(pass),
    ))]
    pub fn failures(&self) -> &[[u8; 16]] { self.failed.as_slice() }

    /// Moves the settled time to where the audits of both erases passed: `None` unless both did at a witnessed time.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).settled_by() is Some ==> !old(self).reached() && !member.reached()
                && old(self).settled_by() is Some && member.settled_by() is Some,
            final(self).settled_by() is Some ==> final(self).settled_by() == later(old(self).settled_by(), member.settled_by()),
            old(self).reached() ==> final(self).reached(),
            forall|pass: [u8; 16]| #[trigger] final(self).has_failed(pass) == old(self).has_failed(pass),
            forall|pass: [u8; 16]| #[trigger] final(self).has_answered(pass) == old(self).has_answered(pass),
    ))]
    pub(crate) fn settle_with(&mut self, member: &Self) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        self.settled = match (self.passed_at(), member.passed_at()) {
            (Some(left), Some(right)) => Some(if left < right { right } else { left }),
            _ => None,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|pass: [u8; 16]| #[trigger] self.has_failed(pass) == before.has_failed(pass)
                && self.has_answered(pass) == before.has_answered(pass) by {}
            if before.reached() {
                let pass = choose|pass: [u8; 16]| stands(#[trigger] before.has_failed(pass), before.has_answered(pass));
                assert(stands(self.has_failed(pass), self.has_answered(pass)));
            }
        }
    }
}
