#![allow(unexpected_cfgs)]

//! The decisions that let a writer serve, in the order every path takes them: [`claimed`] over one fresh register round,
//! [`Claim::opens`] or [`kept`] over what may not be lost, then [`Kept::serving`] over the finished replay. [`Serving`]
//! is the only token `WriterMode::Serving` holds. A writer that opens a seat and one that recovers on it both form it here.
//! Reservation distance is the same in physical and logical coordinates.
//! The caller maps the head and the selected successor on the same line.

use rtdb_log::ends::{FreshEnd, SettledEnd};
use rtdb_tx::replay::Replayed;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (head < u64::MAX && head + through < current + u64::MAX),
        out matches Some((decided, next)) ==> {
            &&& decided == if through > current { through } else { current }
            &&& next + current == head + decided + 1
            &&& head < next
        },
))]
pub(super) fn after(head: u64, current: u64, through: u64) -> Option<(u64, u64)> {
    let decided = through.max(current);
    let next = head.checked_add(decided - current)?.checked_add(1)?;
    Some((decided, next))
}

/// Whether a fresh head keeps the writer's acknowledged end and any settled installation: Lean
/// `Schedule.recoveryAdmits`, bound by the `writer_recovery` link area. Recovery replays only through a head it admits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (acknowledged <= head && match installed { Some(last) => last <= head, None => true }),
))]
fn admits(acknowledged: u64, installed: Option<u64>, head: u64) -> bool {
    acknowledged <= head && match installed { Some(last) => last <= head, None => true }
}

/// Whether a replayed prefix may serve the recovering writer: written under no newer authority, and retaining every
/// position above the writer's acknowledged end. Lean `SeatRecovery.Recovery.prefixAdmits`, bound by the
/// `writer_recovery` link area.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prefix_epoch <= writer_epoch && floor <= acknowledged + 1),
))]
fn serves(writer_epoch: u64, prefix_epoch: u64, acknowledged: u64, floor: u64) -> bool {
    prefix_epoch <= writer_epoch && floor <= acknowledged.saturating_add(1)
}

/// The register win of a writer: one fresh round answered on this seat's own segment, at the writer's epoch, with a head at
/// or past `fenced`, the end at which Logkeeper sealed the segment this one continues. Only [`claimed`] forms it.
///
/// That the log reached this head at this epoch stays true. That the epoch is the newest was true when the round was
/// answered, and a successor can end it at any moment, so a claim is never present authority. Each use asks again: the seat
/// starts a writer only at an epoch it never served (`SeatEpochs::occupy`), the keepers refuse an append on a segment a
/// successor fenced, a receipt answers a retry only with `CurrentReceipts`, and the register refuses an edit under an older
/// epoch.
pub(crate) struct Claim {
    round: FreshEnd,
    fenced: u64,
}

/// A claimed head that keeps the writer's acknowledged end and any settled installation. Only [`Claim::opens`] and
/// [`kept`] form it, so the replay a writer runs through its head follows the loss check. It holds the settlement it
/// judged, not a copy of its position.
pub(crate) struct Kept {
    claim: Claim,
    acknowledged: u64,
    installed: Option<SettledEnd>,
}

/// A kept head and the finished replay that reached it. Only [`Kept::serving`] forms it, a writer serves only while it
/// holds one, and the writer takes its acknowledged end and cursor from it alone.
pub(crate) struct Serving {
    claim: Claim,
    acknowledged: u64,
    installed: Option<SettledEnd>,
    replayed: Replayed,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Claim {
        pub(crate) closed spec fn authority(self) -> u64 { self.round.tenure() }
        pub(crate) closed spec fn predecessor(self) -> u64 { self.fenced }
        pub(crate) closed spec fn fresh(self) -> u64 { self.round.at() }
        pub(crate) closed spec fn answer(self) -> FreshEnd { self.round }

        #[verifier::type_invariant]
        closed spec fn continues(self) -> bool { self.fenced <= self.round.at() }
    }

    impl Kept {
        pub(crate) closed spec fn ends(self) -> (u64, u64) { (self.acknowledged, self.claim.fresh()) }
        pub(crate) closed spec fn won(self) -> Claim { self.claim }
        pub(crate) closed spec fn settlement(self) -> Option<SettledEnd> { self.installed }
    }

    impl Serving {
        pub(crate) closed spec fn ends(self) -> (u64, u64) { (self.acknowledged, self.claim.fresh()) }
        pub(crate) closed spec fn won(self) -> Claim { self.claim }
        pub(crate) closed spec fn settlement(self) -> Option<SettledEnd> { self.installed }
        pub(crate) closed spec fn replay(self) -> Replayed { self.replayed }

        #[verifier::type_invariant]
        closed spec fn reached(self) -> bool {
            &&& self.replayed.end() == self.claim.fresh()
            &&& self.replayed.authority() <= self.claim.authority()
        }
    }
}

/// The claim of the writer at `epoch` once a fresh round answered `held` on the seat's own segment, or nothing when a
/// successor holds the log. A head below `fenced` lost records the seal kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (held matches Some(round) && round.tenure() == epoch && fenced <= round.at()),
        out matches Some(claim) ==> claim.authority() == epoch && claim.predecessor() == fenced
            && held == Some(claim.answer()) && claim.fresh() == claim.answer().at(),
))]
pub(super) fn claimed(epoch: u64, held: Option<FreshEnd>, fenced: u64) -> Option<Claim> {
    let round = held?;
    if round.epoch() == epoch && fenced <= round.head() {
        Some(Claim { round, fenced })
    } else {
        None
    }
}

/// The claimed head kept by a writer that acknowledged through `acknowledged` and settled an installation through
/// `installed`, or the end it lost: the larger of the acknowledged end and the installation. Recovery withdraws
/// before replay on the lost end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Ok) == (acknowledged <= claim.fresh() && (installed matches Some(end) ==> end.at() <= claim.fresh())),
        out matches Ok(kept) ==> kept.ends() == (acknowledged, claim.fresh()) && kept.won() == claim
            && kept.settlement() == installed,
        out matches Err(protected) ==> claim.fresh() < protected
            && (protected == acknowledged || (installed matches Some(end) && end.at() == protected))
            && acknowledged <= protected
            && (installed matches Some(end) ==> end.at() <= protected),
))]
pub(super) fn kept(claim: Claim, acknowledged: u64, installed: Option<SettledEnd>) -> Result<Kept, u64> {
    let through = match &installed {
        Some(end) => Some(end.end()),
        None => None,
    };
    if admits(acknowledged, through, claim.round.head()) {
        Ok(Kept { claim, acknowledged, installed })
    } else {
        Err(match through {
            Some(end) => end.max(acknowledged),
            None => acknowledged,
        })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Claim {
    /// The claimed head, at or past the end the predecessor's segment was sealed at.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.fresh(), self.predecessor() <= out))]
    pub(crate) fn head(&self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        self.round.head()
    }

    /// The head kept by a writer that opens a seat. It acknowledged nothing of its own, so it answers for the whole claimed
    /// head: every position its predecessor's seal kept lies there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.ends() == (self.fresh(), self.fresh()), out.won() == self, out.settlement() is None,
    ))]
    pub(crate) fn opens(self) -> Kept {
        let acknowledged = self.round.head();
        Kept { claim: self, acknowledged, installed: None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kept {
    /// The kept head, which the writer replays through.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ends().1))]
    pub(crate) fn head(&self) -> u64 { self.claim.head() }

    /// Serves the state `replayed` finished at, only when it stands exactly at the kept head, was written under no newer
    /// epoch than the claim's, and retains every position above the acknowledged end. Every receipt a retry reads then
    /// lies in a state that holds each position the fresh head keeps.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (replayed.end() == self.ends().1 && replayed.authority() <= self.won().authority()
                && replayed.retained() <= self.ends().0 + 1),
            out matches Some(serving) ==> serving.ends() == self.ends() && serving.won() == self.won()
                && serving.settlement() == self.settlement() && serving.replay() == replayed,
    ))]
    pub(crate) fn serving(self, replayed: Replayed) -> Option<Serving> {
        if replayed.head() == self.claim.round.head()
            && serves(self.claim.round.epoch(), replayed.epoch(), self.acknowledged, replayed.floor())
        {
            Some(Serving { claim: self.claim, acknowledged: self.acknowledged, installed: self.installed, replayed })
        } else {
            None
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Serving {
    /// The epoch this token serves under: the claim's.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.won().authority()))]
    pub(crate) fn epoch(&self) -> u64 { self.claim.round.epoch() }

    /// The segment the claim's round answered on, whose id names the database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.won().answer().on()))]
    pub(crate) fn segment(&self) -> u128 { self.claim.round.segment() }

    /// The end at which the segment this seat continues was sealed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.won().predecessor()))]
    pub(crate) fn fenced(&self) -> u64 { self.claim.fenced }

    /// The end the writer had acknowledged when its head was kept.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ends().0))]
    pub(crate) fn acknowledged(&self) -> u64 { self.acknowledged }

    /// The settlement of unknown appends the kept head was judged against, when this recovery made one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.settlement()))]
    pub(crate) fn settled(&self) -> Option<SettledEnd> { self.installed }

    /// The replay that reached the head: the image it opened, its positions and its newest covered root.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.replay()))]
    pub(crate) fn replayed(&self) -> &Replayed { &self.replayed }

    /// The writer's acknowledged end: the kept head, which the replay reached.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.ends().1, out == self.replay().end(), self.replay().authority() <= self.won().authority(),
    ))]
    pub(crate) fn head(&self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        self.claim.round.head()
    }

    /// Whether the prefix at `prefix_head` may become the writer's durable state: only the prefix at the serving head
    /// does, so the writer's pipeline starts exactly where the serving check admitted the replay.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (prefix_head == self.ends().1)))]
    pub(crate) fn captures(&self, prefix_head: u64) -> bool { prefix_head == self.claim.round.head() }
}
