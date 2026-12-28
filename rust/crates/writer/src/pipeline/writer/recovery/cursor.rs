#![allow(unexpected_cfgs)]

//! The decisions that let a writer serve, in the order every path takes them: [`opening`] over the image a seat opens
//! from, [`claimed`] over one fresh register round, [`Claim::opens`] or [`kept`] over what may not be lost, then
//! [`Kept::serving`] over the finished replay. [`Serving`]
//! is the only token `WriterMode::Serving` holds. A writer that opens a seat and one that recovers on it both form it here.
//! They say what a finished round and replay showed of one database, and that stays true. What can end, that no later writer
//! holds the log, is in none of them (`dev/architecture/evidence.md`).
//! Reservation distance is the same in physical and logical coordinates.
//! The caller maps the head and the selected successor on the same line.

use rtdb_log::ends::{FreshEnd, SettledEnd};
use rtdb_tx::replay::Replayed;
use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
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
// lean-link: writer_recovery = RTDB.System.Multi.Schedule.recoveryAdmits
fn admits(acknowledged: u64, installed: Option<u64>, head: u64) -> bool {
    acknowledged <= head && match installed { Some(last) => last <= head, None => true }
}

/// Whether a replayed prefix may serve the recovering writer: written under no newer authority, and retaining every
/// position above the writer's acknowledged end. Lean `SeatRecovery.Recovery.prefixAdmits`, bound by the
/// `writer_recovery` link area.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prefix_epoch <= writer_epoch && floor <= acknowledged + 1),
))]
// lean-link: writer_recovery = RTDB.System.Multi.SeatRecovery.Recovery.prefixAdmits
fn serves(writer_epoch: u64, prefix_epoch: u64, acknowledged: u64, floor: u64) -> bool {
    prefix_epoch <= writer_epoch && floor <= acknowledged.saturating_add(1)
}

/// Whether one fresh round's answer is the claim of the writer at `epoch`: the round's head is held under `tenure`, that
/// very epoch, and lies at or past `fenced`, the end its predecessor's segment was sealed at. Lean
/// `Writer.Session.claimHolds`, bound by the `writer_recovery` link area: with [`admits`] it decides the session's
/// `claimed` step (`Session.claimed_installs`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tenure == epoch && fenced <= head),
))]
// lean-link: writer_recovery = RTDB.Writer.Session.claimHolds
fn holds(epoch: u64, tenure: u64, fenced: u64, head: u64) -> bool {
    tenure == epoch && fenced <= head
}

/// Why the log holds everything below the oldest segment a seat keeps, for the image the seat opens from. The image reaches
/// that segment, so no position lies between them. Only [`opening`] forms it.
///
/// When that segment continues a sealed one, its genesis carries the fence, and Logkeeper's recovery theorem covers the
/// link. A segment that wakes from a parked or lost head continues no segment, so no fence says what lies below it. An
/// image at the parked end is then taken only when the genesis names exactly that image. A later image was published by
/// the woken log itself.
pub(crate) struct Opening {
    database: DatabaseId,
    image: u64,
    below: u64,
    parked: bool,
}

/// The register win of a writer: one fresh round answered on this seat's own segment, at the writer's epoch, with a head at
/// or past `fenced`, the end at which Logkeeper sealed the segment this one continues. Only [`claimed`] forms it.
///
/// That the log reached this head at this epoch stays true. That the epoch is the newest was true when the round was
/// answered, and a successor can end it at any moment, so a claim is never present authority. Each use asks again: the seat
/// starts a writer only at an epoch it never served (`SeatEpochs::occupy`), the keepers refuse an append on a segment a
/// successor fenced, a receipt answers a retry only with `ReceiptsNow`, and the register refuses an edit under an older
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
    /// What the seat opened from. A recovery stays on the seat it recovers, whose opening was judged when it opened.
    opening: Option<Opening>,
}

/// A kept head and the finished replay that reached it. Only [`Kept::serving`] forms it, a writer serves only while it
/// holds one, and the writer takes its acknowledged end and cursor from it alone.
pub(crate) struct Serving {
    claim: Claim,
    acknowledged: u64,
    installed: Option<SettledEnd>,
    opening: Option<Opening>,
    replayed: Replayed,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Opening {
        pub(crate) closed spec fn owner(self) -> DatabaseId { self.database }
        pub(crate) closed spec fn at(self) -> u64 { self.image }
        pub(crate) closed spec fn under(self) -> u64 { self.below }
        pub(crate) closed spec fn woken(self) -> bool { self.parked }

        #[verifier::type_invariant]
        closed spec fn meets(self) -> bool { self.below <= self.image && (self.parked ==> self.image == self.below) }
    }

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
        pub(crate) closed spec fn begun(self) -> Option<Opening> { self.opening }
    }

    impl Serving {
        pub(crate) closed spec fn ends(self) -> (u64, u64) { (self.acknowledged, self.claim.fresh()) }
        pub(crate) closed spec fn won(self) -> Claim { self.claim }
        pub(crate) closed spec fn settlement(self) -> Option<SettledEnd> { self.installed }
        pub(crate) closed spec fn begun(self) -> Option<Opening> { self.opening }
        pub(crate) closed spec fn replay(self) -> Replayed { self.replayed }

        #[verifier::type_invariant]
        closed spec fn reached(self) -> bool {
            &&& self.replayed.owner() == self.claim.answer().owner()
            &&& self.replayed.end() == self.claim.fresh()
            &&& self.replayed.authority() <= self.claim.authority()
            &&& self.opening matches Some(opening) ==> self.replayed.cut() <= opening.at()
        }
    }
}

/// The opening of a seat on `database` from an image exact at `image`, when its oldest kept segment starts right above
/// `below`. `woken` is nothing when that segment continues a sealed one, and otherwise whether its genesis names this
/// very image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (below <= image && !(woken == Some(false) && image == below)),
        out matches Some(opening) ==> opening.owner() == database && opening.at() == image && opening.under() == below
            && opening.woken() == (woken is Some && image == below),
))]
pub(super) fn opening(database: DatabaseId, image: u64, below: u64, woken: Option<bool>) -> Option<Opening> {
    if image < below {
        return None;
    }
    let parked = match woken {
        Some(named) => {
            if image == below && !named {
                return None;
            }
            image == below
        }
        None => false,
    };
    Some(Opening { database, image, below, parked })
}

/// The claim of the writer at `epoch` once a fresh round answered `held` on the seat's own segment, or nothing when a
/// successor holds the log. A head below `fenced` lost records the seal kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (held matches Some(round) && round.tenure() == epoch.0 && fenced <= round.at()),
        out matches Some(claim) ==> claim.authority() == epoch.0 && claim.predecessor() == fenced
            && held == Some(claim.answer()) && claim.fresh() == claim.answer().at(),
))]
pub(super) fn claimed(epoch: WriterEpoch, held: Option<FreshEnd>, fenced: u64) -> Option<Claim> {
    let round = held?;
    if holds(epoch.0, round.epoch(), fenced, round.head()) {
        Some(Claim { round, fenced })
    } else {
        None
    }
}

/// Why a claimed head is not kept. Recovery withdraws on both.
pub(crate) enum NotKept {
    /// The settlement is about another database.
    Foreign,
    /// The head lies below this end, which the writer acknowledged or settled.
    Lost(u64),
}

/// The claimed head kept by a writer that acknowledged through `acknowledged` and settled an installation through
/// `installed`, or why it is not. The end it lost is the larger of the acknowledged end and the installation. Recovery
/// withdraws before replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Ok) == (acknowledged <= claim.fresh() && (installed matches Some(end) ==> end.at() <= claim.fresh()
            && end.owner() == claim.answer().owner())),
        out matches Ok(kept) ==> kept.ends() == (acknowledged, claim.fresh()) && kept.won() == claim
            && kept.settlement() == installed && kept.begun() is None,
        out matches Err(NotKept::Foreign) ==> (installed matches Some(end) && end.owner() != claim.answer().owner()),
        out matches Err(NotKept::Lost(protected)) ==> claim.fresh() < protected
            && (protected == acknowledged || (installed matches Some(end) && end.at() == protected))
            && acknowledged <= protected
            && (installed matches Some(end) ==> end.at() <= protected),
))]
pub(super) fn kept(claim: Claim, acknowledged: u64, installed: Option<SettledEnd>) -> Result<Kept, NotKept> {
    let through = match &installed {
        Some(end) => {
            if !end.database().same(claim.round.database()) {
                return Err(NotKept::Foreign);
            }
            Some(end.end())
        }
        None => None,
    };
    if admits(acknowledged, through, claim.round.head()) {
        Ok(Kept { claim, acknowledged, installed, opening: None })
    } else {
        Err(NotKept::Lost(match through {
            Some(end) => end.max(acknowledged),
            None => acknowledged,
        }))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Opening {
    /// Whether the image is the one a parked or lost head left, named by the genesis of the segment that woke from it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.woken()))]
    pub(crate) fn parked(&self) -> bool { self.parked }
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

    /// The head kept by a writer that opens a seat from `opening`. It acknowledged nothing of its own, so it answers for the whole claimed
    /// head: every position its predecessor's seal kept lies there. An opening of another database keeps nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (opening.owner() == self.answer().owner()),
            out matches Some(kept) ==> kept.ends() == (self.fresh(), self.fresh()) && kept.won() == self
                && kept.settlement() is None && kept.begun() == Some(opening),
    ))]
    pub(crate) fn opens(self, opening: Opening) -> Option<Kept> {
        if !opening.database.same(self.round.database()) {
            return None;
        }
        let acknowledged = self.round.head();
        Some(Kept { claim: self, acknowledged, installed: None, opening: Some(opening) })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kept {
    /// The kept head, which the writer replays through.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ends().1))]
    pub(crate) fn head(&self) -> u64 { self.claim.head() }

    /// Serves the state `replayed` finished at, only when it replayed the claim's own database, stands exactly at the kept
    /// head, was written under no newer epoch than the claim's, and retains every position above the acknowledged end. A
    /// seat that opens also replayed from an image no newer than the one its opening judged. Every receipt a retry reads
    /// then lies in a state that holds each position the fresh head keeps.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (replayed.end() == self.ends().1 && replayed.authority() <= self.won().authority()
                && replayed.retained() <= self.ends().0 + 1
                && (self.begun() matches Some(opening) ==> replayed.cut() <= opening.at())
                && replayed.owner() == self.won().answer().owner()),
            out matches Some(serving) ==> serving.ends() == self.ends() && serving.won() == self.won()
                && serving.settlement() == self.settlement() && serving.replay() == replayed
                && serving.begun() == self.begun(),
    ))]
    pub(crate) fn serving(self, replayed: Replayed) -> Option<Serving> {
        if !replayed.database().same(self.claim.round.database()) {
            return None;
        }
        let judged = match &self.opening {
            Some(opening) => replayed.image() <= opening.image,
            None => true,
        };
        if judged && replayed.head() == self.claim.round.head()
            && serves(self.claim.round.epoch(), replayed.epoch(), self.acknowledged, replayed.floor())
        {
            Some(Serving {
                claim: self.claim, acknowledged: self.acknowledged, installed: self.installed, opening: self.opening, replayed,
            })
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

    /// The database whose log the claim's round answered for.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.won().answer().owner()))]
    pub(crate) fn database(&self) -> DatabaseId { self.claim.round.database() }

    /// The segment the claim's round answered on.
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

    /// Whether the writer at `epoch` may start or go on over the prefix of `database` at `prefix_head`, having acknowledged
    /// through `acknowledged`: only the writer that made the claim, over the state the replay reached.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (database == self.won().answer().owner() && epoch.0 == self.won().authority()
            && prefix_head == self.ends().1 && acknowledged == self.ends().1),
    ))]
    pub(crate) fn starts(&self, database: DatabaseId, epoch: WriterEpoch, prefix_head: u64, acknowledged: u64) -> bool {
        self.database().same(database) && epoch.0 == self.epoch() && self.captures(prefix_head) && self.captures(acknowledged)
    }

    /// Whether the prefix at `prefix_head` may become the writer's durable state: only the prefix at the serving head
    /// does, so the writer's pipeline starts exactly where the serving check admitted the replay.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (prefix_head == self.ends().1)))]
    pub(crate) fn captures(&self, prefix_head: u64) -> bool { prefix_head == self.claim.round.head() }
}
