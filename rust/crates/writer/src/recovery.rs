//! Open a placed root over a verified chain of fenced segments.

use rtdb_value::error::public;
use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::{
    BatchSeal, Checkpoint, Head, HeadVersion, Lsn, Member, Predecessor, Refusal, SegmentId, SegmentRef, Versioned, Writer, root_digest,
};
use rtdb_log::{
    DatabaseLog, ProvenRoot, RootBasis, RootReadBack, RootedCheckpoint, SegmentKeyState, SegmentRetirementProbe, log_anomaly, write_anomaly,
    segment_continuity::SegmentContinuation,
};
use rtdb_reclaim_ledger::collection::{CollectionRecords, SegmentExtent};
use rtdb_frame_evidence::writer_evidence::{BatchEnd, VerifiedSeal, admits_replay};
use rtdb_value::error::{Anomaly, Result};
use rtdb_effects::plan::{drive, lent};
use std::convert::Infallible;
use uuid::Uuid;

use rtdb_fold_persisted::durable_roots::{
    ColdImage, RootNamed, StoredRoots, checkpoint_cut, newest_replay_base, object_at, publication::PublishedCheckpoint,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod older_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_w33_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
#[allow(clippy::expect_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tail;
use recovery_step::WalkMode;
use recovery_w33_step::Unheld;
use step::{Link, Step};
use tail::FencedTail;

/// An open head this node's CAS installed, with the capability to write its segment that the seal returned: the one
/// writer that appends to it.
pub struct Won {
    pub log: DatabaseLog,
    pub writer: Box<dyn Writer>,
    /// The head's version after the CAS. It is the writer's epoch only when the CAS began a tenure: a self-seal advances
    /// the version and keeps the epoch, which [`crate::pipeline::SeatLifecycle::open_writer`] reads from the head that
    /// names the segment.
    pub version: HeadVersion,
    /// The root the writer opens from: on a wake, the sealed head the CAS replaced; on a failover or a move, what
    /// [`Won::failover`] finds.
    pub root: ColdImage,
    /// The fenced segments that hold the records between `root` and the writer's segment, oldest first: empty on a wake.
    pub tail: Vec<SegmentRef>,
}

impl Won {
    /// The segment this writer alone appends to.
    pub fn segment(&self) -> &SegmentRef { self.writer.segment() }

    /// The `Won` of a failover, a move or a reseal onto new members, where the CAS that returned `won` and `writer`
    /// replaced an open head: walks the genesis predecessors from the genesis `won` carries down to the newest root
    /// object the register still supplies ([`newest_replay_base`]), and takes every fenced segment above that root as the
    /// tail. Each step checks the predecessor's final seal and quorum fence, and refuses `rtdb/predecessor-unsigned`
    /// otherwise.
    /// A walk that reaches the genesis of a woken root opens from that root's object. Refuses `rtdb/root-missing` when
    /// no root object covers the walk, and `rtdb/root-mismatch` when the object at the woken root's position is not
    /// the root its genesis names by digest. A damaged root object is passed over where an older root and the whole log
    /// above it answer, and otherwise refuses `rtdb/root-damaged`. Before reading storage, require the exact seal result for this
    /// capability and database. A later observation belongs to seat admission, even on the same segment.
    pub async fn failover(log: DatabaseLog, writer: Box<dyn Writer>, store: &UnitStore, won: Versioned<Head>) -> Result<Self> {
        Self::failover_by(log, writer, store, won, None).await
    }

    /// [`Self::failover`] after the look `way` at the head that the CAS replaced. The walk takes each genesis that `way` holds from
    /// there, because the keepers can have let it go since. It checks each one against its successor as it does a genesis
    /// that a keeper answers, and it reads the newest root again.
    pub async fn failover_by(
        log: DatabaseLog, writer: Box<dyn Writer>, store: &UnitStore, won: Versioned<Head>, way: Option<&Way>,
    ) -> Result<Self> {
        let current = writer.segment();
        if !recovery_step::capability_admitted(
            &won == writer.installed_head(), rtdb_log::log_address::names(current.log_ref(), &log.db), log.holds_pool(&won),
            current.consistent(), won.value == Head::open(current.genesis.clone()),
        ) {
            return Err(rtdb_log::no_writer());
        }
        let (root, tail) = walk_by(&log, store, current, None, way).await?;
        Ok(Self { log, writer, version: won.version, root, tail })
    }
}

/// What a look at a head found before a seal replaces it. A seal needs one, and only [`Way::unopened`] and the look of a
/// writer make one, so no seal takes the last copy of a genesis away while records below it have no root.
#[derive(Clone, Debug)]
pub struct Way {
    version: HeadVersion,
    /// The head's own segment and those below it down to the root, where the look walked.
    segments: Vec<SegmentRef>,
}

impl Way {
    /// Whether this look was at the head at `version`.
    pub fn is_of(&self, version: HeadVersion) -> bool { recovery_step::same_version(self.version.0, version.0) }

    /// The way of a sealed head, which names its own root.
    pub(crate) fn parked(version: HeadVersion) -> Self { Self { version, segments: Vec::new() } }

    /// The look before a seal that opens nobody. It needs no root that this build can decode: while the keepers hold the head's
    /// segment, its genesis stays readable without the head.
    pub async fn unopened(log: &DatabaseLog, store: &UnitStore, head: &Versioned<Head>) -> Result<Self> {
        rtdb_log::checked_head(log, &head.value)?;
        let segment = head.value.segment().ok_or_else(rtdb_log::no_writer)?;
        let kept = kept(log, &segment).await?;
        let covered = match kept {
            Kept::Held(_) | Kept::Forgotten => false,
            Kept::Lapsed => {
                let (root, _) = walk_for_read(log, store, &segment).await?;
                recovery_step::covers(root.through.0, segment.genesis.predecessor_end().0)
            }
        };
        kept.require_sealable(log, covered)?;
        Ok(Self { version: head.version, segments: vec![segment] })
    }

    fn segment(&self, id: logkeeper_contract::SegmentId) -> Option<&SegmentRef> {
        self.segments.iter().find(|segment| segment.id == id)
    }
}

/// What the keepers still hold of the segment that a head names.
#[derive(Clone, Copy)]
enum Kept {
    /// The keepers answer with its genesis, or a quorum holds a record of it. This is the last such record.
    Held(Option<Lsn>),
    Lapsed,
    Forgotten,
}

impl Kept {
    /// The last record that a quorum holds.
    fn last(self) -> Option<Lsn> {
        match self {
            Self::Held(last) => last,
            Self::Lapsed | Self::Forgotten => None,
        }
    }

    fn require_sealable(self, log: &DatabaseLog, covered: bool) -> Result<()> {
        let segment = match self {
            Self::Held(_) => step::Hot::Held,
            Self::Lapsed => step::Hot::Lapsed,
            Self::Forgotten => step::Hot::Forgotten,
        };
        match step::before_seal(segment, covered) {
            step::Before::Seal => Ok(()),
            step::Before::LastCopy => Err(Anomaly::from_code(crate::errors::GENESIS_MISSING, format!(
                "The head of {} holds the last copy of its segment's genesis, and no root covers the records below that segment. \
                 Nothing was sealed, so the head still holds it", log.database(),
            ))),
            step::Before::NoFence => Err(Anomaly::from_code(crate::errors::SEGMENT_FORGOTTEN, format!(
                "The keepers of the segment that the head of {} names have forgotten it, so no quorum can fence it. \
                 Nothing was sealed, and the head still holds the way to the records below", log.database(),
            ))),
        }
    }
}

async fn kept(log: &DatabaseLog, segment: &SegmentRef) -> Result<Kept> {
    // A tombstone answers this query too, so an answer without a record does not say that the genesis is still there.
    let refused = match log.segments().latest_seal(segment).await {
        Ok(Some(seal)) => return Ok(Kept::Held(Some(seal.last))),
        Ok(None) => match log.segments().genesis(segment.log_ref(), segment.id, segment.members()).await {
            Ok(_) => return Ok(Kept::Held(None)),
            Err(refused) => refused,
        },
        Err(refused) => refused,
    };
    match unheld(&refused) {
        Unheld::Lapsed => Ok(Kept::Lapsed),
        Unheld::Forgotten => Ok(Kept::Forgotten),
        Unheld::Failed => Err(log_anomaly(refused)),
    }
}

fn unheld(refused: &Refusal) -> Unheld {
    recovery_w33_step::unheld(
        matches!(refused, Refusal::NotFound), matches!(refused, Refusal::Punctured), matches!(refused, Refusal::Lapsed),
    )
}

/// What a seat over an open head opens from.
pub(crate) struct Looked {
    pub root: ColdImage,
    pub tail: Vec<SegmentRef>,
    /// The last record at the look that a quorum held. A writer that still runs can append past it.
    pub through: Lsn,
    pub way: Way,
}

/// Walks down from `segment`, which the open head at `version` names, and writes nothing. Refuses where a seal over that head
/// would leave no way down.
pub(crate) async fn look(log: &DatabaseLog, store: &UnitStore, version: HeadVersion, segment: &SegmentRef) -> Result<Looked> {
    let (root, tail) = walk_for_read(log, store, segment).await?;
    let kept = kept(log, segment).await?;
    let below = segment.genesis.predecessor_end();
    kept.require_sealable(log, recovery_step::covers(root.through.0, below.0))?;
    let through = Lsn(recovery_step::look_through(kept.last().map(|last| last.0), below.0));
    let segments = tail.iter().chain([segment]).cloned().collect();
    Ok(Looked { root, tail, through, way: Way { version, segments } })
}

/// The newest root that `database` published in `segment`, with the proof that its object is stored: what a seal of the next
/// segment hands over.
pub async fn newest_rooted(store: &UnitStore, database: Uuid, segment: SegmentId) -> Result<Option<RootedCheckpoint>> {
    let Some(published) = PublishedCheckpoint::newest_in(store, database, segment).await? else { return Ok(None) };
    let checkpoint = published.into_checkpoint();
    let root = ProvenRoot::of_checkpoint(&StoredRoots(store), &checkpoint).await.map_err(log_anomaly)?;
    root.rooted(checkpoint).map(Some).ok_or_else(invalid)
}

/// The proof of the root of `checkpoint`. `None`: its object is gone, because a newer root replaced it.
pub(crate) async fn proven_unless_replaced(roots: &dyn RootReadBack, checkpoint: &Checkpoint) -> logkeeper_contract::ReadResult<Option<ProvenRoot>> {
    let read = ProvenRoot::of_checkpoint(roots, checkpoint).await;
    let gone = matches!(read, Err(Refusal::NotFound));
    recovery_w41_step::proven_root(read, gone)
}

/// The root a writer of `current` opens from and the fenced segments above it, oldest first ([`Won::failover`]).
pub async fn walk(log: &DatabaseLog, store: &UnitStore, current: &SegmentRef) -> Result<(ColdImage, Vec<SegmentRef>)> {
    walk_through(log, store, current, None).await
}

/// Opens the newest certified replay base and the fenced segments above it for a read-only reader,
/// without running the below-root key-retirement sweep or mutating collection records.
pub async fn walk_for_read(log: &DatabaseLog, store: &UnitStore, current: &SegmentRef) -> Result<(ColdImage, Vec<SegmentRef>)> {
    walk_through_mode(log, store, current, None, WalkMode::ReadOnly, None).await
}

/// Opens the recorded prefix of an awake head for a read-only reader, which ends at its genesis's predecessor.
pub async fn walk_recorded(log: &DatabaseLog, store: &UnitStore, current: &SegmentRef) -> Result<(ColdImage, Vec<SegmentRef>)> {
    walk_through_mode(log, store, current, None, WalkMode::Recorded, None).await
}

/// Opens the newest certified replay base at or below a checked settled suffix for a read-only reader.
pub async fn walk_through_for_read(
    log: &DatabaseLog, store: &UnitStore, current: &SegmentRef, through: Option<Lsn>,
) -> Result<(ColdImage, Vec<SegmentRef>)> {
    walk_through_mode(log, store, current, through, WalkMode::ReadOnly, None).await
}

/// Opens the newest certified replay base at or below a checked settled suffix for writer recovery,
/// collecting undropped covered predecessors into `tail` or durable outstanding retirement records.
pub async fn walk_through(
    log: &DatabaseLog, store: &UnitStore, current: &SegmentRef, through: Option<Lsn>,
) -> Result<(ColdImage, Vec<SegmentRef>)> {
    walk_by(log, store, current, through, None).await
}

async fn walk_by(
    log: &DatabaseLog, store: &UnitStore, current: &SegmentRef, through: Option<Lsn>, way: Option<&Way>,
) -> Result<(ColdImage, Vec<SegmentRef>)> {
    if rtdb_buggify::buggify!("writer.recovery.yield_before_walk", 150_000) {
        rtdb_effects::yield_now().await;
    }
    walk_through_mode(log, store, current, through, WalkMode::WriterRecovery, way).await
}

/// An interrupted upload can supply a replay base while the root register holds it
/// ([`rtdb_reclaim_ledger::collection::RootRegister::supplies`]). Only replayed coverage or an owned seal supplies
/// publication authority. A filtered birth retains its own parent
/// evidence even after the parent's files have left storage.
pub(crate) fn check_replay_base(log: &DatabaseLog, image: &ColdImage) -> Result<()> {
    let invalid = || Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, rtdb_log::unverified("The replay base lacks valid checkpoint evidence"));
    if let Some(cp) = image.basis.own_checkpoint() {
        if !rtdb_log::log_address::names(&cp.log_ref, &log.db) { return Err(invalid()); }
        return cp.verify_evidence(log.verifier.as_ref()).map_err(|_| invalid());
    }
    let Some(parent) = image.basis.parent() else { return Ok(()) };
    // The parent is another log than this one, so its policy is asked too.
    rtdb_log::same_policy(log.verifier.as_ref(), &parent.genesis().members)?;
    parent.verify_evidence(log.verifier.as_ref()).map_err(|_| invalid())
}

/// Establish the anchor without relying on any older genesis still being
/// readable. In particular this must precede every subtraction from base. Only here can this log
/// show another replication policy: one log has one policy, so further down another one is damage.
fn check_anchor(log: &DatabaseLog, genesis: &logkeeper_contract::SegmentGenesis) -> Result<()> {
    let verifier = log.verifier.as_ref();
    rtdb_log::same_policy(verifier, &genesis.members)?;
    if !rtdb_log::log_address::names(&genesis.log_ref, &log.db) || !genesis.well_formed_with_replication(verifier.now().replication())
        || !genesis.verify_kept_writer_binding(verifier)
    {
        return Err(Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, rtdb_log::unverified("The replay anchor failed verification")));
    }
    Ok(())
}

/// Validate both the returned reference and the link carried by the
/// successor before a read, tail insertion or retirement can use its id. Returns the end the successor's fence proves.
fn check_predecessor(log: &DatabaseLog, segment: &SegmentRef, older: &SegmentRef) -> Result<Lsn> {
    if !older.consistent() {
        return Err(Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, "The predecessor disagrees with its genesis"));
    }
    let fenced = segment.genesis.continuation_of(&older.genesis, None, Some(log.verifier.as_ref())).map_err(|reason| {
        Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, rtdb_log::unverified("The segment's recorded predecessor evidence failed verification"))
            .with_context("reason", format!("{reason:?}").into())
    })?;
    Ok(fenced.last)
}

/// Adds a checked predecessor, whose last record is at `end`, below the segments already walked.
fn extend_tail(tail: &mut FencedTail<SegmentRef>, older: &SegmentRef, end: Lsn) -> Result<()> {
    if tail.extend(older.clone(), older.genesis.base.0, end.0) { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, "A walked segment does not end where its successor begins"))
}

/// Check a boundary supplied independently of the replay walk.
pub(crate) fn check_boundary_image(
    log: &DatabaseLog, genesis: &logkeeper_contract::SegmentGenesis, image: &ColdImage,
) -> Result<()> {
    check_anchor(log, genesis)?;
    check_fenced_image(log, genesis, image)
}

/// Authenticate the carried evidence even if the image covers the tail.
/// At an exact boundary a nonempty predecessor owns its end record.
/// An empty roll preserves the previous position, with a new base chain
/// belonging only to the empty segment. A retained earlier checkpoint or
/// birth image keeps its own chain in that case.
fn check_fenced_image(
    log: &DatabaseLog, genesis: &logkeeper_contract::SegmentGenesis, image: &ColdImage,
) -> Result<()> {
    if genesis.verify_kept(log.verifier.as_ref()).is_err() {
        return Err(Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, rtdb_log::unverified("The covered predecessor failed verification")));
    }
    let Predecessor::Segment { id, base, end, chain, members, seal, .. } = &genesis.predecessor else {
        return Ok(());
    };
    if *end != image.through { return Ok(()); }
    let fenced = BatchEnd { segment: *id, last: *end, chain: *chain };
    let root = image.basis.own_checkpoint().map(|cp| {
        (BatchEnd { segment: cp.genesis().id(), last: cp.through, chain: cp.chain }, cp)
    });
    if !fenced.covers_image(*base, root.map(|(cut, _)| cut)) {
        return Err(invalid());
    }
    check_covering_header(genesis, root, (id, base, end), members, seal.as_ref())
}

fn invalid() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The root image disagrees with the fenced predecessor")
}

/// At a nonempty end the checkpoint supplies an independent segment
/// header even after the original genesis has been reclaimed.
fn check_covering_header(
    genesis: &logkeeper_contract::SegmentGenesis, root: Option<(BatchEnd, &Checkpoint)>,
    (id, base, end): (&SegmentId, &Lsn, &Lsn), members: &[Member], seal: Option<&BatchSeal>,
) -> Result<()> {
    if let Some((cut, cp)) = root && cut.segment == *id {
        let prior = cp.genesis();
        if prior.base != *base || &prior.members != members
            || !prior.log_ref.same_log(&genesis.log_ref) || prior.feed_key != genesis.feed_key
            || seal.as_ref().is_some_and(|s| !VerifiedSeal::for_checkpoint(s, cp, *end))
        { return Err(invalid()); }
    }
    Ok(())
}

async fn walk_through_mode(
    log: &DatabaseLog, store: &UnitStore, current: &SegmentRef, through: Option<Lsn>, mode: WalkMode, way: Option<&Way>,
) -> Result<(ColdImage, Vec<SegmentRef>)> {
    check_anchor(log, &current.genesis)?;
    if !current.consistent() {
        return Err(Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, "The replay segment disagrees with its genesis"));
    }
    let through = if mode == WalkMode::Recorded { Some(current.genesis.predecessor_end()) } else { through };
    let newest = newest_replay_base(store, log.database(), through).await?;
    let (image, damaged) = newest.or_older();
    let walked = walk_from(log, store, current, through, mode, image, way).await;
    match (walked, damaged) {
        (Err(error), Some(damaged)) if unanswered(&error, &damaged) => Err(root_damaged(log.database(), &damaged, &error)),
        (walked, _) => walked,
    }
}

/// Whether `error` says that nothing the walk can reach stands in for the damaged root. Any other refusal is its own.
fn unanswered(error: &Anomaly, damaged: &Anomaly) -> bool {
    recovery_step::nothing_stands_in(
        error.code == damaged.code, error.code == rtdb_writer_retention::errors::ROOT_MISSING, error.code == crate::errors::GENESIS_MISSING,
    )
}

/// A root of another fold encoder is whole, and only a build with that encoder may open the database, so its refusal stays.
fn root_damaged(database: Uuid, damaged: &Anomaly, error: &Anomaly) -> Anomaly {
    if damaged.code == rtdb_fold_persisted::errors::FOLD_ENCODER { return damaged.clone(); }
    let object = damaged.context.get("object").and_then(|object| object.as_str()).unwrap_or("unnamed");
    Anomaly::from_code(crate::errors::ROOT_DAMAGED, format!(
        "The root object {object} of {database} does not open ({damaged}), and no older root with a whole log answers for it ({error}). \
         The section \"A root object that does not open\" of dev/architecture/writer.md says what to do",
    )).with_context("object", object.to_owned().into())
}

fn undescribed_predecessor() -> Anomaly {
    Anomaly::from_code(crate::errors::GENESIS_MISSING, "A segment's predecessor has no readable genesis")
}

fn walk_step(segment: &SegmentRef, newest: Option<&ColdImage>, through: Option<Lsn>) -> Step {
    let end = segment.genesis.predecessor_end();
    let predecessor = &segment.genesis.predecessor;
    let other = recovery_step::known_other(newest.and_then(|image| names(predecessor, image)));
    let link = match predecessor {
        Predecessor::Segment { .. } => Link::Segment,
        Predecessor::Checkpoint(cp) => Link::Parked(cp.through.0),
        Predecessor::Empty { .. } => Link::Birth,
    };
    step::next(end.0, newest.map(|image| image.through.0), link, through.map(|limit| limit.0), other)
}

fn missing_walk_root() -> Anomaly {
    Anomaly::from_code(rtdb_writer_retention::errors::ROOT_MISSING, "The root a genesis continues has no root object")
}

async fn read_walk_root(log: &DatabaseLog, store: &UnitStore, cp: &Checkpoint, listed: Option<u64>, end: Lsn) -> Result<ColdImage> {
    match object_at(store, log.database(), cp.through, RootNamed::Cut(&checkpoint_cut(cp))).await {
        Ok(image) => Ok(image),
        Err(error) if recovery_step::parked_root_missing(listed, end.0, error.has_detail(public::MISSING_OBJECT)) => {
            Err(missing_walk_root())
        }
        Err(error) => Err(error),
    }
}

async fn walk_older(
    log: &DatabaseLog, segment: &SegmentRef, way: Option<&Way>, tail: &mut FencedTail<SegmentRef>,
) -> Result<SegmentRef> {
    let predecessor = &segment.genesis.predecessor;
    let seen = match predecessor {
        Predecessor::Segment { id, .. } => way.and_then(|way| way.segment(*id)),
        Predecessor::Checkpoint(_) | Predecessor::Empty { .. } => None,
    };
    let older = match seen {
        Some(older) => older.clone(),
        None => match log.segments().as_ref().predecessor(segment).await {
            Ok(Some(older)) => older,
            Ok(None) => return Err(undescribed_predecessor()),
            Err(error) => {
                let failed = unheld(&error) == Unheld::Failed;
                return Err(recovery_w41_step::walk_refusal(failed, log_anomaly(error), undescribed_predecessor()));
            }
        },
    };
    let end = check_predecessor(log, segment, &older)?;
    extend_tail(tail, &older, end)?;
    Ok(older)
}

fn require_walk_root(log: &DatabaseLog, segment: &SegmentRef, image: &ColdImage, through: Option<Lsn>) -> Result<()> {
    let predecessor = &segment.genesis.predecessor;
    if let Predecessor::Checkpoint(cp) = predecessor {
        let evidence = match cp.evidence {
            logkeeper_contract::CheckpointEvidence::Sealed { .. } => Some(cp.verify_evidence(log.verifier.as_ref()).is_ok()),
            logkeeper_contract::CheckpointEvidence::Committed { .. } => None,
        };
        if !recovery_step::wake_evidence(evidence) {
            return Err(Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, rtdb_log::unverified("The wake checkpoint failed verification")));
        }
    }
    check_replay_base(log, image)?;
    let owner = image.basis.own_checkpoint().map(|cp| (cp.genesis().id(), cp.through));
    if !admits_replay(segment.id, segment.genesis.base, segment.genesis.last_allowed, image.through, owner) {
        // A successor can publish between the head read and an unbounded listing.
        if recovery_step::overtaken(through.is_some(), owner.map(|(id, at)| (id == segment.id, at.0)), image.through.0) {
            return Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "Another segment published beyond the observed replay head"));
        }
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The replay image skips positions outside its segment"));
    }
    check_fenced_image(log, &segment.genesis, image)?;
    if recovery_step::known_other(names(predecessor, image)) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The root object is not the root the genesis continues"));
    }
    Ok(())
}

/// Walks down from `current` to `newest`, the newest root that a replay can start from. Each step proves that the log
/// below the walked segments joins them, so an older root answers for a newer one only where no record between is gone.
async fn walk_from(
    log: &DatabaseLog, store: &UnitStore, current: &SegmentRef, through: Option<Lsn>, mode: WalkMode, newest: Option<ColdImage>,
    way: Option<&Way>,
) -> Result<(ColdImage, Vec<SegmentRef>)> {
    let mut tail = FencedTail::below(current.genesis.base.0);
    let mut segment = current.clone();
    let root = loop {
        let next = walk_step(&segment, newest.as_ref(), through);
        // A database's birth root carries its window, so only its root object, written before its first append, can stand
        // for it.
        let parked;
        let image = match (next, &newest, &segment.genesis.predecessor) {
            (Step::Open, Some(image), _) => image,
            (Step::ReadParked, _, Predecessor::Checkpoint(cp)) => {
                parked = read_walk_root(log, store, cp, newest.as_ref().map(|root| root.through.0), segment.genesis.predecessor_end()).await?;
                &parked
            }
            (Step::WalkOlder, ..) => {
                segment = walk_older(log, &segment, way, &mut tail).await?;
                continue;
            }
            (Step::Open | Step::ReadParked | Step::Missing, ..) => return Err(missing_walk_root()),
        };
        require_walk_root(log, &segment, image, through)?;
        if recovery_step::sweeps_covered(mode) {
            walk_covered_predecessors(log, store, &segment, Some(&mut tail)).await?;
        }
        break image.clone();
    };
    let through = root.through;
    tail.opened(root, through.0).ok_or_else(|| {
        Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The replay image ends below the walked segments")
    })
}

/// Walks covered predecessors below `anchor` (both `Predecessor::Segment` chains and same-database
/// `Predecessor::Checkpoint` links), collecting contiguous live predecessors into `tail` when
/// supplied and durably recording non-live, out-of-order, unresolved, or untiled purged-barrier
/// obligations in `CollectionRecords` without calling `segment_keys.list()` or blocking
/// covered-root service.
///
/// Returns `Ok(true)` if any predecessor below `anchor` is unretired or terminates at an untiled
/// purged barrier.
pub(crate) async fn walk_covered_predecessors(
    log: &DatabaseLog,
    store: &UnitStore,
    anchor: &SegmentRef,
    tail: Option<&mut FencedTail<SegmentRef>>,
) -> Result<bool> {
    let joins = tail.is_some();
    let port = OlderPort { log, store, records: CollectionRecords::new(store), tail, above: anchor.clone(), older: None, row: None };
    let Ok((end, _)) = drive(lent(older_run::begin(joins), port), |(ask, mut port)| async move {
        let told = port.answer(ask).await.unwrap_or_else(older_run::Told::Failed);
        Ok::<_, Infallible>((told, port))
    }).await;
    end.map_err(|refusal| match refusal {
        older_run::Refusal::Failed(error) => error,
        older_run::Refusal::Endless | older_run::Refusal::Stray => lost_walk(),
    })
}

fn lost_walk() -> Anomaly {
    Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, "The walk over the older segments lost its place")
}

/// The drop of a segment that the walk met.
#[derive(Clone, Copy)]
struct OlderRow {
    id: logkeeper_contract::SegmentId,
    extent: SegmentExtent,
    /// Its key is destroyed for good.
    gone: bool,
}

/// The segment that the link of another one names, and what was asked of its key.
struct Beneath {
    id: SegmentId,
    base: Lsn,
    end: Lsn,
    probe: SegmentRetirementProbe,
    /// The segment above continues it, with no root between.
    direct: bool,
}

/// The calls of [`older_run`].
struct OlderPort<'r> {
    log: &'r DatabaseLog,
    store: &'r UnitStore,
    records: CollectionRecords<'r>,
    tail: Option<&'r mut FencedTail<SegmentRef>>,
    above: SegmentRef,
    /// The segment below `above`, if somebody describes it.
    older: Option<SegmentRef>,
    row: Option<OlderRow>,
}

impl OlderPort<'_> {
    /// The link names the segment, and its end by the fence of the one above. `None` where the database begins above.
    async fn beneath(&mut self) -> Result<Option<Beneath>> {
        let Self { log, store, .. } = *self;
        let (id, base, end, probe, direct) = match &self.above.genesis.predecessor {
            Predecessor::Segment { id, base, end, .. } =>
                (*id, *base, *end, log.probe_predecessor_retirement(&self.above).await, true),
            Predecessor::Checkpoint(checkpoint) if rtdb_log::log_address::names(&checkpoint.log_ref, &log.db) => {
                let header = checkpoint.genesis();
                let root = proven_unless_replaced(&StoredRoots(store), checkpoint).await.map_err(log_anomaly)?;
                (header.id(), header.base, checkpoint.through, log.probe_parked_retirement(checkpoint, root.as_ref()).await, false)
            }
            _ => return Ok(None),
        };
        let probe = probe.map_err(log_anomaly)?.ok_or_else(lost_walk)?;
        Ok(Some(Beneath { id, base, end, probe, direct }))
    }

    /// The segment where somebody describes it, whether its key is gone, and what the walk is told.
    fn found(probe: SegmentRetirementProbe, direct: bool) -> (Option<SegmentRef>, bool, older_run::Found) {
        use older_run::Found;

        match probe {
            SegmentRetirementProbe::Tombstoned { opened } => {
                let described = opened.is_some();
                (opened, true, Found::Gone { described })
            }
            SegmentRetirementProbe::Undropped { segment, key } =>
                (Some(segment), false, Found::Stands { readable: direct && matches!(key, SegmentKeyState::Live) }),
            SegmentRetirementProbe::Unresolved { .. } => (None, false, Found::Unclear),
        }
    }

    async fn below(&mut self) -> Result<older_run::Found> {
        if let Some(older) = self.older.take() { self.above = older; }
        let Some(Beneath { id, base, end, probe, direct }) = self.beneath().await? else {
            return Ok(older_run::Found::Beginning);
        };
        let (older, gone, found) = Self::found(probe, direct);
        let log = self.log;
        self.row = Some(match &older {
            Some(older) => {
                check_predecessor(log, &self.above, older)?;
                OlderRow { id: older.id, extent: SegmentExtent::fenced(&older.genesis, end), gone }
            }
            None => OlderRow { id, extent: SegmentExtent { base: base.0, end: end.0, begins_log: false, predecessor: None }, gone },
        });
        self.older = older;
        Ok(found)
    }

    async fn answer(&mut self, ask: older_run::Ask) -> Result<older_run::Told<Anomaly>> {
        use older_run::{Ask, Told};

        if let Ask::Below { .. } = ask { return Ok(Told::Found(self.below().await?)); }
        let OlderRow { id, extent, gone } = self.row.ok_or_else(lost_walk)?;
        let database = self.log.database();
        match ask {
            Ask::Below { .. } => return Err(lost_walk()),
            Ask::Keep { .. } => {
                let (Some(tail), Some(older)) = (self.tail.as_deref_mut(), &self.older) else { return Err(lost_walk()) };
                extend_tail(tail, older, Lsn(extent.end))?;
            }
            Ask::Owe { .. } => {
                self.records.record_outstanding_segment_drop(database, Uuid::from_u128(id.0), extent).await?;
                if gone { self.settle(id, extent).await; }
            }
            Ask::Tiled { .. } => return self.tiled(id, extent).await.map(Told::Tiled),
        }
        Ok(Told::Done)
    }

    /// Settles the record of a segment whose key is gone. The record stays outstanding where this fails.
    async fn settle(&mut self, id: SegmentId, extent: SegmentExtent) {
        let _ = self.records.settle_observed_tombstone(self.log, id, extent).await;
    }

    async fn tiled(&mut self, id: SegmentId, extent: SegmentExtent) -> Result<bool> {
        let retirements = self.records.segment_retirements(self.log.database()).await?;
        Ok(rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
            &retirements, Uuid::from_u128(id.0), extent.base, extent.end,
        ))
    }
}

/// A writer withdrawn from its database, with the capability to write its segment: what
/// its self-seal consumes.
pub struct Withdrawn {
    pub log: DatabaseLog,
    pub writer: Box<dyn Writer>,
}

/// A failed self-seal. A returned capability is withheld if the reseal observed a moved head.
/// The new seat must still establish its authority before serving.
pub struct ResealRefused {
    pub anomaly: Anomaly,
    pub withdrawn: Option<Withdrawn>,
}

impl From<Anomaly> for ResealRefused {
    fn from(anomaly: Anomaly) -> Self { Self { anomaly, withdrawn: None } }
}

impl Withdrawn {
    /// The writer's self-seal (SPEC r4 Q1(a)): seals its segment onto fresh members and a fresh key through the
    /// capability, handing over the checkpoint of the newest root published in that segment, which is read back first, and
    /// returns the `Won` a fresh database opens with.
    pub async fn reseal(self, store: &UnitStore) -> std::result::Result<Won, ResealRefused> {
        let handover = match newest_rooted(store, self.log.database(), self.writer.segment().id).await {
            Ok(handover) => handover,
            Err(anomaly) => return Err(ResealRefused { anomaly, withdrawn: Some(self) }),
        };
        let Withdrawn { log, writer } = self;
        let writer = match log.reseal(writer, handover).await {
            Ok(writer) => writer,
            Err(failed) => {
                // No fence sent by this call says nothing about a rival's successful seal.
                // Keep HeadMoved distinct from an annex-only retry exhausted as Busy.
                let withdrawn = match failed.error.definite() {
                    Some(Refusal::HeadMoved { .. }) => None,
                    _ => failed.writer.map(|writer| Withdrawn { log, writer }),
                };
                return Err(ResealRefused { anomaly: write_anomaly(failed.error), withdrawn });
            }
        };
        let won = writer.installed_head().clone();
        Ok(Won::failover(log, writer, store, won).await?)
    }
}

/// Whether the root `predecessor` wakes from is `image`: `None` when it names no root at `image`'s position. Only a birth
/// image stands for a birth, by the digest that the head took for it.
pub(crate) fn names(predecessor: &Predecessor, image: &ColdImage) -> Option<bool> {
    match predecessor {
        Predecessor::Empty { opaque_root_digest } => recovery_step::birth_named(
            image.through.0, root_digest(&image.root) == *opaque_root_digest, matches!(image.basis, RootBasis::Empty | RootBasis::Fork { .. }),
        ),
        Predecessor::Checkpoint(checkpoint) if recovery_step::names_position(checkpoint.through.0, image.through.0) => {
            Some(recovery_step::checkpoint_named(
                checkpoint_cut(checkpoint) == image.cut(), image.basis.own_checkpoint().map(|cp| checkpoint_cut(cp) == checkpoint_cut(checkpoint)),
            ))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use logkeeper_contract::{Head, HeadVersion, Lsn, Next, NodeId, Record, Sealed, Versioned, Writer as LogWriter};
    use logkeeper_testkit::MemoryLog;
    use rtdb_log::{CellLimits, DatabaseLog, PoolLog};
    use uuid::Uuid;

    use super::*;

    async fn wake_as(log: &DatabaseLog, expected: HeadVersion) -> (Versioned<Head>, Box<dyn LogWriter>) {
        match log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.log_ref(), expected, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap() {
            Sealed::Hot { head, writer } => (head, writer),
            Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
        }
    }

    #[test]
    fn a_root_of_another_encoder_is_not_reported_as_damaged() {
        let error = Anomaly::from_code(rtdb_writer_retention::errors::ROOT_MISSING, "no older root");
        for (code, reported) in [
            (rtdb_fold_persisted::errors::FOLD_ENCODER, rtdb_fold_persisted::errors::FOLD_ENCODER),
            (rtdb_fold_persisted::errors::ROOT_MALFORMED, crate::errors::ROOT_DAMAGED),
        ] {
            assert_eq!(root_damaged(Uuid::from_u128(1), &Anomaly::from_code(code, "refused"), &error).code, reported);
        }
    }

    #[tokio::test]
    async fn fold_recovery_refuses_a_continuation_without_a_quorum_fence() {
        let db = Uuid::from_u128(1);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = rtdb_log::memory::named("test", "pool");
        let handle = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), rtdb_log::log_address::cluster(&scope.cell), rtdb_log::log_address::group_id(&scope.pool),
        ));
        let log = PoolLog::over(rtdb_effects::system::monotonic(), handle, world.lock().unwrap().segment_keys(), verifier, CellLimits::TEST_DEFAULT, scope).database(db);
        let store = rtdb_unit_store::memory::writer();
        let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
        let created = log.create(birth.root.clone()).await.unwrap();
        let (previous, writer) = wake_as(&log, created.version).await;
        writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"record"), [0; 32])]).unwrap().await.unwrap();
        let prior = previous.value.segment().unwrap();
        let (next, _writer) = wake_as(&log, previous.version).await;
        let successor = next.value.segment().unwrap();

        let (root, tail) = walk(&log, store.as_ref(), &successor).await.unwrap();
        assert_eq!(root, birth);
        assert_eq!(tail, vec![prior.clone()]);

        let mut malformed = successor.clone();
        malformed.genesis.base = Lsn(0);
        assert_eq!(walk_recorded(&log, store.as_ref(), &malformed).await.unwrap_err().code, crate::errors::PREDECESSOR_UNSIGNED);
        let mut swapped = successor.clone();
        swapped.id = prior.id;
        assert_eq!(walk_for_read(&log, store.as_ref(), &swapped).await.unwrap_err().code, crate::errors::PREDECESSOR_UNSIGNED);

        let mut forged = successor.genesis.clone();
        let Predecessor::Segment { seal: Some(tip), .. } = &mut forged.predecessor else { unreachable!() };
        tip.signature.0[0] ^= 1;
        assert_eq!(check_boundary_image(&log, &forged, &birth).unwrap_err().code, crate::errors::PREDECESSOR_UNSIGNED);

        let mut genesis = successor.genesis;
        let Predecessor::Segment { fence, end, chain, .. } = &mut genesis.predecessor else { unreachable!() };
        fence.replies.truncate(1);
        assert_eq!(fence.check(&prior, log.verifier.now()), Ok((*end, *chain, false)));
        let refused = walk(&log, store.as_ref(), &SegmentRef::new(genesis)).await.unwrap_err();
        assert_eq!(refused.code.name, "rtdb/predecessor-unsigned");
    }

    #[tokio::test]
    async fn fold_recovery_reports_missing_predecessor_as_genesis_missing_and_propagates_outage() {
        use logkeeper_testkit::{FaultLog, LogCall};

        let db = Uuid::from_u128(2);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = rtdb_log::memory::named("test", "pool");
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), rtdb_log::log_address::cluster(&scope.cell), rtdb_log::log_address::group_id(&scope.pool),
        );
        let faults = Arc::new(FaultLog::new(inner));
        let log = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::clone(&faults), world.lock().unwrap().segment_keys(), verifier, CellLimits::TEST_DEFAULT, scope,
        ).database(db);
        let store = rtdb_unit_store::memory::writer();
        let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
        let created = log.create(birth.root.clone()).await.unwrap();
        let (previous, writer) = wake_as(&log, created.version).await;
        writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"record"), [0; 32])]).unwrap().await.unwrap();
        let (next, _writer) = wake_as(&log, previous.version).await;
        let successor = next.value.segment().unwrap();

        // Missing required predecessor genesis -> GENESIS_MISSING (never UNKNOWN_DATABASE).
        faults.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::NotFound));
        let missing = walk(&log, store.as_ref(), &successor).await.unwrap_err();
        assert_eq!(missing.code, crate::errors::GENESIS_MISSING);

        // Punctured required predecessor genesis -> GENESIS_MISSING.
        faults.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::Punctured));
        let punctured = walk(&log, store.as_ref(), &successor).await.unwrap_err();
        assert_eq!(punctured.code, crate::errors::GENESIS_MISSING);

        // Unreachable required predecessor -> LOG_UNAVAILABLE (retryable).
        faults.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::Unreachable));
        let unreachable = walk(&log, store.as_ref(), &successor).await.unwrap_err();
        assert_eq!(unreachable.code, rtdb_log::errors::LOG_UNAVAILABLE);
    }

    #[tokio::test]
    async fn below_root_retirement_records_outstanding_work_on_missing_genesis_outage_missing_key_and_out_of_order_drop() {
        use logkeeper_contract::{SegmentKeyObservationError, SegmentKeyRetirement};
        use logkeeper_testkit::{FaultLog, LogCall};
        use rtdb_reclaim_ledger::collection::SegmentRetirementState;

        let db = Uuid::from_u128(3);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = rtdb_log::memory::named("test", "pool");
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), rtdb_log::log_address::cluster(&scope.cell), rtdb_log::log_address::group_id(&scope.pool),
        );
        let faults = Arc::new(FaultLog::new(inner));
        let keys = world.lock().unwrap().segment_keys();
        let log = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::clone(&faults), keys.clone(), verifier, CellLimits::TEST_DEFAULT, scope,
        ).database(db);
        let store = rtdb_unit_store::memory::writer();
        let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
        let created = log.create(birth.root.clone()).await.unwrap();
        // Empty segments so `birth.through == Lsn(0)` covers every predecessor (`predecessor_end == Lsn(0)`).
        let (first, _w1) = wake_as(&log, created.version).await;
        let s1 = first.value.segment().unwrap();
        let (second, _w2) = wake_as(&log, first.version).await;
        let s2 = second.value.segment().unwrap();
        let (third, _w3) = wake_as(&log, second.version).await;
        let s3 = third.value.segment().unwrap();

        let records = CollectionRecords::new(store.as_ref());
        // H1 (F13-P7-8): K_{S1} still Live while predecessor returns NotFound -> does not silently
        // break; records durable Pending retirement work and lets covered-root recovery succeed.
        faults.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::NotFound));
        let (root, tail) = walk(&log, store.as_ref(), &s2).await.unwrap();
        assert_eq!(root, birth);
        assert!(tail.is_empty());
        let pending = records.outstanding_segment_drops(db).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, Uuid::from_u128(s1.id.0));
        assert_eq!(pending[0].1.state, SegmentRetirementState::Pending);

        // H4 (Inaccessible key home below covering root): walk does not block covered-root recovery,
        // keeps tail empty so open_writer does not fail reading S1, and records Pending work.
        let store_inaccessible = rtdb_unit_store::memory::writer();
        rtdb_fold_persisted::durable_roots::put_birth_root(store_inaccessible.as_ref(), db, &birth, None).await.unwrap();
        keys.set_observe_override(log.log_ref().log, s1.id, Some(Err(SegmentKeyObservationError::Unavailable("key home down".into()))));
        let (root, tail) = walk(&log, store_inaccessible.as_ref(), &s2).await.unwrap();
        assert_eq!(root, birth);
        assert!(tail.is_empty());
        let pending = CollectionRecords::new(store_inaccessible.as_ref()).outstanding_segment_drops(db).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, Uuid::from_u128(s1.id.0));

        // H5 (Missing key = NotFound, never Tombstoned): records Pending work instead of treating absent as retired.
        let store_missing = rtdb_unit_store::memory::writer();
        rtdb_fold_persisted::durable_roots::put_birth_root(store_missing.as_ref(), db, &birth, None).await.unwrap();
        keys.set_observe_override(log.log_ref().log, s1.id, Some(Ok(SegmentKeyRetirement::Absent)));
        let (root, tail) = walk(&log, store_missing.as_ref(), &s2).await.unwrap();
        assert_eq!(root, birth);
        assert!(tail.is_empty());
        let pending = CollectionRecords::new(store_missing.as_ref()).outstanding_segment_drops(db).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, Uuid::from_u128(s1.id.0));

        keys.set_observe_override(log.log_ref().log, s1.id, None);

        // H3 (Out-of-order drop, C15-11(a)): K_{S2} tombstoned while S2's genesis is still readable
        // and K_{S1} is still Live -> walks past S2, keeps tail empty/contiguous, records S1 Pending.
        let store_ooo = rtdb_unit_store::memory::writer();
        rtdb_fold_persisted::durable_roots::put_birth_root(store_ooo.as_ref(), db, &birth, None).await.unwrap();
        logkeeper_contract::SegmentKeys::delete(keys.as_ref(), &logkeeper_testkit::dead_key(&log.log_ref(), s2.id)).await.unwrap();
        let (root, tail) = walk(&log, store_ooo.as_ref(), &s3).await.unwrap();
        assert_eq!(root, birth);
        assert!(tail.is_empty());
        let pending = CollectionRecords::new(store_ooo.as_ref()).outstanding_segment_drops(db).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, Uuid::from_u128(s1.id.0));
        assert!(pending[0].1.extent.begins_log);
    }

    #[tokio::test]
    async fn walk_through_handles_purged_barrier_moved_pool_and_unsettled_tombstone_without_listing_or_blocking() {
        use logkeeper_contract::SegmentKeys as _;
        use logkeeper_testkit::{CountingSegmentKeys, FaultLog, LogCall};
        use rtdb_reclaim_ledger::collection::SegmentRetirementState;

        let db = Uuid::from_u128(4);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let mem_keys = world.lock().unwrap().segment_keys();
        let counted_keys = CountingSegmentKeys::new(Arc::clone(&mem_keys) as Arc<dyn logkeeper_contract::SegmentKeys>);
        let scope_p = rtdb_log::memory::named("test", "pool-p");
        let scope_q = rtdb_log::memory::named("test", "pool-q");
        let handle_p = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), rtdb_log::log_address::cluster(&scope_p.cell), rtdb_log::log_address::group_id(&scope_p.pool),
        ));
        let inner_q = MemoryLog::handle(
            &world, [2; 32], NodeId(2), rtdb_log::log_address::cluster(&scope_q.cell), rtdb_log::log_address::group_id(&scope_q.pool),
        );
        let faults_q = Arc::new(FaultLog::new(inner_q));
        let log_p = PoolLog::over(
            rtdb_effects::system::monotonic(),
            handle_p, Arc::clone(&counted_keys) as Arc<dyn logkeeper_contract::SegmentKeys>, verifier.clone(),
            CellLimits::TEST_DEFAULT, scope_p,
        ).database(db);
        let log_q = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::clone(&faults_q), Arc::clone(&counted_keys) as Arc<dyn logkeeper_contract::SegmentKeys>, verifier,
            CellLimits::TEST_DEFAULT, scope_q,
        ).database(db);

        let store = rtdb_unit_store::memory::writer();
        let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
        let created = log_p.create(birth.root.clone()).await.unwrap();
        // S1 in pool-p, then live move to S2 in pool-q, then S3 in pool-q.
        let (first, _w1) = wake_as(&log_p, created.version).await;
        let s1 = first.value.segment().unwrap();
        let Sealed::Hot { head: second, writer: _w2 } = log_q.heads().seal(
            logkeeper_contract::SealEnvelope::new(&log_q.log_ref(), first.version, Next::Move { to: rtdb_log::log_address::group_id(&log_q.db.pool) }),
        ).await.unwrap() else { unreachable!() };
        let s2 = second.value.segment().unwrap();
        let (third, _w3) = wake_as(&log_q, second.version).await;
        let s3 = third.value.segment().unwrap();

        let (root, retained) = walk(&log_q, store.as_ref(), &s3).await.unwrap();
        assert_eq!(root, birth);
        assert_eq!(retained, vec![s1.clone(), s2.clone()]);
        assert_eq!(s1.genesis.base, Lsn(1));
        assert_eq!(s2.genesis.predecessor_end(), Lsn(0));
        assert_eq!(s3.genesis.base, Lsn(1));

        // 1. Moved pool with missing genesis (C12-11): S1 lives in pool-p, S2 is in pool-q;
        // missing genesis for S1 records durable Pending work without failing on pool mismatch.
        faults_q.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::NotFound));
        let (root, tail) = walk(&log_q, store.as_ref(), &s2).await.unwrap();
        assert_eq!(root, birth);
        assert!(tail.is_empty());
        let records = CollectionRecords::new(store.as_ref());
        let pending = records.outstanding_segment_drops(db).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, Uuid::from_u128(s1.id.0));
        assert_eq!(pending[0].1.state, SegmentRetirementState::Pending);

        // 2. One-region partial tombstone (`Unsettled`) on S2: never proves retirement; records S2
        // as durable Pending work across repeated recovery without blocking covered-root service.
        let store_unsettled = rtdb_unit_store::memory::writer();
        rtdb_fold_persisted::durable_roots::put_birth_root(store_unsettled.as_ref(), db, &birth, None).await.unwrap();
        mem_keys.mark_unsettled_retirement(&log_q.log_ref(), s2.id);
        for _ in 0..2 {
            faults_q.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::Punctured));
            let (root, tail) = walk(&log_q, store_unsettled.as_ref(), &s3).await.unwrap();
            assert_eq!(root, birth);
            assert!(tail.is_empty());
            let pending = CollectionRecords::new(store_unsettled.as_ref()).outstanding_segment_drops(db).await.unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].0, Uuid::from_u128(s2.id.0));
        }

        // 3. Purged barrier S2 (`Tombstoned { opened: None }`) with live S1 behind it (C12-14):
        // recovery succeeds immediately without blocking covered-root service and with zero
        // `SegmentKeys::list` calls, keeping S1's existing durable obligation intact for the writer's
        // bounded pre-barrier drop pass.
        mem_keys.delete(&logkeeper_testkit::dead_key(&log_q.log_ref(), s2.id)).await.unwrap();
        let lists_before = counted_keys.counts.get("list");
        faults_q.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::Punctured));
        let (root, tail) = walk(&log_q, store.as_ref(), &s3).await.unwrap();
        assert_eq!(root, birth);
        assert!(tail.is_empty());
        let rows = records.segment_retirements(db).await.unwrap();
        assert!(!rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
            &rows, Uuid::from_u128(s2.id.0), s2.genesis.base.0, s3.genesis.predecessor_end().0,
        ));
        assert!(mem_keys.has_live(s1.id));
        assert_eq!(counted_keys.counts.get("list"), lists_before, "recovery must not scan key home on the serving path");
        assert_eq!(counted_keys.counts.get("get"), 0, "retirement observation must not call SegmentKeys::get");
    }

    #[tokio::test]
    async fn withdrawn_reseal_keeps_a_pre_send_busy_writer_but_never_reopens_a_displaced_one() {
        use logkeeper_testkit::{FaultLog, LogCall};

        let db = Uuid::from_u128(0x10_1002);
        let world = MemoryLog::world(Duration::ZERO);
        let verifier = world.lock().unwrap().identities();
        let scope = rtdb_log::memory::named("test", "pool");
        let handle = |key, node| MemoryLog::handle(
            &world, [key; 32], NodeId(node), rtdb_log::log_address::cluster(&scope.cell), rtdb_log::log_address::group_id(&scope.pool),
        );
        let faults = Arc::new(FaultLog::new(handle(1, 1)));
        let rival = Arc::new(handle(2, 2));
        let keys = world.lock().unwrap().segment_keys();
        let log = PoolLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys.clone(),
            verifier.clone(), CellLimits::TEST_DEFAULT, scope.clone()).database(db);
        let other = PoolLog::over(rtdb_effects::system::monotonic(), rival, keys,
            verifier, CellLimits::TEST_DEFAULT, scope).database(db);
        let store = rtdb_unit_store::memory::writer();
        let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
        let created = log.create(birth.root.clone()).await.unwrap();
        let (hot, writer) = wake_as(&log, created.version).await;
        faults.inject(LogCall::Reseal, Refusal::Busy.into());
        let busy = (Withdrawn { log, writer }).reseal(store.as_ref()).await.err().unwrap();
        assert_eq!(busy.anomaly.code, rtdb_log::errors::LOG_BUSY);
        let kept = busy.withdrawn.unwrap();
        assert_eq!(kept.writer.installed_head(), &hot);

        let (replacement, _writer) = wake_as(&other, hot.version).await;
        assert_ne!(replacement.value.segment(), hot.value.segment());
        let moved = kept.reseal(store.as_ref()).await.err().unwrap();
        assert_eq!(moved.anomaly.code, rtdb_log::errors::HEAD_MOVED);
        assert!(moved.withdrawn.is_none());
    }

    #[tokio::test]
    async fn withdrawn_reseal_binds_exact_installed_head_even_when_rival_immediately_takes_over() {
        let db = Uuid::from_u128(0x10_1001);
        let world = MemoryLog::world(Duration::ZERO);
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = rtdb_log::memory::named("test", "pool");
        let handle_a = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), rtdb_log::log_address::cluster(&scope.cell), rtdb_log::log_address::group_id(&scope.pool),
        ));
        let handle_b = Arc::new(MemoryLog::handle(
            &world, [2; 32], NodeId(2), rtdb_log::log_address::cluster(&scope.cell), rtdb_log::log_address::group_id(&scope.pool),
        ));
        let log_a = PoolLog::over(rtdb_effects::system::monotonic(), handle_a, world.lock().unwrap().segment_keys(), verifier.clone(), CellLimits::TEST_DEFAULT, scope.clone()).database(db);
        let log_b = PoolLog::over(rtdb_effects::system::monotonic(), handle_b, world.lock().unwrap().segment_keys(), verifier, CellLimits::TEST_DEFAULT, scope).database(db);
        let store = rtdb_unit_store::memory::writer();
        let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
        let created = log_a.create(birth.root.clone()).await.unwrap();
        let (hot1, writer1) = wake_as(&log_a, created.version).await;
        writer1.send(Lsn(1), vec![Record::new(Bytes::from_static(b"record"), [0; 32])]).unwrap().await.unwrap();

        let won = match (Withdrawn { log: log_a.clone(), writer: writer1 }).reseal(store.as_ref()).await {
            Ok(won) => won,
            Err(refused) => panic!("expected self-seal to succeed, refused: {}", refused.anomaly),
        };
        assert_eq!(won.version, HeadVersion(hot1.version.0 + 1));
        assert_eq!(won.version, won.writer.installed_head().version);

        // A rival takes over immediately; calling Won::failover with the rival's head MUST be refused.
        let (rival_head, _rival_writer) = wake_as(&log_b, won.version).await;
        assert_ne!(rival_head.version, won.version);
        match Won::failover(log_a, won.writer, store.as_ref(), rival_head).await {
            Ok(_) => panic!("expected failover with rival head to be refused"),
            Err(refused) => assert_eq!(refused.code, rtdb_log::no_writer().code),
        }
    }
}

/// The open erases that the certified `image` names, for which its replacement will answer. Refused where the closures that the
/// replacement is born under do not hold one of them: its own files would then hold the erased rows and serve them.
pub fn answered_erases(image: &rtdb_dr_recovery::family_head::recovery::image::CertifiedImage) -> Result<Vec<rtdb_erase_ledger::carried::CarriedErase>> {
    use rtdb_erase_ledger::carried::{ImageErases, Unmasked};

    ImageErases::decode(&image.base().open_erases)?.answered(image.database(), image.closures()).map_err(|Unmasked { issuer, position }| {
        Anomaly::from_code(rtdb_dr_recovery::family_head::recovery::image::RECOVERY_ERASE_UNSEALED, format!(
            "The image names an open erase of {issuer} at version {position} that its family head does not hold, so a replacement would show the erased rows",
        ))
    })
}
