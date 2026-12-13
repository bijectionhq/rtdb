//! The D′ procedure (SHARD-v2 R60 §2 H1–H5, §6 RV2, seam S5; R60 P1 §4 "D′: u = C", P2′): the successor `D′` of a lost home of a
//! database of shards, composed on a reader of the lost database that installed its durable checkpoint's root of roots.
//!
//! 1. **The placement at the lost head (H3, G2).** The checkpoint's map, then every `Place`, `Prepare`, `Stream` and
//!    `ShardSuccession` the lost log holds past it, read through a seat that appends nothing ([`LogShardDatabases::home_reader`]).
//!    A database that neither held nor gained a placement has the N = 1 successor, and nothing else here runs.
//! 2. **The cut and the survivors (H1, H2).** [`HomeLossPlan::of`] at the checkpoint's frontier `f_H`: every owner whose stream lives
//!    in a database of its own, and every giver merged above `C`, which P2′ kept undisposed.
//! 3. **Transient seats (H2).** Each survivor's database is taken over first, which fences its orphaned writer: nothing it
//!    appended lands after this, so the stream read back is final, and no acknowledgement of it is made after the fence. An owner
//!    whose database already ended was lost too, and lowers `C` to the frontier of the root home lists for it. Then each survivor
//!    holding cells at `C`:
//!    - starts from the newest owner root listed by the lost Home's registered checkpoint or its newest registered publication;
//!    - appends a birth copy for each retained committed decision at or below `C` whose nonempty share is neither in its base root nor
//!      in its retained stream (X6, R87 X.30 Z9).
//!      A birth copy folds into the new database and settles no continuing owner obligation.
//!    - replays its own frames through `C` by fold version (CUT-T) under the map of home's checkpoint, which every `Place` at or
//!      below `C` folded (the plan refuses a `Place` between `C` and the map), and flushes to a root covering `C`.
//!      A survivor with no such frame above its base root keeps that root, which covers its fenced stream through `C`.
//! 4. **RC6, `F′` (RV2).** `C` snaps below the ties of the owners' batch times; `F′` lies above the lost head's version ceiling,
//!    read once every survivor is fenced (a ceiling raised later covers no acknowledged version: home's keepers are gone and every
//!    survivor is fenced), above every version a surviving stream holds, and above the root of roots' log position, where the
//!    successor's first frame lies.
//! 5. **The birth (H3, H4, H5).** [`successor_listings`] and [`successor_head`] at `u = C`; the head's line starts at `F′`, the
//!    interval `(C, F′)` its restore chain's first mark, and the lost database's cursor holds at or below `C` are carried. Every
//!    owner database is referenced, every database a `Prepare` created is retired, and every listing's database is named for the
//!    re-purge before `D′` serves (RE5(b)).
//!
//! Below the checkpoint (X6 complete): the lost home's log is read through its reader seat from its first retained position, not
//! from its checkpoint, and so is every survivor's own log. A decision a coordinator holds open (X9 keeps its segment until every
//! participant's copy is durable) is therefore settled wherever it lies, below a root as above it, and the global records home
//! appended in `(root, C]` (definitions, erases, restores) fold into each survivor's replay in version order; the placement
//! records among them are the checkpoint's map's already and fold from nowhere else.

use crate::HeadPlacement as _;
use crate::shard_placement::{PlacementSnapshot, ShardPlacement};
use crate::write::placement::{HeadFold, PlacementFold};
use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU32, sync::Arc};

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{catalog::ShardRoot, head::HeadState, history::{DbHead}, meta::HeadLimits};
use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
use crate::multi::registered_roots::{RegisteredHomeRoot, RegisteredOwnerRoot};
use crate::multi::xacts::cutover::floor::CutoverFloor;
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, CopyKind, Share, ShardRecord, XactOutcome};
use rtdb_history::{admission::SchemaAdmitted, frame_header::{FrameCoordinates, FrameStream}};
use rtdb_tx::transact::TransactState;
use rtdb_typed::fence::FenceRegister;
use rtdb_value::{coord::{Lsn as RootLsn, TimedCut, Version, WriterEpoch}, error::{Anomaly, Result}, schema::Schema, timestamp::Timestamp};
use rtdb_writer::{WriterCore, runtime::{ComposedSuccessor, LostHome, SuccessorOwner}};
use uuid::Uuid;

use crate::{
    CommittedFrame, Forwarded, FrameBatch, GlobalRecord, GrantAsk, Granted, HomeLog, LogShardDatabases, LoggedFrame, OwnerListing, ShardDatabases, ShardFlush, ShardPort,
    ShardWriter, StreamRound, Bound, multi::own::own_log::own_tail, multi::remote::seated::SeatedCore,
};

use super::{HomeLossPlan, Survivor, successor_head, successor_listings};

/// The placement at the lost head (SHARD-v2 R60 H3, G2): the checkpoint's map with the placement records the log holds past it
/// folded, and the databases the `Prepare` records among them created (H5).
pub(crate) struct PlacementPast {
    pub(crate) placement: ShardPlacement,
    pub(crate) prepared: Vec<(ShardId, Uuid)>,
}

impl PlacementPast {
    /// `checkpoint`'s map with every placement record of `tail`, home's frames past the checkpoint in version order, folded.
    pub(crate) fn fold(checkpoint: &ShardPlacement, tail: &[CommittedFrame]) -> Result<Self> {
        let mut placement = checkpoint.clone();
        let mut prepared = Vec::new();
        for frame in tail {
            let Record::Shard(record) = &frame.record else { continue };
            if !matches!(record, ShardRecord::Place { .. } | ShardRecord::Prepare { .. } | ShardRecord::Stream { .. }
                | ShardRecord::ShardSuccession { .. } | ShardRecord::CutoverChecked { .. }) {
                continue;
            }
            if let ShardRecord::Prepare { shard, database, .. } = record {
                prepared.push((*shard, *database));
            }
            placement = placement.fold_record(record, frame.version.0)?;
        }
        Ok(Self { placement, prepared })
    }

    fn require_cutover_roots(
        &self, home: Uuid, home_frontier: Version, checkpoint: &ShardPlacement, listed: &[ShardRoot],
    ) -> Result<()> {
        let Some((marker, _)) = self.placement.xact_cutover() else { return Ok(()) };
        CutoverFloor::new(marker, marker)?.require_birth_roots(home, &self.placement, |shard, database| {
            if shard == ShardId::HOME {
                return Some(home_frontier);
            }
            if !checkpoint.independent_streams().any(|(owner, stream)| (owner, stream.database()) == (shard, database)) {
                return None;
            }
            listed.iter().filter(|root| root.shard == shard).map(|root| root.frontier).max()
        })
    }
}

enum SuccessorPath {
    InheritCheckpoint,
    AdmissionWithoutPrepare,
    Placed(PlacementPast),
}

impl SuccessorPath {
    fn from_history(checkpoint: &DbHead, tail: &[CommittedFrame]) -> Result<Self> {
        let past = PlacementPast::fold(checkpoint.shard_placement(), tail)?;
        if !past.placement.is_absent() || tail.iter().any(|frame| {
            matches!(&frame.record, Record::Shard(_))
        }) {
            return Ok(Self::Placed(past));
        }
        if !checkpoint.placed() {
            for frame in tail {
                if let Some(admission) = frame.sections.decode_section::<SchemaAdmitted>()?
                    && rtdb_fold_persisted::catalog::placed(admission.schemas())
                {
                    return Ok(Self::AdmissionWithoutPrepare);
                }
            }
        }
        Ok(Self::InheritCheckpoint)
    }
}

/// Reads home's original evidence from the archive or its recorded prefix, without a fresh quorum round.
struct LossCertificateFrames<'a> {
    databases: &'a LogShardDatabases,
    home_through: Lsn,
}

#[async_trait::async_trait]
impl crate::CertificateFrames for LossCertificateFrames<'_> {
    async fn certificate_frame(
        &self, database: uuid::Uuid, shard: ShardId, from: Version, through: Version, judge: Option<[u8; 32]>,
    ) -> Result<Option<rtdb_history::certificate::SealedFrame>> {
        if shard == ShardId::HOME {
            self.databases.archived_home_certificate_frame(self.home_through, from, through, judge).await
        } else {
            crate::CertificateFrames::certificate_frame(self.databases, database, shard, from, through, judge).await
        }
    }
}

/// Composes `D′` for `lost` on `core`, the reader that installed the lost checkpoint's root of roots (the module's steps 1–5).
/// Returns `None` where the lost database never placed a cell.
pub(crate) async fn compose(core: &mut WriterCore, lost: LostHome) -> Result<Option<ComposedSuccessor>> {
    if core.is_sharded() {
        return Err(Anomaly::from_code(rtdb_writer::errors::RESTORE_AWAKE,
            "A declared-loss successor continues a home that runs nowhere; this writer runs the database's shards"));
    }
    let opening = core.state().transactions.head().clone();
    let lost_database = lost.log.database();
    let store = Arc::clone(core.unit_store());
    let databases = Arc::new(LogShardDatabases::over_reader(core, lost.log.clone())?);
    // 1. The placement at the lost head: the checkpoint's, then the log's past it. A tail that cannot be read proves nothing, and
    //    refuses with the read's own error.
    let (home_through, prefix) = databases.retained_home().await?;
    let retained = prefix.iter().filter(|(_, frame)| frame.coordinates.stream == FrameStream::Home)
        .map(|(lsn, frame)| Ok(CommittedFrame {
            version: frame.version(*lsn)?, lsn: *lsn, record: frame.record.clone(), sections: frame.sections.clone(),
        })).collect::<Result<Vec<_>>>()?;
    let tail: Vec<CommittedFrame> = retained.iter().filter(|frame| frame.version > lost.frontier).cloned().collect();
    let past = match SuccessorPath::from_history(&opening.meta, &tail)? {
        SuccessorPath::InheritCheckpoint => return Ok(None),
        SuccessorPath::AdmissionWithoutPrepare => return Ok(None),
        SuccessorPath::Placed(past) => past,
    };
    let registered = RegisteredRetainedRoot::require(store.as_ref(), lost_database, Lsn(lost.at), lost.root).await?;
    let checkpoint = RegisteredHomeRoot::open(opening.catalog(), registered).await?;
    let home = checkpoint.head(&opening)?;
    let newest = match RegisteredRetainedRoot::newest_published(store.as_ref(), lost_database).await? {
        Some(root) if root.identity() != registered.identity() => {
            let (at, digest) = root.identity();
            rtdb_unit_store::crypt::lineage::root_edge(store.as_ref(), lost_database, lost.child, at.0, digest).await?;
            Some(RegisteredHomeRoot::open(home.catalog(), root).await?)
        }
        _ => None,
    };
    let checkpoint_map = home.meta.shard_placement().clone();
    let listed: Vec<ShardRoot> = checkpoint.catalog().shard_roots().to_vec();
    past.require_cutover_roots(lost_database, lost.frontier, &checkpoint_map, &listed)?;
    // 2, 3. The survivors at the bound, each fenced before anything of it is read (H2). An owner whose database ended was lost
    //    with home: its listed root's frontier bounds the cut.
    let mut lost_owners: BTreeMap<ShardId, Version> = BTreeMap::new();
    let bound = HomeLossPlan::of(&past.placement, &listed, lost.frontier, &lost_owners, &past.prepared, Ok)?;
    let mut seats = Vec::with_capacity(bound.survivors.len());
    for survivor in &bound.survivors {
        match databases.take_over(survivor.database).await {
            Ok(log) => seats.push(TransientSeat { survivor: *survivor, log, base: None, coordinated: Vec::new() }),
            Err(error) if error.code == rtdb_log::errors::DATABASE_ENDED => {
                let frontier = listed.iter().filter(|root| root.shard == survivor.shard).map(|root| root.frontier).max()
                    .ok_or_else(|| unflushed(survivor.shard))?;
                lost_owners.insert(survivor.shard, frontier);
            }
            Err(error) => return Err(error),
        }
    }
    let bound = HomeLossPlan::of(&past.placement, &listed, lost.frontier, &lost_owners, &past.prepared, Ok)?;
    // Each fenced stream, read back whole: final, since the takeover fenced every earlier seat.
    //    The stream is read from its first retained position: the frames above its base root replay, and every one, below the root
    //    too, may be a decision it coordinated that a participant's copy is still owed (X9 keeps it).
    for seat in &mut seats {
        let retained_floor = databases.retained_floor(seat.survivor.database).await?;
        seat.base = base_root(&checkpoint, newest.as_ref(), &seat.survivor, retained_floor)?;
        if let Some((marker, _)) = past.placement.xact_cutover() {
            CutoverFloor::require_birth_base(marker, seat.base.as_ref().map(|base| base.root().frontier))?;
        }
        seat.coordinated = own_tail(seat.log.as_ref(), seat.survivor.shard, Version(0), Version(u64::MAX)).await?;
    }
    // X6: each coordinator's retained stream whole, home's included, below its checkpoint as above it.
    let coordinators: Vec<CommittedFrame> = seats.iter().flat_map(|seat| seat.coordinated.iter().cloned()).chain(retained.iter().cloned()).collect();
    let globals = replayed_globals(&retained, bound.cut);
    let home_epoch = WriterEpoch(lost.log.head().await.map_err(rtdb_log::log_anomaly)?.version.0);
    let factory = core.seated_factory();
    let buffers = core.buffers();
    let mut roots: Vec<SuccessorOwner> = Vec::new();
    let mut heads: Vec<(ShardId, HeadState)> = vec![(ShardId::HOME, home.clone())];
    let root_at = RootLsn(lost.at);
    let mut highest = lost.frontier;
    let mut surviving_fences = Vec::new();
    for seat in &mut seats {
        let shard = seat.survivor.shard;
        // The base root holds every copy at or below its frontier (X5).
        let rooted = seat.base.as_ref().map_or(Version(0), |root| root.root().frontier);
        let owed = owed_copies(shard, rooted, bound.cut, &seat.coordinated, &coordinators);
        let epoch = checkpoint_map.epoch(shard).or(seat.survivor.epoch).unwrap_or(0);
        seat.append_birth_copies(epoch, home_epoch, &owed).await?;
        highest = highest.max(seat.coordinated.iter().map(|frame| frame.version).filter(|version| *version > rooted).max().unwrap_or(Version(0)));
        if !bound.placed.contains_key(&shard) {
            // No row listing at C. The survivor's head root can still hold fence evidence (R84 RC7).
            if let Some(base) = &seat.base {
                let head = base.head(&home).await?;
                surviving_fences.push(head.meta.fence_floors().clone());
            }
            continue;
        }
        let base = seat.base.as_ref().ok_or_else(crate::multi::registered_roots::retired)?;
        let (root, head) = seat.flush_to(&factory, &home, base, &globals, epoch, home_epoch, bound.cut).await?;
        heads.push((shard, head.clone()));
        roots.push(SuccessorOwner { database: seat.survivor.database, root, head });
    }
    // A lost owner's listing is the root home's checkpoint lists for it, at its `f_s`.
    for (shard, _) in &lost_owners {
        if let Some((database, root)) = listed_root(&checkpoint_map, &listed, *shard) {
            let head = checkpoint.owner(&root)?.head(&home).await?;
            heads.push((*shard, head.clone()));
            roots.push(SuccessorOwner { database, root, head });
        }
    }
    // 4. RC6 over the owners' batch times, then `F′` above the ceiling, every surviving stream and the root of roots' position.
    let snapped = crate::multi::sharded::restore::snap_ties(&heads, &buffers, bound.cut).await?;
    let plan = HomeLossPlan::of(&past.placement, &listed, lost.frontier, &lost_owners, &past.prepared, |_| Ok(snapped))?;
    let cut = plan.cut;
    home.meta.check_birth_version(cut)?;
    let parent_floor = rtdb_writer::flush::history_floor_in_force(&lost.log).await?;
    registered.check_fork_floor(store.as_ref(), cut, Version(parent_floor)).await?;
    let time = crate::multi::sharded::restore::line_time(&heads, &buffers, cut).await?;
    let ceiling = lost.log.version_ceiling().await.map_err(rtdb_log::write_anomaly)?;
    let first = plan.first_version(ceiling, highest, RootLsn(lost.durable.through.0))?;
    // 5. The birth at u = C. Its inherited cover is folded at the certified cut;
    // the registered cold birth joins the client contribution at F′ on the new line.
    let listings = successor_listings(&roots, &past.placement, cut)?;
    let birth_cut = TimedCut { basis: rtdb_value::coord::Cut::new(*lost_database.as_bytes(), cut.0), system_time: time };
    // D′'s cap judges every inherited file on the version line, through f_H and every surviving stream, all below F′.
    let capped = lost.frontier.max(highest);
    let limits = core.catalogs().fold_meta_limits;
    let mut head = compose_birth_at_cut(
        &home, &heads, &listings, &past.placement, birth_cut, (root_at, lost.root), capped, lost.child, limits,
    ).await?;
    let mut counter_meta = head.meta.as_ref().clone();
    for (_, source) in &heads {
        counter_meta = counter_meta.inherit_owner_counters(&source.meta, cut)?;
    }
    let meta = inherit_surviving_fences(&counter_meta, &heads, &surviving_fences)?
        .succeeding_loss(*lost_database.as_bytes())
        .with_succession(cut.0, time, first.0, root_at.0, lost.root)?
        .with_carried_holds(&home.meta, cut.0);
    head.meta = Arc::new(meta);
    let owners: BTreeSet<Uuid> = crate::birth_owner_databases(&past.placement).into_iter().chain(plan.retired.iter().copied()).collect();
    let predecessors: BTreeSet<Uuid> = std::iter::once(lost_database)
        .chain(listings.iter().filter_map(|listing| past.placement.database_at(listing.shard, cut.0)))
        .collect();
    let composed = rtdb_writer::ComposedChild { at: root_at, root: lost.root, cut: birth_cut, head, owners };
    // Seam D: the cell composes D′'s deadline state at u = C from the same listings, home's checkpoint alone listing no survivor's.
    let after_checkpoint = prefix.partition_point(|(at, _)| *at <= Lsn(root_at.0));
    let (_, judged) = crate::HomeResume::of_frames(&prefix[after_checkpoint..], home.meta.as_ref().clone())?;
    let evidence = LossCertificateFrames { databases: &databases, home_through };
    let certificate = crate::authenticate_retained_cut(&evidence, lost_database, judged.shard_placement(), cut).await?
        .map(|certificate| certificate.evidence().map_err(rtdb_history::certificate::Invalid::anomaly)).transpose()?;
    let sources = rtdb_writer::runtime::SuccessorSources { cut: birth_cut, owners: roots, certificate };
    Ok(Some(ComposedSuccessor { composed, first, retired: plan.retired, predecessors, sources }))
}

#[allow(clippy::too_many_arguments)]
async fn compose_birth_at_cut(
    home: &HeadState, heads: &[(ShardId, HeadState)], listings: &[OwnerListing], placement: &ShardPlacement,
    cut: TimedCut, (at, root): (RootLsn, [u8; 32]), capped: Version, child: Uuid, limits: HeadLimits,
) -> Result<HeadState> {
    let root_time = heads.iter().map(|(_, head)| head.cut().system_time).fold(home.cut().system_time, Timestamp::max);
    let locator = rtdb_tx::typed::placer::Locator::new(home, rtdb_tx::typed::placer::declared_place);
    let point = crate::BirthPoint {
        parent: Uuid::from_bytes(cut.basis.database_id()), at, root, cut, capped, root_time,
    };
    successor_head(home, listings, placement, &locator, point, child, limits).await
}

/// RC7: a D′ birth inherits floors from the newest surviving root images, including roots excluded from its row composition.
fn inherit_surviving_fences(
    birth: &DbHead, heads: &[(ShardId, HeadState)], other_roots: &[FenceRegister],
) -> Result<DbHead> {
    birth.with_inherited_fence_floors(heads.iter().map(|(_, head)| head.meta.fence_floors()).chain(other_roots))
}

/// Refuses where the log of `log`'s database past `after`, its birth, holds a record a database of shards appends (SHARD-v2 R60
/// H3, G2): a frame of another stream, or a shard record but a reservation event, which a database of one shard holds without a
/// placement. Its successor composes from a checkpointed root of roots, and its durable point at the birth names none:
/// [`SUCCESSOR_UNROOTED`](crate::errors::SUCCESSOR_UNROOTED), retryable once the split's root object is its durable point. A tail
/// that cannot be read proves nothing, and refuses with the read's own error.
pub(crate) async fn require_unplaced_since(core: &WriterCore, log: &rtdb_log::DatabaseLog, after: logkeeper_contract::Lsn) -> Result<()> {
    let databases = LogShardDatabases::over_reader(core, log.clone())?;
    let (_, prefix) = databases.retained_home().await?;
    check_unplaced_tail(&prefix, after)
}

fn check_unplaced_tail(prefix: &[(Lsn, LoggedFrame)], birth: Lsn) -> Result<()> {
    let tail = &prefix[prefix.partition_point(|(at, _)| *at <= birth)..];
    let placed = tail.iter().find(|(_, frame)| {
        frame.coordinates.stream != FrameStream::Home
            || matches!(&frame.record, Record::Shard(_))
    });
    match placed {
        None => Ok(()),
        Some((at, frame)) => Err(Anomaly::from_code(crate::errors::SUCCESSOR_UNROOTED, format!(
            "The lost database's log has sharding evidence at version {} past its birth, which is its durable point; its successor composes from \
             the checkpointed root of roots its split published, so declare the loss again once that root is its durable point",
            frame.version(*at)?,
        ))),
    }
}

/// One survivor's transient seat (SHARD-v2 R60 §2 H2): its database taken over, its base root and its retained stream.
struct TransientSeat {
    survivor: Survivor,
    log: Arc<dyn HomeLog>,
    /// The newest root the seat starts from ([`base_root`]).
    base: Option<RegisteredOwnerRoot>,
    /// Every retained frame of the fenced stream in log order, including birth copies.
    coordinated: Vec<CommittedFrame>,
}

impl TransientSeat {
    /// Appends only birth copies after takeover, to the fenced stream that retires.
    /// A birth copy keeps its fold version and is never reported as a holder terminal.
    async fn append_birth_copies(&mut self, epoch: u64, home_epoch: WriterEpoch, owed: &BTreeMap<Version, Share>) -> Result<()> {
        let Some((&first_version, _)) = owed.first_key_value() else {
            return Ok(());
        };
        let shard = self.survivor.shard;
        if let Some(last) = self.coordinated.last().map(|frame| frame.version) && first_version <= last {
            return Err(Anomaly::from_code(rtdb_history::errors::STREAM_MISALIGNED,
                format!("An owed copy at version {} does not follow shard {}'s last frame at {}", first_version.0, shard.0, last.0)));
        }
        let stream = NonZeroU32::new(shard.0)
            .ok_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Home's stream is never a survivor's"))?;
        let first = self.log.next();
        let mut logged = Vec::with_capacity(owed.len());
        let mut frames = Vec::with_capacity(owed.len());
        for (index, (v, share)) in owed.iter().enumerate() {
            let at = Lsn(first.0 + index as u64);
            let offset = i64::try_from(i128::from(v.0) - i128::from(at.0)).map_err(|_| Anomaly::from_code(rtdb_history::errors::STREAM_MISALIGNED,
                format!("A copy at version {} lies too far from its log position {}", v.0, at.0)))?;
            let record = Record::Shard(ShardRecord::Copy { v: v.0, kind: CopyKind::Xact { share: share.payload.clone(), sections: share.sections.clone() } });
            let coordinates = FrameCoordinates { stream: FrameStream::Shard { shard: stream, epoch, home_epoch: home_epoch.0 }, offset, ordinal: 0 };
            logged.push(LoggedFrame::record(coordinates, record.clone()));
            frames.push(CommittedFrame::record(*v, at, record));
        }
        self.log.append(logged).await?;
        self.coordinated.extend(frames);
        Ok(())
    }

    /// Flushes this survivor to a root at `cut` (H2): its frames through `cut` replayed over `base` under Home's checkpoint
    /// registers, then flushed. Only a stream with no frame above `base` folding at or below `cut` keeps `base`.
    #[allow(clippy::too_many_arguments)]
    async fn flush_to(
        &self, factory: &crate::SeatedFactory, home: &HeadState, registered: &RegisteredOwnerRoot, globals: &[GlobalRecord], epoch: u64,
        home_epoch: WriterEpoch, cut: Version,
    ) -> Result<(ShardRoot, HeadState)> {
        let base = registered.root();
        let mut head = registered.head(home).await?;
        let through = frames_through_cut(&self.coordinated, base.frontier, cut)?;
        if through.is_empty() {
            return Ok((covering(base, cut), head));
        }
        let shard = self.survivor.shard;
        head.meta = Arc::new(head.meta.with_shard_checkpoint(&home.meta));
        let durable = crate::write::receipt::placed_state(head, Arc::clone(factory.memory()));
        let parts = factory.transient_parts(shard, epoch, home_epoch, durable, base.frontier, Arc::new(TransientPort))?;
        let mut writer = ShardWriter::new(parts)?;
        writer.note_frame(base.frontier, Lsn(base.through.0));
        writer.note_rooted(base.frontier);
        let above: Vec<GlobalRecord> = globals.iter().filter(|global| global.version > base.frontier).cloned().collect();
        writer.replay_stream_bounded(&through, above, cut, Some(cut)).await?;
        writer.close_through(cut);
        let root = factory.transient_flush(home_epoch).flush(&mut writer, cut).await?;
        if root.shard != shard || root.frontier < cut {
            return Err(unflushed(shard));
        }
        let head = writer.head().flushed_image(&crate::PlacedHead)?.ok_or_else(|| unflushed(shard))?;
        Ok((root, head))
    }
}

/// CUT-T (R87 §2.4-X): select in log order, using the same decision version that `stream_record` folds a share at.
fn frames_through_cut(frames: &[CommittedFrame], rooted: Version, cut: Version) -> Result<Vec<CommittedFrame>> {
    let mut excluded = None;
    for frame in frames {
        if fold_version(frame) > cut {
            excluded.get_or_insert(frame.version);
        } else if let Some(excluded) = excluded {
            return Err(Anomaly::from_code(rtdb_history::errors::STREAM_MISALIGNED,
                format!("Frame {} folds at or below cut {} after excluded frame {}", frame.version.0, cut.0, excluded.0)));
        }
    }
    Ok(frames.iter().filter(|frame| frame.version > rooted && fold_version(frame) <= cut).cloned().collect())
}

fn fold_version(frame: &CommittedFrame) -> Version {
    match &frame.record {
        Record::Shard(record) => record.share_of().map_or(frame.version, |(v, _)| Version(v)),
        _ => frame.version,
    }
}

/// The global records of home's retained stream a survivor's transient replay folds through `cut` (SHARD-v2 R60 §2 H2): those home ships to
/// shards (definitions, erases, restores, census edits, floor raises, K-a carry folds), in version order. A shard record among them is
/// no part of this list: the placement records of `(root, C]` are the checkpoint's map's already, which every transient replay opens
/// over, and folding one twice is refused.
fn replayed_globals(retained: &[CommittedFrame], cut: Version) -> Vec<GlobalRecord> {
    retained.iter()
        .filter(|frame| frame.version <= cut && matches!(frame.record, Record::Beacon) && crate::multi::home::ships_to_shards(&frame.record, &frame.sections))
        .map(|frame| GlobalRecord { version: frame.version, record: frame.record.clone(), sections: frame.sections.clone() })
        .collect()
}

/// `base` as the root of a stream fenced with nothing above it through `cut` (SHARD-v2 R60 §2 H2): its image is the owner's state
/// at `cut`, so it covers the stream through `cut`.
fn covering(base: &ShardRoot, cut: Version) -> ShardRoot {
    ShardRoot { frontier: base.frontier.max(cut), ..base.clone() }
}

/// Use the checkpoint's owner listing if it covers the retained prefix.
/// A later registered Home listing must name the same owner database and cover that prefix.
fn base_root(
    checkpoint: &RegisteredHomeRoot, newest: Option<&RegisteredHomeRoot>, survivor: &Survivor, retained_floor: Version,
) -> Result<Option<RegisteredOwnerRoot>> {
    let checked = |home: &RegisteredHomeRoot| home.owner_in(survivor.shard, survivor.database);
    let at_checkpoint = checked(checkpoint)?;
    if at_checkpoint.as_ref().map_or(Version(0), |root| root.root().frontier) >= retained_floor {
        return Ok(at_checkpoint);
    }
    let own = newest.map(checked).transpose()?.flatten()
        .filter(|root| root.root().frontier >= retained_floor);
    own.map(Some).ok_or_else(crate::multi::registered_roots::retired)
}

/// The newest root home's checkpoint lists for `shard`, with the database its stream lies in by `map`, the checkpoint's.
fn listed_root(map: &ShardPlacement, listed: &[ShardRoot], shard: ShardId) -> Option<(Uuid, ShardRoot)> {
    let database = map.stream_of(shard).map(|stream| stream.database())
        .or_else(|| map.merged_streams().find(|(_, merged)| merged.shard() == shard).map(|(database, _)| database))?;
    listed.iter().filter(|root| root.shard == shard).max_by_key(|root| (root.frontier, root.through)).cloned().map(|root| (database, root))
}

/// A survivor is owed each nonempty committed share at or below `cut` that neither its base root nor its retained stream holds
/// (SHARD-v2 §4 X6, R60 §2 H2, R87 §2.4-X X0).
fn owed_copies(
    participant: ShardId, rooted: Version, cut: Version, own_stream: &[CommittedFrame], coordinators: &[CommittedFrame],
) -> BTreeMap<Version, Share> {
    let copied: BTreeSet<Version> = own_stream.iter().filter_map(|frame| match &frame.record {
        Record::Shard(ShardRecord::Copy { v, .. }) => Some(Version(*v)),
        _ => None,
    }).collect();
    let mut owed = BTreeMap::new();
    for frame in coordinators {
        let Record::Shard(ShardRecord::Xact { v, coordinator, outcome: XactOutcome::Commit, writes, .. }) = &frame.record else { continue };
        let v = Version(*v);
        if *coordinator == participant || v <= rooted || v > cut || copied.contains(&v) {
            continue;
        }
        if let Some(share) = writes.iter().find(|share| share.shard == participant && !share.payload.is_empty()) {
            owed.insert(v, share.clone());
        }
    }
    owed
}

fn unflushed(shard: ShardId) -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_UNFLUSHED,
        format!("Shard {} lists no root a lost home's successor can start its transient seat from", shard.0))
}

/// The port of a transient seat's writer (SHARD-v2 R60 §2 H2): the seat replays and flushes, and grants, appends and serves nothing.
struct TransientPort;

fn transient() -> Anomaly {
    crate::stale("A transient seat of a lost home's survivor grants, appends and serves nothing")
}

#[async_trait::async_trait]
impl crate::OwnerPort for TransientPort {
    async fn grant(&self, _: GrantAsk) -> Result<Granted> { Err(transient()) }
    async fn submit(&self, _: FrameBatch) -> Result<Option<Bound>> { Err(transient()) }
    async fn forwarded(&self, _: ShardId, _: Version, _: Version) -> Result<Forwarded> { Ok(Forwarded { frames: Vec::new(), globals: Vec::new() }) }
    async fn stream_round(&self, _: ShardId, _: u64, _: WriterEpoch) -> Result<StreamRound> { Err(transient()) }
}

#[async_trait::async_trait]
impl ShardPort for TransientPort {
    async fn completeness(&self, _: ShardId, _: Version) -> Result<bool> { Ok(true) }
}

#[cfg(test)]
mod tests {
    use crate::multi::sharded::ShardedCore as _;
    use super::*;

    #[test]
    fn tenure_fence_dprime_keeps_a_surviving_root_above_the_row_cut() {
        use std::num::NonZeroU64;

        use rtdb_typed::fence::{FenceId, FenceIssuer, FenceKey, FenceLineage, FenceNamespace, FenceValue, FenceWrite, LineageStamp};
        use rtdb_value::coord::DatabaseId;

        let birth = DbHead::genesis([2; 16]);
        let namespace = FenceNamespace([5; 32]);
        let lineage = FenceLineage::first(DatabaseId([4; 16]));
        let fence = FenceId { namespace, key: FenceKey { lineage, slot: 1 } };
        let row_cut = Version(30);
        let mut capped = FenceRegister::default();
        capped.raise(fence, FenceValue::At(NonZeroU64::MIN), row_cut);
        capped.confirm(namespace, lineage, birth.fence_incarnation(), row_cut);
        let birth = birth.with_fence_floors(capped);
        let mut unlisted = FenceRegister::default();
        let raised_at = Version(42);
        let value = FenceValue::At(NonZeroU64::new(8).unwrap());
        unlisted.raise(fence, value, raised_at);
        let issuer = FenceIssuer { store_epoch: 2, generation: NonZeroU64::new(3).unwrap(), lineage };
        let stamp = LineageStamp::new(issuer, Default::default(), lineage).unwrap();
        unlisted.record_issuer(namespace, &FenceWrite::Stamp { stamp, ledger: false }).unwrap();

        let birth = inherit_surviving_fences(&birth, &[], &[unlisted.clone()]).unwrap();
        let floors = birth.fence_floors();
        let point = floors.get(fence).unwrap();
        assert_eq!((point.value, point.raised_at), (value, raised_at));
        assert_eq!(floors.authority(namespace), unlisted.authority(namespace));
        assert_eq!(floors.confirmations().count(), 0);
    }

    use rtdb_format::log_record::shard::PlaceRange;

    const A: Uuid = Uuid::from_u128(0xa);

    #[test]
    fn dprime_cutover_requires_each_checkpoint_root_at_the_marker() {
        let home = Uuid::from_u128(0xd);
        let shard = ShardId(1);
        let opening = |database| ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard, database, capacity: 16 }, 1).unwrap()
            .fold_record(&ShardRecord::Place { places: vec![PlaceRange::of_cells(1, 5)], shard, epoch: 1, seat: None }, 2).unwrap()
            .fold_record(&ShardRecord::Stream { shard, database }, 3).unwrap();
        let checkpoint = opening(A);
        let marker = Version(20);
        let placement = checkpoint.fold_record(&ShardRecord::CutoverChecked { time: Timestamp(200) }, marker.0).unwrap();
        let past = PlacementPast { placement, prepared: Vec::new() };
        let through = RootLsn(9);
        let covered = ShardRoot {
            shard, places: Vec::new(), through, frontier: marker,
            root: rtdb_value::object::ObjectRef {
                name: rtdb_fold_persisted::catalog::root_name(rtdb_fold_persisted::catalog::database_id(A), through), digest: [2; 32],
            },
        };
        let short = ShardRoot { frontier: Version(19), ..covered.clone() };
        let wrong_database = opening(Uuid::from_u128(0xb));
        for (frontier, map, root) in [
            (Version(19), &checkpoint, &covered),
            (marker, &checkpoint, &short),
            (marker, &wrong_database, &covered),
        ] {
            let refusal = past.require_cutover_roots(home, frontier, map, std::slice::from_ref(root)).unwrap_err();
            assert_eq!(refusal.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
            assert_eq!(refusal.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
        }
        assert!(past.require_cutover_roots(home, marker, &checkpoint, &[covered]).is_ok());
        let unmarked = PlacementPast { placement: checkpoint.clone(), prepared: Vec::new() };
        assert!(unmarked.require_cutover_roots(home, Version(19), &checkpoint, &[short]).is_ok());
        for stale_base in [None, Some(Version(19))] {
            assert_eq!(CutoverFloor::require_birth_base(marker, stale_base).unwrap_err().code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
        }
        assert!(CutoverFloor::require_birth_base(marker, Some(marker)).is_ok());
    }

    #[test]
    fn an_unrooted_loss_checks_the_physical_tail_across_streams() {
        let birth = Lsn(40);
        let prepare = |stream, offset| LoggedFrame::record(
            FrameCoordinates { stream, offset, ordinal: 0 },
            Record::Shard(ShardRecord::Prepare { shard: ShardId(1), database: A, capacity: 16 }),
        );
        let before = (Lsn(39), prepare(FrameStream::Home, 10));
        let ordinary = (Lsn(41), LoggedFrame::record(FrameCoordinates::aligned(10), Record::Beacon));
        assert!(check_unplaced_tail(&[before, ordinary], birth).is_ok());

        let after = (Lsn(41), prepare(FrameStream::Home, -5));
        assert_eq!(check_unplaced_tail(&[after], birth).unwrap_err().code, crate::errors::SUCCESSOR_UNROOTED);

        let other = FrameStream::Shard { shard: NonZeroU32::new(1).unwrap(), epoch: 1, home_epoch: 1 };
        for stream in [other, FrameStream::Control] {
            let frame = LoggedFrame::record(FrameCoordinates { stream, offset: 10, ordinal: 0 }, Record::Beacon);
            assert_eq!(check_unplaced_tail(&[(Lsn(41), frame)], birth).unwrap_err().code, crate::errors::SUCCESSOR_UNROOTED);
        }
    }

    #[tokio::test]
    async fn birth_root_dprime_accepts_a_cut_above_the_lost_log_position() {
        let (point, head, first) = dprime_birth_fixture(RootLsn(12), Version(12), Version(16), false).await;
        assert!(point.basis.position() > head.cut().basis.position());
        assert_eq!(point.basis.version(), Version(16));
        assert_eq!(head.meta.fork_caps()[0].position, 16);
        assert_eq!(first, Version(33));
    }

    #[tokio::test]
    async fn birth_root_dprime_accepts_a_home_head_above_the_log_position_even_for_an_earlier_cut() {
        let (point, head, first) = dprime_birth_fixture(RootLsn(12), Version(20), Version(10), false).await;
        assert_eq!(head.cut().basis.position(), 12);
        assert_eq!(point.basis.version(), Version(10));
        assert_eq!(head.meta.fork_caps()[0].position, 10);
        assert_eq!(first, Version(33));
    }

    #[tokio::test]
    async fn birth_root_dprime_is_readable_at_a_cut_timed_by_a_survivor_without_cells() {
        let (point, head, _) = dprime_birth_fixture(RootLsn(12), Version(14), Version(16), true).await;
        assert_eq!(point.system_time, Timestamp(300));
        assert_eq!(head.cut().system_time, Timestamp(350));
        assert_eq!(head.live().flushed().unwrap().system_time, Timestamp(350));
        assert_eq!(head.catalog().fold().read_floor(), Timestamp(250));
        assert_eq!(head.meta.fork_caps()[0].system_time, Timestamp(300));

        let as_of = TimedCut { basis: head.cut().basis, system_time: point.system_time };
        let read = rtdb_fold_persisted::read::read(&head, None, as_of).unwrap();
        assert_eq!(read.cut(), as_of);
    }

    #[tokio::test]
    async fn birth_root_dprime_uses_the_home_lsn_only_for_the_child_start() {
        let (cut, head, first) = dprime_birth_fixture(RootLsn(40), Version(20), Version(16), false).await;
        assert_eq!(cut.basis.version(), Version(16));
        assert_eq!(head.meta.fork_caps()[0].at, 24);
        assert_eq!(first, Version(41));
    }

    // Synthetic images of the fenced streams at the resolved D′ cut.
    async fn dprime_birth_fixture(at: RootLsn, home_version: Version, cut: Version, time_only_owner: bool) -> (TimedCut, HeadState, Version) {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_persisted::{
            PartitionState, catalog::{PageCache, catalog_id, roots::write_root}, live::TransactionBuffer, meta::ForkCap,
        };
        use rtdb_unit_store::cache::BufferPool;
        use rtdb_value::{coord::Cut, position::{TransactionKey, TxId}, schema::Framed};

        let parent = Uuid::from_u128(0xd);
        let child = Uuid::from_u128(0xe);
        let owner = ShardId(1);
        let extra = ShardId(2);
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 20);
        let cache = PageCache::new(Arc::clone(&memory));
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let keys = rtdb_keys::memory::lineage_keys();
        let places = |start, end| vec![PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }];
        let make_cut = |version: Version, time: Timestamp| TimedCut { basis: Cut::new(*parent.as_bytes(), version.0), system_time: time };
        let head = |shard, meta| HeadState::empty(catalog_id(parent, shard), meta, &store, cache.clone(), Default::default(), keys.clone());
        let record_times = |head: HeadState, batches: &[(Version, Timestamp)]| {
            let state = PartitionState::empty(Default::default(), keys.clone()).unwrap();
            for &(version, time) in batches {
                let key = TransactionKey { tx_id: TxId(i64::try_from(version.0).unwrap()), system_time: time };
                let batch = TransactionBuffer::new(state.snapshot(), key, Arc::clone(&memory)).unwrap();
                state.apply(&batch.stage().unwrap()).unwrap();
            }
            head.with_snapshot(state.snapshot())
        };

        let window = Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 100 }).unwrap().into_untyped();
        let home_meta = DbHead::genesis(*parent.as_bytes())
            .fold_shard_record(&ShardRecord::Prepare { shard: owner, database: A, capacity: 16 }, 1).unwrap()
            .fold_shard_record(&ShardRecord::Stream { shard: owner, database: A }, 2).unwrap()
            .fold_shard_record(&ShardRecord::Place { places: places(0x40, 0x80), shard: owner, epoch: 1, seat: None }, 4).unwrap()
            .fold_control(&window, 4).unwrap();
        let mut placement = home_meta.shard_placement().clone();
        if time_only_owner {
            let database = Uuid::from_u128(0xb);
            placement = placement
                .fold_record(&ShardRecord::Prepare { shard: extra, database, capacity: 16 }, 5).unwrap()
                .fold_record(&ShardRecord::Stream { shard: extra, database }, 6).unwrap()
                .fold_record(&ShardRecord::Place { places: places(0x80, 0xc0), shard: extra, epoch: 1, seat: None }, 18).unwrap();
        }
        let home = record_times(head(ShardId::HOME, home_meta.advance(make_cut(home_version, Timestamp(200))).unwrap()), &[(Version(8), Timestamp(200))]);
        let highest = Version(24);
        let survivor = head(owner, DbHead::genesis(*parent.as_bytes()).advance(make_cut(highest, Timestamp(250))).unwrap());
        let through = rtdb_value::coord::Lsn(7);
        let image = crate::PlacedHead::checkpoint_catalog(survivor.catalog(), &survivor.meta).unwrap().with_frontier(highest, through);
        let (root, _) = write_root(&image, survivor.catalog(), through, &store).await.unwrap();
        let root = ShardRoot { shard: owner, places: places(0x40, 0x80), root, frontier: highest, through };
        let frontier = Version(20);
        let plan_at = |cut| HomeLossPlan::of(&placement, std::slice::from_ref(&root), frontier, &BTreeMap::new(), &[], |_| Ok(cut)).unwrap();
        let mut heads = vec![(ShardId::HOME, home.clone()), (owner, home.shard_root_head(&root, &crate::PlacedHead).await.unwrap())];
        let resolved = if time_only_owner {
            let bound = plan_at(frontier);
            assert!(bound.placed.contains_key(&extra));
            let meta = DbHead::genesis(*parent.as_bytes()).advance(make_cut(Version(23), Timestamp(350))).unwrap();
            heads.push((extra, record_times(head(extra, meta), &[(Version(15), Timestamp(300)), (Version(17), Timestamp(350)), (Version(23), Timestamp(350))])));
            let snapped = crate::multi::sharded::restore::snap_ties(&heads, &buffers, bound.cut).await.unwrap();
            assert_eq!(snapped, cut);
            snapped
        } else {
            cut
        };
        let plan = plan_at(resolved);
        if time_only_owner {
            assert!(plan.survivors.iter().any(|survivor| survivor.shard == extra));
            assert!(!plan.placed.contains_key(&extra));
        }
        let listed = SuccessorOwner { database: A, head: home.shard_root_head(&root, &crate::PlacedHead).await.unwrap(), root };
        let listings = successor_listings(&[listed], &placement, plan.cut).unwrap();
        assert_eq!(listings.iter().map(|listing| listing.shard).collect::<Vec<_>>(), [owner]);
        let time = crate::multi::sharded::restore::line_time(&heads, &buffers, plan.cut).await.unwrap();
        let cut = TimedCut { basis: Cut::new(*parent.as_bytes(), plan.cut.0), system_time: time };
        let first = plan.first_version(Some(Version(32)), highest, at).unwrap();
        let head = compose_birth_at_cut(
            &home, &heads, &listings, &placement, cut, (at, [7; 32]), highest, child, HeadLimits::default(),
        ).await.unwrap();
        assert_eq!(head.meta.fork_caps(), [ForkCap { at: highest.0, position: cut.basis.position(), system_time: time }]);
        assert_eq!(head.meta.fork_edge().unwrap().through, RootLsn(at.0));
        (cut, head, first)
    }

    /// One share of an `Xact` at `v` coordinated by `coordinator` (R87 X.37.1): the coordinator's is its Coordinator share,
    /// every other a Holder at slots around `v`. `owed_copies` returns the record's share as it is, kind included.
    fn share(v: Version, coordinator: u32, shard: u32, payload: &[u8]) -> Share {
        use rtdb_shard_proof::record::{HolderSlots, ShareKind};
        let kind = if shard == coordinator {
            ShareKind::Coordinator
        } else {
            ShareKind::Holder(HolderSlots { held_at: Version(v.0 - 1), terminal_at: Version(v.0 + 2) })
        };
        Share { kind, hold: None, shard: ShardId(shard), payload: payload.to_vec(), sections: Vec::new() }
    }

    /// The coordinator's `Xact` at `v` with `writes`; it always names the coordinator's own share (X.37.1), empty where
    /// `writes` leaves it out.
    fn xact(v: Version, at: Lsn, coordinator: u32, writes: Vec<(u32, &[u8])>, outcome: XactOutcome) -> CommittedFrame {
        let frame_version = Version(v.0 + 1);
        let mut shares: Vec<Share> = writes.into_iter().map(|(shard, payload)| share(v, coordinator, shard, payload)).collect();
        if !shares.iter().any(|share| share.shard == ShardId(coordinator)) {
            shares.push(share(v, coordinator, coordinator, &[]));
        }
        CommittedFrame::record(frame_version, at, Record::Shard(ShardRecord::Xact {
            v: v.0, transaction: [v.0 as u8; 32], coordinator: ShardId(coordinator), outcome, writes: shares, scoped: None,
        }))
    }

    fn copy(v: Version, frame_version: Version, at: Lsn, payload: &[u8]) -> CommittedFrame {
        CommittedFrame::record(frame_version, at, Record::Shard(ShardRecord::Copy {
            v: v.0,
            kind: CopyKind::Xact { share: payload.to_vec(), sections: Vec::new() },
        }))
    }

    #[tokio::test]
    async fn registered_roots_dprime_ignores_a_newer_owner_object_in_storage() {
        use crate::{ShardedCore, test_support::{Cell, DATABASE}};
        use rtdb_fold_persisted::durable_roots::{ColdRoot, RootObject, RootRef, object_at, root_object};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        let shard = ShardId(1);
        let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
        crate::ShardPlane::default().start_fixture(&mut core, NonZeroU32::new(2).unwrap()).await.unwrap();
        core.split_shard(ShardId::HOME, shard, places, None).await.unwrap();
        core.shard_flush().await.unwrap();

        let sharded = core.sharded().unwrap();
        let home = sharded.home_head().unwrap();
        let database = sharded.own_port(shard).unwrap().database();
        let store = core.unit_store().as_ref();
        let registered = RegisteredRetainedRoot::newest_published(store, DATABASE).await.unwrap().unwrap();
        let (_, publication) = registered.image(store).await.unwrap();
        let checkpoint = RegisteredHomeRoot::open(home.catalog(), registered).await.unwrap();
        let listed = checkpoint.owner_in(shard, database).unwrap().unwrap();
        let frontier = listed.root().frontier;
        let stray_at = Lsn(listed.root().through.0 + 100);
        let mut root_publish = publication.root_publish;
        root_publish.through = RootLsn(stray_at.0);
        root_publish.frontier = Version(frontier.0 + 100);
        root_publish.root = [0xf1; 32];
        let stray = ColdRoot::Root(RootRef { root_publish, through: stray_at, last_masking: Lsn(0), depth: 0 });
        let object = RootObject { root: stray.encode().unwrap(), basis: logkeeper_contract::RootBasis::Empty };
        root_object(database, stray_at).unwrap().write(store, object.encode().unwrap()).await.unwrap();
        assert_eq!(object_at(store, database, stray_at).await.unwrap().through, stray_at);

        let survivor = Survivor { shard, database, epoch: None, merged: None };
        let selected = base_root(&checkpoint, None, &survivor, frontier).unwrap().unwrap();
        assert_eq!(selected.root(), listed.root());
        let error = base_root(&checkpoint, None, &survivor, Version(frontier.0 + 1)).unwrap_err();
        assert_eq!(error.code, rtdb_fold_persisted::errors::BASIS_RETIRED);
    }

    #[tokio::test]
    async fn a_successor_keeps_the_birth_cut_and_every_replayed_copy_position() {
        use rtdb_tx::transact::{GuardedWrite, RowEffect, TransactionRecord};
        use rtdb_value::id::{EntityId, Place, TableRef};

        use crate::{ShardedCore, test_support::{Cell, DATABASE}};

        for count in [1u8, 2] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut core = cell.writer(DATABASE, 1).await;
            let shard = ShardId(1);
            let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
            crate::ShardPlane::default().start_fixture(&mut core, NonZeroU32::new(2).unwrap()).await.unwrap();
            core.split_shard(ShardId::HOME, shard, places, None).await.unwrap();
            core.shard_flush().await.unwrap();

            let sharded = core.sharded().unwrap();
            let base = sharded.roots().into_iter().find(|root| root.shard == shard).unwrap();
            let own = sharded.own_port(shard).unwrap();
            let table = TableRef::new("public", "docs");
            let mut versions = Vec::new();
            for key in 1..=count {
                cell.at(1_000_000 * i64::from(key));
                let request = GuardedWrite {
                    key: vec![key; 16], require: Vec::new(), window: Default::default(), guards: Vec::new(),
                    then: vec![RowEffect::Delete { table: table.clone(), ids: vec![EntityId::Integer(i64::from(key))], valid: None }].into(),
                    otherwise: Default::default(), requires: Vec::new(), adapter: None, request_digest: None,
                    request_memory: None, anchor: Place::At([0x50, 0, 0, 0]),
                };
                versions.push(Version(core.shard_transact(&request).await.unwrap().basis.position()));
            }
            let cut = *versions.last().unwrap();
            let log = own.log();
            let mut frames = own_tail(log.as_ref(), shard, base.frontier, cut).await.unwrap();
            frames.retain(|frame| versions.contains(&frame.version));
            assert_eq!(frames.len(), usize::from(count));
            for (index, frame) in frames.iter_mut().enumerate() {
                let payload = TransactionRecord::from_entry(&frame.sections, &rtdb_shard_proof::PlacedRecordFacts).unwrap().unwrap().encode().unwrap();
                *frame = copy(frame.version, Version(cut.0 + 1 + index as u64), frame.lsn, &payload);
            }

            let home = core.sharded().unwrap().home_head().unwrap();
            let map = home.meta.shard_placement();
            let epoch = map.epoch(shard).unwrap();
            let home_epoch = core.sharded().unwrap().home().home_epoch();
            let last_lsn = frames.last().unwrap().lsn;
            let registered = RegisteredRetainedRoot::newest_published(core.unit_store().as_ref(), core.options().database)
                .await.unwrap().unwrap();
            let registered_home = RegisteredHomeRoot::open(home.catalog(), registered).await.unwrap();
            let base = registered_home.owner(&base).unwrap();
            let seat = TransientSeat {
                survivor: Survivor { shard, database: own.database(), epoch: Some(epoch), merged: None },
                log, base: Some(base.clone()), coordinated: frames,
            };
            let (root, survivor) = seat.flush_to(&core.seated_factory(), &home, &base, &[], epoch, home_epoch, cut).await.unwrap();
            assert_eq!(root.frontier, cut);
            assert_eq!(root.through.0, last_lsn.0);
            assert_eq!(survivor.catalog().last_write(&table), Some(cut));
            assert!(!survivor.catalog().tries(&table).await.unwrap().files().is_empty());
            let heads = [(ShardId::HOME, home), (shard, survivor)];
            let snapped = crate::multi::sharded::restore::snap_ties(&heads, &core.buffers(), cut).await.unwrap();
            assert_eq!(snapped, cut);
        }
    }

    #[test]
    fn a_survivor_is_owed_the_committed_decisions_naming_it_up_to_the_cut() {
        let coordinators = vec![
            xact(Version(12), Lsn(13), 2, vec![(2, b"own"), (1, b"owed")], XactOutcome::Commit),
            xact(Version(14), Lsn(15), 2, vec![(1, b"refused")], XactOutcome::Refuse),
            xact(Version(16), Lsn(17), 1, vec![(1, b"its own")], XactOutcome::Commit),
            xact(Version(8), Lsn(9), 2, vec![(1, b"copied")], XactOutcome::Commit),
            xact(Version(31), Lsn(32), 2, vec![(1, b"above")], XactOutcome::Commit),
            xact(Version(18), Lsn(19), 2, vec![(1, b"")], XactOutcome::Commit),
        ];
        let owed = owed_copies(ShardId(1), Version(10), Version(30), &[], &coordinators);
        assert_eq!(owed, BTreeMap::from([(Version(12), share(Version(12), 2, 1, b"owed"))]));
    }

    #[test]
    fn a_decision_below_the_checkpoint_is_owed_until_the_root_or_stream_holds_its_copy() {
        let coordinators = [xact(Version(12), Lsn(13), 2, vec![(1, b"earlier")], XactOutcome::Commit), xact(Version(20), Lsn(21), 2, vec![(1, b"later")], XactOutcome::Commit)];
        let retained = [copy(Version(20), Version(22), Lsn(22), b"later")];
        assert_eq!(owed_copies(ShardId(1), Version(10), Version(30), &retained, &coordinators),
            BTreeMap::from([(Version(12), share(Version(12), 2, 1, b"earlier"))]));
        assert!(owed_copies(ShardId(1), Version(14), Version(30), &retained, &coordinators).is_empty());
    }

    #[test]
    fn a_successor_replays_a_copy_above_the_cut_at_its_decision_version() {
        let early = CommittedFrame::record(Version(11), Lsn(11), Record::Beacon);
        let copied = copy(Version(12), Version(21), Lsn(21), b"participant");
        let later = copy(Version(20), Version(22), Lsn(22), b"after the cut");
        let retained = [early.clone(), copied.clone(), later];
        let coordinators = [xact(Version(12), Lsn(13), 2, vec![(1, b"participant")], XactOutcome::Commit)];

        assert!(owed_copies(ShardId(1), Version(10), Version(15), &retained, &coordinators).is_empty());
        assert_eq!(frames_through_cut(&retained, Version(10), Version(15)).unwrap(), vec![early, copied]);
    }

    #[test]
    fn a_successor_cut_at_the_xact_version_keeps_both_shares() {
        let cut = Version(12);
        let rooted = Version(10);
        let decision = xact(cut, Lsn(13), 2, vec![(2, b"coordinator"), (1, b"participant")], XactOutcome::Commit);
        let coordinator_frames = [decision.clone()];
        let owed = owed_copies(ShardId(1), rooted, cut, &[], &coordinator_frames);
        assert_eq!(owed, BTreeMap::from([(cut, share(cut, 2, 1, b"participant"))]));
        let participant_frames = [copy(cut, cut, Lsn(12), &owed[&cut].payload)];

        let coordinator_replay = frames_through_cut(&coordinator_frames, rooted, cut).unwrap();
        assert_eq!(coordinator_replay, vec![decision]);
        let Record::Shard(record) = &coordinator_replay[0].record else { panic!("the coordinator replays its Xact") };
        assert_eq!(record.share_of(), Some((cut.0, rtdb_format::log_record::TransactionPayloadRef { payload: b"coordinator", sections: &[] })));
        assert_eq!(frames_through_cut(&participant_frames, rooted, cut).unwrap(), participant_frames.to_vec());
    }

    #[test]
    fn a_successor_uses_the_frame_version_when_a_record_folds_no_share() {
        let cut = Version(12);
        let rooted = Version(10);
        let terminal = |kind| CommittedFrame::record(Version(13), Lsn(4), Record::Shard(ShardRecord::Copy { v: cut.0, kind }));
        let refused = xact(cut, Lsn(13), 2, vec![(2, b"ignored")], XactOutcome::Refuse);
        let empty_coordinator = xact(cut, Lsn(13), 2, vec![(1, b"participant"), (2, b"")], XactOutcome::Commit);
        for frame in [terminal(CopyKind::Refuse), terminal(CopyKind::Void), copy(cut, Version(13), Lsn(13), b""), refused, empty_coordinator] {
            assert_eq!(fold_version(&frame), frame.version);
            assert!(frames_through_cut(std::slice::from_ref(&frame), rooted, cut).unwrap().is_empty());
            assert_eq!(frames_through_cut(std::slice::from_ref(&frame), rooted, frame.version).unwrap(), vec![frame]);
        }
    }

    #[test]
    fn only_a_copy_on_the_survivors_own_stream_settles_its_share() {
        let v = Version(12);
        let participant = ShardId(1);
        let decision = xact(v, Lsn(13), 2, vec![(1, b"owed"), (3, b"already copied")], XactOutcome::Commit);
        let other_copy = copy(v, Version(14), Lsn(14), b"already copied");
        let coordinators = [decision.clone(), other_copy.clone()];
        let rooted = Version(10);
        assert_eq!(owed_copies(participant, rooted, v, &[], &coordinators), BTreeMap::from([(v, share(v, 2, participant.0, b"owed"))]));

        for kind in [CopyKind::Xact { share: b"owed".to_vec(), sections: Vec::new() }, CopyKind::Refuse, CopyKind::Void] {
            let own_copy = CommittedFrame::record(Version(15), Lsn(5), Record::Shard(ShardRecord::Copy { v: v.0, kind }));
            let coordinators = [decision.clone(), other_copy.clone(), own_copy.clone()];
            assert!(owed_copies(participant, rooted, v, &[own_copy], &coordinators).is_empty());
        }
    }

    #[test]
    fn a_successor_refuses_a_late_cut_frame_even_after_an_excluded_rooted_frame() {
        let cut = Version(12);
        let excluded = CommittedFrame::record(Version(14), Lsn(1), Record::Beacon);
        let late = copy(Version(11), Version(15), Lsn(15), b"late");
        for rooted in [Version(10), Version(14)] {
            let error = frames_through_cut(&[excluded.clone(), late.clone()], rooted, cut).unwrap_err();
            assert_eq!(error.code, rtdb_history::errors::STREAM_MISALIGNED);
        }
    }

    #[tokio::test]
    async fn dprime_birth_copy_keeps_its_fold_version_after_an_unsettled_held() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_tx::transact::{GuardedWrite, RowEffect, TransactionRecord};
        use rtdb_value::id::{EntityId, Place, TableRef};

        let shard = ShardId(1);
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        crate::ShardPlane::default().start_fixture(&mut core, NonZeroU32::new(2).unwrap()).await.unwrap();
        let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
        core.split_shard(ShardId::HOME, shard, places, None).await.unwrap();
        core.shard_flush().await.unwrap();
        let base = core.sharded().unwrap().roots().into_iter().find(|root| root.shard == shard).unwrap();
        let table = TableRef::new("public", "docs");
        let request = GuardedWrite {
            key: vec![1; 16], require: Vec::new(), window: Default::default(), guards: Vec::new(),
            then: vec![RowEffect::Delete { table: table.clone(), ids: vec![EntityId::Integer(1)], valid: None }].into(),
            otherwise: Default::default(), requires: Vec::new(), adapter: None, request_digest: None,
            request_memory: None, anchor: Place::At([0x50, 0, 0, 0]),
        };
        cell.at(1_000_000);
        let v = Version(core.shard_transact(&request).await.unwrap().basis.position());
        let sharded = core.sharded().unwrap();
        let own = sharded.own_port(shard).unwrap();
        let frames = own_tail(own.log().as_ref(), shard, base.frontier, v).await.unwrap();
        let source = frames.iter().find(|frame| frame.version == v).unwrap();
        let payload = TransactionRecord::from_entry(&source.sections, &rtdb_shard_proof::PlacedRecordFacts).unwrap().unwrap().encode().unwrap();
        let home = sharded.home_head().unwrap();
        let map = home.meta.shard_placement();
        let epoch = map.epoch(shard).unwrap();
        let home_epoch = sharded.home().home_epoch();
        let registered = RegisteredRetainedRoot::newest_published(core.unit_store().as_ref(), core.options().database)
            .await.unwrap().unwrap();
        let registered_home = RegisteredHomeRoot::open(home.catalog(), registered).await.unwrap();
        let base = registered_home.owner(&base).unwrap();
        let rooted = base.root().frontier;

        let terminal_at = Version(v.0 + 3);
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(base.root().through.0 + 2)));
        let held = CommittedFrame::record(Version(v.0 - 1), Lsn(base.root().through.0 + 1), Record::Shard(ShardRecord::Held { hold: None,
            v: v.0, coordinator: ShardId::HOME, coordinator_epoch: 0, transaction: [12; 32],
            terminal_at: terminal_at.0, terminal_time: Timestamp(1_000_003),
        }));
        let home_commit = xact(v, Lsn(v.0 + 1), 0, vec![(shard.0, &payload)], XactOutcome::Commit);
        let mut seat = TransientSeat {
            survivor: Survivor { shard, database: own.database(), epoch: Some(epoch), merged: None },
            log: log.clone(), base: Some(base.clone()), coordinated: vec![held],
        };
        let owed = owed_copies(shard, rooted, v, &seat.coordinated, std::slice::from_ref(&home_commit));
        seat.append_birth_copies(epoch, home_epoch, &owed).await.unwrap();
        let appended = &seat.coordinated[1];
        assert_eq!(appended.version, v);
        assert!(appended.version < terminal_at);
        assert_eq!(fold_version(appended), v);
        let entries = log.frames();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1.version(entries[0].0).unwrap(), v);
        assert!(entries[0].1.sections.is_empty());
        assert!(owed_copies(shard, rooted, v, &seat.coordinated, &[home_commit]).is_empty());
        let (root, survivor) = seat.flush_to(&core.seated_factory(), &home, &base, &[], epoch, home_epoch, v).await.unwrap();
        assert_eq!(root.frontier, v);
        assert_eq!(survivor.catalog().last_write(&table), Some(v));
    }

    #[tokio::test]
    async fn a_successor_refuses_an_owed_copy_that_does_not_follow_the_stream_end() {
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(4)));
        let last = Version(18);
        let mut seat = TransientSeat {
            survivor: Survivor { shard: ShardId(1), database: Uuid::nil(), epoch: Some(1), merged: None },
            log: log.clone(), base: None,
            coordinated: vec![CommittedFrame::record(last, Lsn(3), Record::Beacon)],
        };
        for version in [Version(16), last] {
            let owed = BTreeMap::from([(version, share(version, 2, 1, b"owed")), (Version(20), share(Version(20), 2, 1, b"later"))]);
            let error = seat.append_birth_copies(1, WriterEpoch(1), &owed).await.unwrap_err();
            assert_eq!(error.code, rtdb_history::errors::STREAM_MISALIGNED);
            assert_eq!(log.next(), Lsn(4));
            assert!(log.frames().is_empty());
        }
    }

    /// SHARD-v2 R60 §2 H2 (unrun; guessed fixture: a beacon carrying a `CarriesFolded` section, which home ships to every owner): a
    /// survivor's transient replay folds the global records of home's retained stream through the cut, in version order, and never a
    /// shard record, which the checkpoint's map holds already.
    #[test]
    fn a_survivor_replays_home_s_retained_global_records_through_the_cut_and_no_shard_record() {
        let carries = |through: Version| rtdb_history::Entry::new(vec![
            rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::history::CarriesFolded { through }).unwrap().into_untyped(),
        ]).unwrap();
        let global = |version: Version, lsn: Lsn| CommittedFrame { version, lsn, record: Record::Beacon, sections: carries(version) };
        let retained = vec![
            global(Version(8), Lsn(8)),
            CommittedFrame::record(Version(9), Lsn(9), Record::Shard(ShardRecord::Stream { shard: ShardId(1), database: A })),
            global(Version(12), Lsn(12)),
            CommittedFrame::record(Version(13), Lsn(13), Record::Beacon),
            global(Version(40), Lsn(40)),
        ];
        let versions: Vec<Version> = replayed_globals(&retained, Version(30)).iter().map(|global| global.version).collect();
        assert_eq!(versions, vec![Version(8), Version(12)], "the shard record, the plain beacon and the record above the cut are not replayed");
    }

    /// SHARD-v2 R60 H3, G2 (unrun; guessed fixture: a `Place` record in the tail folds into the checkpoint's absent map): the
    /// placement at the lost head folds the tail's placement records and names the databases its `Prepare` records created; a tail
    /// of reservation events alone leaves a database never placed.
    #[test]
    fn the_lost_heads_placement_folds_the_tail_past_the_checkpoint() {
        let tail = vec![
            CommittedFrame::record(Version(41), Lsn(41), Record::Shard(ShardRecord::Prepare { shard: ShardId(1), database: A, capacity: 16 })),
            CommittedFrame::record(Version(42), Lsn(42), Record::Shard(ShardRecord::Stream { shard: ShardId(1), database: A })),
            CommittedFrame::record(Version(43), Lsn(43), Record::Shard(ShardRecord::Place {
                places: vec![PlaceRange::Cells { start: 100u64.to_be_bytes(), end: Some(200u64.to_be_bytes()) }], shard: ShardId(1), epoch: 1, seat: None,
            })),
        ];
        let checkpoint = DbHead::genesis([0xd; 16]);
        let SuccessorPath::Placed(past) = SuccessorPath::from_history(&checkpoint, &tail).unwrap() else {
            panic!("the tail contains placement records")
        };
        assert_eq!(past.prepared, vec![(ShardId(1), A)]);
        assert_eq!(past.placement.stream_of(ShardId(1)).map(|stream| stream.database()), Some(A));
        assert!(matches!(SuccessorPath::from_history(&checkpoint, &[]).unwrap(), SuccessorPath::InheritCheckpoint));
    }

    #[test]
    fn a_completed_prepare_routes_the_suffix_to_placed_composition() {
        let checkpoint = DbHead::genesis([0xd; 16]);
        let admission = SchemaAdmitted::from_single(PlacementSnapshot::NAME, PlacementSnapshot::ID);
        let mut tail = vec![CommittedFrame {
            version: Version(41), lsn: Lsn(41), record: Record::Beacon, sections: rtdb_history::Entry::single(&admission).unwrap(),
        }];
        assert!(matches!(SuccessorPath::from_history(&checkpoint, &tail).unwrap(), SuccessorPath::AdmissionWithoutPrepare));
        tail.push(CommittedFrame::record(Version(42), Lsn(42), Record::Shard(ShardRecord::Prepare { shard: ShardId(1), database: A, capacity: 16 })));
        let SuccessorPath::Placed(past) = SuccessorPath::from_history(&checkpoint, &tail).unwrap() else {
            panic!("the durable Prepare requires placed composition")
        };
        assert_eq!(past.prepared, vec![(ShardId(1), A)]);
    }

    #[tokio::test]
    async fn a_loss_successor_reopens_without_an_admission_from_the_discarded_suffix() {
        use crate::test_support::{CHILD, Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let (at, _) = writer.forks().retained_root(None).await.unwrap();
        let durable = rtdb_fold_persisted::durable_roots::newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
        assert_eq!(durable.through, Lsn(at));

        cell.at(1_000_000);
        crate::ShardPlane::default().start_fixture(&mut writer, NonZeroU32::new(2).unwrap()).await.unwrap();
        writer.sharded().unwrap().home().admit_shard_schemas().await.unwrap();
        assert!(cell.committed(DATABASE).await > durable.through);
        drop(writer);
        cell.logs.replace_keepers(2_000_000);

        let log = cell.logs.observer(DATABASE);
        let mut lost = cell.reader(DATABASE).await;
        assert!(lost.head().meta.admitted_schemas().schemas().any(|(name, _)| name == PlacementSnapshot::NAME));
        let (cold, _, sources) = lost.forks().fork_lost(&log, &durable, CHILD, Timestamp(3_000_000), None).await.unwrap();
        assert!(sources.is_none());
        cell.logs.observer(CHILD).adopt_fork(cold.root, cold.basis).await.unwrap();

        let successor = cell.writer(CHILD, 1).await;
        assert!(!successor.is_sharded());
        assert!(!successor.head().meta.admitted_schemas().schemas().any(|(name, _)| name == PlacementSnapshot::NAME));
        assert!(successor.head().meta.birth_succession().is_none());
    }

    #[tokio::test]
    async fn a_loss_after_prepare_reopens_with_placed_admissions_in_its_birth_catalog() {
        use crate::test_support::{CHILD, Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let (at, _) = writer.forks().retained_root(None).await.unwrap();
        let durable = rtdb_fold_persisted::durable_roots::newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
        assert_eq!(durable.through, Lsn(at));
        assert!(!writer.head().meta.admitted_schemas().schemas().any(|(name, _)| name == PlacementSnapshot::NAME));

        cell.at(1_000_000);
        crate::ShardPlane::default().start_fixture(&mut writer, NonZeroU32::new(2).unwrap()).await.unwrap();
        let home = writer.sharded().unwrap().home();
        home.admit_shard_schemas().await.unwrap();
        let (prepare, prepared) = home.begin_prepare(ShardId(1), DATABASE, 16).unwrap();
        prepare.commit().await.unwrap();
        assert!(cell.committed(DATABASE).await > durable.through);
        drop(writer);
        cell.logs.replace_keepers(2_000_000);

        let log = cell.logs.observer(DATABASE);
        let mut lost = cell.reader(DATABASE).await;
        let (cold, _, sources) = lost.forks().fork_lost(&log, &durable, CHILD, Timestamp(3_000_000), None).await.unwrap();
        assert!(sources.is_some());
        cell.logs.observer(CHILD).adopt_fork(cold.root, cold.basis).await.unwrap();

        let successor = cell.reader(CHILD).await;
        let head = successor.head();
        let admitted = head.meta.admitted_schemas();
        assert!(admitted.schemas().any(|(name, id)| name == PlacementSnapshot::NAME && id == PlacementSnapshot::ID));
        assert!(admitted.schemas().any(|(name, id)| name == rtdb_format::log_record::Record::NAME && id == rtdb_format::log_record::Record::ID));
        assert!(head.meta.birth_succession().is_some());
        assert!(head.meta.shard_placement().stream_of(ShardId(1)).is_none());
        assert_eq!(head.meta.succeeds_loss(), Some(*DATABASE.as_bytes()));
        let retired = rtdb_unit_store::crypt::lineage::retired_owners_of(cell.store.as_ref(), CHILD).await.unwrap();
        assert!(retired.iter().any(|(owner, _)| *owner == prepared));
        drop(successor);
        crate::multi::tests::writer::exercise_unsized_birth(&cell, CHILD).await;
    }

    /// SHARD-v2 R60 P1 §4, seam D, D-a (unrun; guessed fixture: shard 1 given `[100, 200)` at 10 with no `Adopted` folded): at
    /// D′'s `u = C`, an owner that had not adopted its `Place` by `C` gives its cells' slots to its giver, home, and the root its
    /// transient seat flushed at `C` is the evidence that makes it their holder; a fork at `u = w` refuses the same cells retryably.
    #[test]
    fn at_c_an_unadopted_owners_cells_take_the_givers_slots_and_a_transient_root_makes_them_its_own() {
        let map = ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: A, capacity: 16 }, 1).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: A }, 2).unwrap()
            .fold_record(&ShardRecord::Place {
                places: vec![PlaceRange::Cells { start: 100u64.to_be_bytes(), end: Some(200u64.to_be_bytes()) }], shard: ShardId(1), epoch: 1, seat: None,
            }, 10).unwrap();
        let home = Uuid::from_u128(0xd);
        let unadopted = crate::BirthDeadlines::at(&map, &[], home, Version(30), crate::Unadopted::Giver).unwrap().unwrap();
        assert_eq!(unadopted.listings.len(), 1, "every cell's slots come from home, the giver, exactly once");
        assert!(crate::BirthDeadlines::at(&map, &[], home, Version(30), crate::Unadopted::Refuse).is_err(), "a fork refuses retryably");
        let flushed = ShardRoot {
            shard: ShardId(1), places: Vec::new(),
            root: rtdb_value::object::ObjectRef { name: rtdb_fold_persisted::catalog::root_name(rtdb_fold_persisted::catalog::database_id(A), rtdb_value::coord::Lsn(9)), digest: [2; 32] },
            frontier: Version(30), through: rtdb_value::coord::Lsn(9),
        };
        let adopted = crate::BirthDeadlines::at(&map, &[flushed], home, Version(30), crate::Unadopted::Giver).unwrap().unwrap();
        let survivor = adopted.listings.iter().find(|listing| listing.shard == ShardId(1)).expect("the survivor holds its cells at C");
        assert_eq!(survivor.database, A);
        let cell = rtdb_value::cell::CellRange::wide(150, 151).unwrap();
        assert!(survivor.share.meets(&cell));
        let home_share = &adopted.listings[0].share;
        assert!(!home_share.meets(&cell), "a deadline on the survivor's cells and one on home's each survive exactly once");
    }

    /// SHARD-v2 R60 P1 §4, RV2 (unrun): D′'s cap is judged on the version line. Home's root of roots lies at log position 12 while
    /// the line, every owner's grants included, stands at version 40: an owner file through 35 is under a cap at 40, never refused
    /// against the log position, and one through 41 is.
    #[test]
    fn a_successor_s_cap_is_judged_on_the_version_line_not_home_s_log_position() {
        assert!(crate::multi::fork::require_capped(Version(35), Version(40)).is_ok());
        assert_eq!(crate::multi::fork::require_capped(Version(41), Version(40)).unwrap_err().code, crate::errors::FORK_UNFLUSHED);
        assert!(crate::multi::fork::require_capped(Version(35), Version(12)).is_err(), "the log position would refuse a sound birth");
    }

    /// SHARD-v2 R60 §2 H2 (unrun): a fenced stream holding nothing above its root through the cut keeps the root, which covers it
    /// through the cut; a root already above the cut is kept as it is.
    #[test]
    fn a_fenced_stream_with_nothing_above_its_root_is_covered_through_the_cut() {
        let root = ShardRoot {
            shard: ShardId(1), places: Vec::new(),
            root: rtdb_value::object::ObjectRef { name: rtdb_fold_persisted::catalog::root_name(rtdb_fold_persisted::catalog::database_id(A), rtdb_value::coord::Lsn(7)), digest: [1; 32] },
            frontier: Version(20), through: rtdb_value::coord::Lsn(7),
        };
        assert_eq!(covering(&root, Version(30)).frontier, Version(30));
        assert_eq!(covering(&root, Version(30)).root, root.root, "the same image");
        assert_eq!(covering(&root, Version(10)).frontier, Version(20));
    }
}
