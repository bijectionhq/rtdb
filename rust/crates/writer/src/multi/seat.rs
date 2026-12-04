//! The writer's entry points on the head register (IDEAL §2, SPEC r4 §3): a writer is installed on a `Hot` head whose
//! CAS it won, and appends only to that head's segment.

use std::sync::Arc;

use logkeeper_contract::{
    Checkpoint, CheckpointEvidence, Head, HeadVersion, IdentityVerifier, Lsn, Predecessor, Refusal, RootBasis, SegmentRef,
    Versioned, WriteError, Writer, root_digest,
};
use rtdb_log::{DatabaseLog, FENCE_CERTIFICATE, LOG_UNKNOWN, SeatWriter, db_log::Epoch};
use rtdb_storage::ObjectStore;
use rtdb_types::{Anomaly, AnomalyCategory, Result, kernel::Pos};
use uuid::Uuid;

use super::{MultiDatabase, WriterEpoch, roots::{ColdImage, ColdRoot}};
use rtdb_log::db_log::Seat;

use crate::replay::Committed;

/// A `Hot` head this node's CAS installed, with the capability to write its segment that the seal returned: the one
/// writer that appends to it.
pub struct Won {
    pub log: DatabaseLog,
    pub writer: Box<dyn Writer>,
    /// The head's version after the CAS, which the writer's next seal expects.
    pub version: HeadVersion,
    /// The root the writer opens from: on a wake, the `Cold` head the CAS replaced; on a failover or a move, what
    /// [`Won::failover`] finds.
    pub root: ColdImage,
    /// The fenced segments that hold the records between `root` and the writer's segment, oldest first: empty on a wake.
    pub tail: Vec<SegmentRef>,
}

impl Won {
    /// The segment this writer alone appends to.
    pub fn segment(&self) -> &SegmentRef { self.writer.segment() }

    /// The `Won` of a failover, a move or a reseal onto new members, where the CAS that returned `won` and `writer`
    /// replaced a `Hot` head: walks the genesis predecessors from the genesis `won` carries down to the newest root
    /// object, and takes every fenced segment above that root as the tail. Each step checks the recorded end against the
    /// fence certificate the predecessor's members signed, and refuses `rtdb/predecessor-unsigned` otherwise.
    /// A walk that reaches the genesis of a woken root opens from that root's object. Refuses `rtdb/root-missing` when
    /// no root object covers the walk, and `rtdb/root-mismatch` when the object at the woken root's position is not
    /// the root its genesis names by digest. Refuses `rtdb/no-writer` unless `writer` writes the segment `won` names.
    pub async fn failover(log: DatabaseLog, writer: Box<dyn Writer>, store: &dyn ObjectStore, won: Versioned<Head>) -> Result<Self> {
        let Some(current) = won.value.segment() else { return Err(super::no_writer()) };
        if current.id != writer.segment().id {
            return Err(super::no_writer());
        }
        let (root, tail) = walk(&log, store, &current).await?;
        Ok(Self { log, writer, version: won.version, root, tail })
    }
}

/// The root a writer of `current` opens from and the fenced segments above it, oldest first ([`Won::failover`]).
pub(super) async fn walk(log: &DatabaseLog, store: &dyn ObjectStore, current: &SegmentRef) -> Result<(ColdImage, Vec<SegmentRef>)> {
    let reads = log.reads.as_ref();
    let verifier = log.verifier.as_ref();
    let newest = super::roots::newest_object(store, log.database()).await?;
    let mut tail = Vec::new();
    let mut segment = current.clone();
    let root = loop {
        let covering = newest.as_ref().filter(|image| image.through >= segment.genesis.predecessor_end());
        match (&segment.genesis.predecessor, covering) {
            (predecessor, Some(image)) => {
                if names(predecessor, image).is_some_and(|named| !named) {
                    return Err(Anomaly::fault("rtdb/root-mismatch", "The root object is not the root the genesis continues"));
                }
                // The segments below the one this walk stops at are covered by the root but still in the head
                // chain. Each an earlier writer has not dropped (its K_S live, so its genesis and records still read)
                // joins the tail, so this writer's drop sweep deletes its K_S under the next covering checkpoint.
                let mut above = segment.clone();
                while let Predecessor::Segment { .. } = &above.genesis.predecessor
                    && let Ok(Some(older)) = reads.predecessor(&above).await
                    && continues(&older, &above.genesis.predecessor, verifier)
                    && !matches!(reads.read(&older, older.genesis.base, 1).await, Err(Refusal::Punctured))
                {
                    tail.push(older.clone());
                    above = older;
                }
                break image.clone();
            }
            (Predecessor::Segment { .. }, None) => {
                let older = reads.predecessor(&segment).await.map_err(log_anomaly)?
                    .ok_or_else(|| Anomaly::fault("rtdb/genesis-missing", "A segment's predecessor has no genesis"))?;
                if !continues(&older, &segment.genesis.predecessor, verifier) {
                    return Err(Anomaly::fault("rtdb/predecessor-unsigned",
                        "A segment's recorded predecessor end is not what that predecessor's members fenced"));
                }
                tail.push(older.clone());
                segment = older;
            }
            // A database's birth root carries its window, so only its root object, written before its first append,
            // can stand for it.
            (Predecessor::Root { .. } | Predecessor::Checkpoint(_) | Predecessor::Empty, None) => {
                return Err(Anomaly::fault("rtdb/root-missing", "The root a genesis continues has no root object"));
            }
        }
    };
    tail.reverse();
    Ok((root, tail))
}

/// A writer withdrawn from its database, with the capability to write its segment ([`SeatLifecycle::withdraw`]): what
/// its self-seal consumes.
pub struct Withdrawn {
    pub log: DatabaseLog,
    pub writer: Box<dyn Writer>,
}

/// A self-seal that did not install a segment. `withdrawn` is the capability back when Logkeeper refused before it sent
/// any fence, so the old segment is still writable; `None` once it may have been fenced.
pub struct ResealRefused {
    pub anomaly: Anomaly,
    pub withdrawn: Option<Withdrawn>,
}

impl From<Anomaly> for ResealRefused {
    fn from(anomaly: Anomaly) -> Self { Self { anomaly, withdrawn: None } }
}

impl Withdrawn {
    /// The writer's self-seal (SPEC r4 Q1(a)): seals its segment onto fresh members and a fresh key through the
    /// capability, handing over `checkpoint`, the newest one a root object carries in that segment, and returns the
    /// `Won` a fresh database opens with.
    pub async fn reseal(self, store: &dyn ObjectStore) -> std::result::Result<Won, ResealRefused> {
        let checkpoint = match super::roots::newest_checkpoint_in(store, self.log.database(), self.writer.segment().id).await {
            Ok(checkpoint) => checkpoint,
            Err(anomaly) => return Err(ResealRefused { anomaly, withdrawn: Some(self) }),
        };
        let Withdrawn { log, writer } = self;
        let writer = match writer.reseal(checkpoint).await {
            Ok(writer) => writer,
            Err(failed) => {
                let withdrawn = failed.writer.map(|writer| Withdrawn { log: log.clone(), writer });
                return Err(ResealRefused { anomaly: write_anomaly(failed.error), withdrawn });
            }
        };
        let won = log.head().await.map_err(log_anomaly)?;
        Ok(Won::failover(log, writer, store, won).await?)
    }
}

/// The segment a park sealed Cold that its parker did not drop, as a crash between the seal and the drop leaves it, or a
/// suspended park whose tail reading was not recorded: the park's checkpoint names it, and no head does. A woken writer
/// takes it into its tail, and a cold restore drops it before re-rooting. `None` once it is dropped, or for a checkpoint
/// of another database's log, such as a fork parent's.
pub(super) async fn parked_undropped(log: &DatabaseLog, checkpoint: &Checkpoint) -> Result<Option<SegmentRef>> {
    let (CheckpointEvidence::Sealed { genesis, .. } | CheckpointEvidence::Committed { genesis, .. }) = &checkpoint.evidence;
    if genesis.db != log.db {
        return Ok(None);
    }
    let segment = match log.reads.genesis(genesis.id(), &genesis.members).await {
        Ok(segment) => segment,
        Err(Refusal::NotFound) => return Ok(None),
        Err(error) => return Err(log_anomaly(error)),
    };
    Ok(match log.reads.read(&segment, segment.genesis.base, 1).await {
        Err(Refusal::Punctured) => None,
        _ => Some(segment),
    })
}

/// Whether the root `predecessor` wakes from is `image`: `None` when it names no root at `image`'s position.
fn names(predecessor: &Predecessor, image: &ColdImage) -> Option<bool> {
    match predecessor {
        Predecessor::Root { digest, through, .. } if *through == image.through => Some(root_digest(&image.root) == *digest),
        Predecessor::Checkpoint(checkpoint) if checkpoint.through == image.through => Some(checkpoint.names(&image.root)),
        _ => None,
    }
}

/// Whether `predecessor`, a genesis's record of the segment it continues, is `older` as its members fenced it: the
/// same segment, base and members, and an end and chain the fence certificate's replies recover.
fn continues(older: &SegmentRef, predecessor: &Predecessor, verifier: &dyn IdentityVerifier) -> bool {
    let Predecessor::Segment { id, base, end, members, chain, fence, .. } = predecessor else { return false };
    older.id == *id && older.genesis.base == *base && older.genesis.members == *members
        && fence.check_for(older.id, older.genesis.predecessor_end(), &older.genesis.members, verifier).is_ok_and(|(recovered, at, _)| recovered == *end && at == *chain)
}

/// What [`SeatLifecycle::roll`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Roll {
    /// The writer needs no roll.
    NotDue,
    /// It rolled in place off a segment whose end the roll's fence recovered.
    InPlace(Lsn),
    /// Its segment may be fenced: it rolled nothing, and seals onward by teardown.
    Fenced,
    /// The roll failed after its fence went out: the seat holds no capability.
    Lost,
}

/// The head this database opened its writer under.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriterSeat {
    /// The head version its own CAS installed, which its epoch names. A roll in place moves the head past it: a seal
    /// expects the version [`seat_version`] reads.
    pub(crate) version: HeadVersion,
    /// The `through` of the root this writer opened from.
    pub(crate) opened: Lsn,
}

/// Where this database stands on the head register, as a writer, and how far a park of its seat has gone.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Seating {
    /// Not seated: a scratch database, or one whose seat a move or a park's seal ended.
    Unseated,
    Seated(WriterSeat),
    /// A park is flushing the seat: admission refuses new batches until it returns.
    Parking(WriterSeat),
    /// A park's fence withdrew the writer; the head still names the seat until [`SeatLifecycle::seal_parked`] installs
    /// the parked root.
    Parked(WriterSeat),
    /// An adapter handoff fenced this database's segment and withdrew its writer. The head still names the segment
    /// until a successor's seal lands over it; only [`SeatLifecycle::open_writer`] here leaves this state.
    HandedOff,
}

impl Seating {
    pub(crate) fn held(self) -> Option<WriterSeat> {
        match self {
            Self::Seated(seat) | Self::Parking(seat) | Self::Parked(seat) => Some(seat),
            Self::Unseated | Self::HandedOff => None,
        }
    }

    pub(crate) fn parking(self) -> bool {
        matches!(self, Self::Parking(_))
    }
}

pub(super) struct SeatState {
    /// The epoch this database opened under when it won a seat.
    pub(super) epoch: Option<WriterEpoch>,
    pub(super) seating: Seating,
    /// The head register a reader queries once the control plane hands it over.
    pub(super) fresh: Option<super::FreshProbe>,
    pub(super) assigned_follower: std::sync::Weak<()>,
    /// What the writer this database opens admits under its suspension register ([`super::suspension`]).
    pub(super) admission: rtdb_directory::registers::suspension::WriterAdmission,
    /// Under a decided suspension, the head through which this writer read its rolled segments: none ending above it
    /// drops ([`MultiDatabase::drop_limit`](super::MultiDatabase)).
    pub(super) segments_read: u64,
}

impl SeatState {
    pub(super) fn unseated() -> Self {
        Self {
            epoch: None, seating: Seating::Unseated, fresh: None, assigned_follower: std::sync::Weak::new(),
            admission: rtdb_directory::registers::suspension::WriterAdmission::Serving { retired_through: 0 },
            segments_read: 0,
        }
    }
}

pub struct SeatLifecycle<'a> {
    pub(super) database: &'a mut MultiDatabase,
}

impl MultiDatabase {
    pub fn seat_lifecycle(&mut self) -> SeatLifecycle<'_> {
        SeatLifecycle { database: self }
    }
}

pub struct SeatStatus<'a> {
    pub(super) database: &'a MultiDatabase,
}

impl MultiDatabase {
    pub fn seat_status(&self) -> SeatStatus<'_> {
        SeatStatus { database: self }
    }
}

impl SeatLifecycle<'_> {
    /// Opens a read-only seat from a checked head and its committed tail, optionally replaying from an older root.
    pub(crate) async fn open_reader(
        &mut self, log: DatabaseLog, head: Versioned<Head>, store: &dyn ObjectStore, opening: Option<ColdRoot>,
    ) -> Result<()> {
        let database = &mut *self.database;
        let root = match head.value {
            cold @ Head::Cold { .. } => ColdImage::of_cold_head(&cold).ok_or_else(super::no_writer)?,
            hot @ Head::Hot { .. } => {
                let segment = hot.segment().ok_or_else(super::no_writer)?;
                let (root, tail) = walk(&log, store, &segment).await?;
                let clock = database.options.runtime_clock;
                let seat = Seat {
                    log: log.clone(), writer: Arc::new(SeatWriter::reading(segment, tail, move || clock.runtime_now())), epoch: Epoch(head.version.0),
                    witnessed: Arc::clone(&database.witnessed),
                };
                database.db_log = database.db_log.seated(seat);
                root
            }
            Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
        };
        let root = match opening {
            Some(opening) => opening,
            None => root.decode()?,
        };
        let state = Committed::from_cold(log.database(), &database.catalogs, database.options.adapter_receipt_retention, &root).await?;
        database.install_committed(state);
        database.seat_lifecycle().read_fresh(super::FreshProbe::new(log));
        if database.db_log.seat().is_some() {
            database.refresh().await?;
        }
        Ok(())
    }

    /// Installs this database as the writer of the `Hot` head `won` names, and reports the position it opened at.
    ///
    /// It reads the head first and refuses `rtdb/no-writer` unless the head names `won.segment` at `won.version`: a
    /// writer appends nothing until it has observed its own CAS (SPEC r4 §2.3). It opens from `won.root`, replays the
    /// records above it from `won.tail` and its own segment, settles what a previous writer left
    /// pending, and only then appends. A fork child's first writer appends `Forked` as the first record of its own,
    /// right after the parent root's `through`.
    /// When the genesis names the root it opens from, the root's basis is checked as [`SeatLifecycle::check_root_basis`]
    /// checks it.
    pub async fn open_writer(&mut self, won: Won) -> Result<Pos> {
        self.database.check_quarantine(&won.log).await?;
        if self.database.write_state.writer.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/open-writer",
                "An active writer reopens only through a fresh database"));
        }
        let head = won.log.head().await.map_err(log_anomaly)?;
        match head.value {
            Head::Hot { segment, .. } if segment == won.segment().id && head.version == won.version => {}
            _ => return Err(super::no_writer()),
        }
        let cold = won.root.decode()?;
        let opened = won.root.through;
        let named = match &won.segment().genesis.predecessor {
            Predecessor::Root { digest, through, chain, basis } if root_digest(&won.root.root) == *digest => {
                if *through != opened {
                    return Err(Anomaly::fault("rtdb/root-mismatch", "The root a wake opens from is not exact where its genesis names it"));
                }
                basis.check(&won.log.db, *through, chain, won.root.last_masking, Some(&won.root.root), won.log.verifier.as_ref(), None)
                    .map_err(|_| fence_certificate())?;
                Some(basis.clone())
            }
            _ => None,
        };
        let Won { log, writer, version, root, mut tail } = won;
        if tail.is_empty()
            && let Predecessor::Checkpoint(checkpoint) = &writer.segment().genesis.predecessor
            && let Some(parked) = parked_undropped(&log, checkpoint).await?
        {
            tail.push(parked);
        }
        // Head versions only grow, so they order this writer's entries after every earlier writer's.
        let writer_epoch = WriterEpoch { epoch: Epoch(version.0) };
        self.database.keepers.seat(rtdb_log::KeeperWitness::new(&log));
        if self.database.seat_state.fresh.as_ref().is_none_or(|probe| probe.db() != log.database()) {
            self.database.seat_state.fresh = Some(super::FreshProbe::new(log.clone()));
        }
        let clock = self.database.runtime_clock();
        self.database.db_log = self.database.db_log.seated(Seat {
            log, writer: Arc::new(SeatWriter::new(writer, tail, move || clock.runtime_now())), epoch: writer_epoch.epoch,
            witnessed: Arc::clone(&self.database.witnessed),
        });
        self.database.seat_state.seating = Seating::Seated(WriterSeat { version, opened });
        self.database.clear_exact_mirror();
        let state = Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, &cold).await?;
        self.database.install_committed(state);
        if let Some(basis) = &named {
            self.check_root_basis(&cold, basis).await?;
        }
        // A predecessor that stopped between a ledger write and its mark left a committed erase or revocation whose retry
        // this writer acknowledges from the fold, so the mark covers it before anything is served.
        if let Some(marks) = self.database.options.domain_storage.masking_marks() {
            marks.repair(self.database.store.as_ref(), self.database.options.database).await?;
        }
        self.database.refresh().await?;
        self.database.witnessed.resume(self.database.state().witnessed.clone());
        if self.database.state().epoch > writer_epoch.epoch {
            return Err(super::no_writer());
        }
        self.database.seat_state.epoch = Some(writer_epoch);
        let unwritten = self.database.state().head == opened;
        if matches!(cold, ColdRoot::Fork(_) | ColdRoot::Empty { .. }) && unwritten {
            // A failover finds these bytes only as a root object, so a creator that skipped writing it is covered here.
            super::roots::put_birth_root(self.database.store.as_ref(), self.database.options.database, &root).await?;
        }
        if matches!(cold, ColdRoot::Root(_)) && matches!(root.basis, RootBasis::Checkpoint(_) | RootBasis::Reroot { .. }) {
            super::roots::put_cold_if_missing(self.database.store.as_ref(), self.database.options.database, writer_epoch.epoch.0, &root).await?;
        }
        let first = match cold {
            ColdRoot::Fork(fork) if unwritten => Some(rtdb_format::db_log::Record::Forked {
                parent: fork.parent, at: fork.at, root: fork.root, cap: fork.as_of().map(|cap| cap.0),
            }),
            _ => None,
        };
        self.database.start_writer(writer_epoch, first).await?;
        let state = self.database.state();
        Ok(Pos(state.coordinates.position(state.head)?))
    }

    /// What Logkeeper's check of `basis`, the basis `cold` was installed on, cannot see, with `cold`'s fold installed:
    /// - a fork child's `RootBasis::Fork` caps the parent checkpoint at its own `through`, and the parent root object
    ///   that checkpoint names holds the publication the child's `ForkRoot` inherits ([`FORK_ROOT_BASIS`]); the object, read
    ///   from the store, is remembered for Logkeeper's `RootFetch`, and an open whose read of it fails is refused;
    /// - a cold re-root's `prev` names a root object of this database ([`REROOT_ROOT`]), which an open must read, and its
    ///   newest leaf is the `Restored` record the new root's fold carries ([`REROOT_LEAVES`]). Logkeeper checks only
    ///   that the leaves fold the previous chain onto the new one, so a re-root naming leaves of records its root does
    ///   not hold would pass.
    async fn check_root_basis(&self, cold: &ColdRoot, basis: &RootBasis) -> Result<()> {
        match (cold, basis) {
            (ColdRoot::Fork(fork), RootBasis::Fork { parent, cap }) => {
                if Uuid::from_u128(parent.db.db.0) != fork.parent || *cap != parent.through {
                    return Err(Anomaly::fault(FORK_ROOT_BASIS, "A fork child's basis names another parent root than its ForkRoot"));
                }
                let image = super::roots::object_at(self.database.store.as_ref(), fork.parent, parent.through).await?;
                let inherited = matches!(image.decode()?, ColdRoot::Root(root)
                    if root.root_publish.through.0 == fork.at && root.root_publish.root == fork.root);
                if !parent.names(&image.root) || !inherited {
                    return Err(Anomaly::fault(FORK_ROOT_BASIS, "A fork child's basis names another parent root than its ForkRoot"));
                }
                self.database.options.domain_storage.parent_roots().remember_object(parent.db.clone(), &image);
                Ok(())
            }
            (ColdRoot::Fork(_), _) => Err(Anomaly::fault(FORK_ROOT_BASIS, "A fork child's head is not on a `RootBasis::Fork`")),
            (ColdRoot::Root(_), RootBasis::Reroot { prev, leaves }) => {
                let previous = super::roots::object_at(self.database.store.as_ref(), self.database.options.database, prev.through).await?;
                if !prev.names(&previous.root) {
                    return Err(Anomaly::fault(REROOT_ROOT, "A re-root's basis names another root than the one it replaced"));
                }
                let state = self.database.state();
                let at = state.coordinates.position(cold_through(cold))?;
                let leaf = super::restore::folded_restore_leaf(&state.transactions.head().meta, at)?;
                if leaves.last() != Some(&leaf) {
                    return Err(Anomaly::fault(REROOT_LEAVES, "A re-root's newest leaf is not the Restored record its root folded"));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// The writer's roll in place, when it must roll ([`SeatStatus::needs_reseal`]) and its segment is unfenced
    /// ([`SeatWriter::unfenced`]): the segment's lifetime or record count, or a lost member. Its seat's capability seals
    /// the head onto a fresh segment and `K_S` ([`SeatWriter::roll`]), handing over the newest checkpoint a root object
    /// carries in the old segment, while the database, its seat and its epoch stay and the appends in flight on the old
    /// segment return first.
    /// A fenced reseal never rolls in place: it answers [`Roll::Fenced`], and the writer seals onward by teardown.
    /// A fence that lands after the check makes the roll lose the head CAS to the fencer's seal, over the same fence
    /// certificate: that answers [`Roll::Fenced`] or [`Roll::Lost`], and is never retried in place.
    /// Any other refusal decided before any fence leaves the writer on its old segment and fails; after any other, the
    /// seat holds no capability and appends nothing more ([`Roll::Lost`]).
    pub async fn roll(&mut self) -> Result<Roll> {
        if !self.database.seat_status().needs_reseal() {
            return Ok(Roll::NotDue);
        }
        let seat = self.database.db_log.seat().cloned().ok_or_else(super::no_writer)?;
        self.database.check_quarantine(&seat.log).await?;
        if !seat.writer.unfenced(seat.log.reads.as_ref()).await {
            return Ok(Roll::Fenced);
        }
        let from = seat.segment().id;
        let checkpoint = super::roots::newest_checkpoint_in(self.database.store.as_ref(), self.database.options.database, from).await?;
        match seat.writer.roll(from, checkpoint).await {
            Ok(end) => Ok(Roll::InPlace(end)),
            Err(_) if !seat.writer.holds().await => Ok(Roll::Lost),
            // A fencer's seal won the head, or a call drained after the check was answered `Fenced` or `Unknown`: final,
            // the writer tears down rather than roll in place.
            Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Fenced)) => Ok(Roll::Fenced),
            Err(error) => Err(write_anomaly(error)),
        }
    }

    /// Withdraws the writer, as a fence of its segment does, and takes the capability to write the segment out of its
    /// seat once every append and checkpoint in flight has returned: what the writer's self-seal consumes. `None` when
    /// no writer is seated here, or its capability was already taken.
    pub async fn withdraw(&mut self) -> Option<Withdrawn> {
        self.database.seat_state.epoch = None;
        self.database.writes().withdraw_writer();
        let seat = self.database.db_log.seat()?.clone();
        let writer = seat.writer.withdraw().await?;
        Some(Withdrawn { log: seat.log, writer })
    }

    /// Starts a park of the seated writer: admission refuses new batches until [`Self::end_parking`].
    pub(super) fn begin_parking(&mut self) -> Result<WriterSeat> {
        let Seating::Seated(seat) = self.database.seat_state.seating else { return Err(super::no_writer()) };
        self.database.seat_state.seating = Seating::Parking(seat);
        Ok(seat)
    }

    /// Ends the park [`Self::begin_parking`] started: `Parked` once its fence withdrew the writer, else seated again.
    pub(super) fn end_parking(&mut self, fenced: bool) {
        if let Seating::Parking(seat) = self.database.seat_state.seating {
            self.database.seat_state.seating = if fenced { Seating::Parked(seat) } else { Seating::Seated(seat) };
        }
    }
}

impl SeatStatus<'_> {
    /// A member of this writer's segment fenced or expired it, or was lost, or the segment nears its lifetime: the writer
    /// must roll, in place ([`SeatLifecycle::roll`]) or by a self-seal ([`SeatLifecycle::withdraw`], then
    /// [`Withdrawn::reseal`]).
    pub fn needs_reseal(&self) -> bool {
        self.database.quarantine.is_some() || self.database.db_log.seat().is_some_and(|seat| seat.writer.needs_reseal())
    }

    /// When this writer's segment comes due to roll by its age alone (`SeatWriter::roll_due`); `None` with no seat.
    pub fn roll_due(&self) -> Option<tokio::time::Instant> {
        self.database.db_log.seat().map(|seat| seat.writer.roll_due())
    }

    /// The head version this writer's next seal expects, once [`SeatLifecycle::open_writer`] installed it.
    pub fn head_version(&self) -> Option<HeadVersion> {
        self.database.seat_state.seating.held().map(|seat| seat.version)
    }

    /// An adapter handoff ([`SeatLifecycle::adapter_handoff`]) fenced this database's segment and withdrew its writer,
    /// and no writer was opened here since. A writer recovering an interrupted write is not handed off.
    pub fn handed_off(&self) -> bool {
        matches!(self.database.seat_state.seating, Seating::HandedOff)
    }
}

/// The head version a seal over `seat` expects: the head's, while it names the seat's segment, else `rtdb/no-writer`.
pub(super) async fn seat_version(seat: &Seat) -> Result<HeadVersion> {
    let head = seat.log.head().await.map_err(log_anomaly)?;
    match head.value {
        Head::Hot { segment, .. } if segment == seat.segment().id => Ok(head.version),
        _ => Err(super::no_writer()),
    }
}

/// The code of a fork child whose head's basis is not a `Fork` naming the parent root its `ForkRoot` names.
pub const FORK_ROOT_BASIS: &str = "rtdb/fork-basis";

/// The code of a cold re-root whose basis names a root other than the root object it replaced.
pub const REROOT_ROOT: &str = "rtdb/reroot-root";

/// The code of a cold re-root whose leaves are not the leaf of the `Restored` record its root folded.
pub const REROOT_LEAVES: &str = "rtdb/reroot-leaves";

/// Checks a head value read from a register before anything acts on it: following its `successor`, adopting it,
/// answering `Gone` or `Elsewhere` from it, waking, restoring, reading or forking from it, a timer settling on it. The
/// register's compare-and-set cannot inspect values (the TLA+ round-2 reader rule), so every reader checks the
/// `RootBasis` a `Cold` or `End` carries rather than trust whoever wrote it: [`DatabaseLog::check_head`], under the cell
/// CA's verifier. Refuses [`FENCE_CERTIFICATE`] when:
/// - the basis does not admit the position and chain the head records: a fence certificate whose replies are not from
///   distinct members of the sealed segment under keeper identities the cell CA issued, a quorum's certificate on a
///   declared loss or a minority's anywhere else, a re-root whose leaves do not fold the previous chain to this one, or
///   an `Empty` basis off position zero. A head stripped of its basis has none of these to show;
/// - an `End`'s cause is `Lost` and its basis is not a declared loss's, or the other way round.
///
/// A `Hot` value passes: keepers and the genesis walk check its genesis.
pub fn checked_head(log: &DatabaseLog, head: &Head) -> Result<()> {
    log.check_head(head).map_err(|_| fence_certificate())
}

/// The position a database's own root is exact at.
fn cold_through(cold: &ColdRoot) -> Lsn {
    match cold {
        ColdRoot::Root(root) => root.through,
        ColdRoot::Empty { .. } | ColdRoot::Fork(_) => Lsn(0),
    }
}

pub(super) fn fence_certificate() -> Anomaly {
    Anomaly::fault(FENCE_CERTIFICATE, "A head's root basis does not admit the end and chain it records")
}

/// A log refusal as the anomaly a caller of the writer's entry points sees.
pub fn log_anomaly(error: Refusal) -> Anomaly {
    match error {
        Refusal::HeadMoved { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/head-moved",
            "The head moved since it was read"),
        Refusal::TailBeyondRoot { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/tail-beyond-root",
            "The log recovered records past the root"),
        Refusal::RootBeyondTail { .. } => Anomaly::fault("rtdb/root-beyond-tail", "A root claims positions the log does not hold"),
        Refusal::StaleRoot { .. } => Anomaly::fault("rtdb/stale-root", "A re-root does not move past the parked root"),
        Refusal::ChainMismatch { .. } => Anomaly::fault("rtdb/chain-mismatch",
            "A park names a log chain digest other than the one its fence recovered"),
        Refusal::EndMismatch { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/end-mismatch",
            "The log recovered an end other than the one the terminal seal expected"),
        Refusal::InvalidFence | Refusal::InvalidBasis => Anomaly::fault(FENCE_CERTIFICATE,
            "A fence certificate or root basis does not admit the recorded end and chain"),
        Refusal::ForkParent => Anomaly::fault(FENCE_CERTIFICATE, "The child's `RootBasis::Fork` does not match the parent root"),
        Refusal::RootUnavailable => Anomaly::new(AnomalyCategory::Unavailable, "rtdb/log-unavailable",
            "The fork's parent root could not be read"),
        Refusal::NotLost => Anomaly::new(AnomalyCategory::Conflict, "rtdb/not-lost",
            "A quorum of the segment answered its fence: nothing is lost, so seal or fail over instead"),
        Refusal::Fenced | Refusal::Expired | Refusal::NotWriter | Refusal::NotSilent { .. } => super::no_writer(),
        Refusal::NotInScope => Anomaly::fault("rtdb/log-scope", "The log refused this node's certificate for the database's cell and pool"),
        Refusal::UnprovenLoss => Anomaly::incorrect("rtdb/unproven-loss", "A declared loss needs evidence naming a lost quorum"),
        Refusal::Ended { .. } => Anomaly::gone("The database has ended"),
        Refusal::NotFound => Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-database", "The database has no head"),
        Refusal::Exists => Anomaly::new(AnomalyCategory::Conflict, "rtdb/database-exists", "The database already has a head"),
        Refusal::Busy => Anomaly::new(AnomalyCategory::Busy, "rtdb/log-busy", "The log is throttling"),
        Refusal::Equivocated { .. } => Anomaly::fault(rtdb_log::WRITER_EQUIVOCATED,
            "An append's seal equivocates with one the keepers hold under the writer's key"),
        Refusal::FormatUnsupported | Refusal::Corrupted | Refusal::Exhausted => {
            Anomaly::fault("rtdb/log-format", "The log served a value this build cannot read")
        }
        Refusal::NotFenced | Refusal::Needed { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/segment-needed",
            "The database still needs the segment"),
        Refusal::Trimmed { .. } => Anomaly::incorrect(rtdb_types::HISTORY_WINDOW,
            "The read is below what the log retains; its records are in the root a trim was covered by"),
        memo @ Refusal::MemoTooLarge { .. } => rtdb_log::log_error(memo),
        Refusal::Gap { .. } | Refusal::Full | Refusal::Punctured | Refusal::TooLarge { .. } | Refusal::Unreachable
        | Refusal::Uncommitted { .. } => {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb/log-unavailable", "The log did not answer")
        }
    }
}

/// A log write's failure as the anomaly a caller of the writer's entry points sees: a definite refusal as
/// [`log_anomaly`] maps it, and an outcome nobody settled as [`LOG_UNKNOWN`], which the caller settles by re-reading
/// the head before it acts on the write.
pub fn write_anomaly(error: WriteError) -> Anomaly {
    match error {
        WriteError::Definite(refusal) => log_anomaly(refusal),
        WriteError::Unknown(unknown) => Anomaly::new(AnomalyCategory::Unavailable, LOG_UNKNOWN,
            format!("The log may or may not have applied the write ({:?})", unknown.cause)),
    }
}
