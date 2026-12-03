//! The writer's entry points on the head register (IDEAL §2, SPEC r4 §3): a writer is installed on a `Hot` head whose
//! CAS it won, and appends only to that head's segment.

use std::sync::Arc;

use rtdb_store::ObjectStore;
use rtdb_stream_journal::{
    Epoch, Lsn,
    log::{
        DbId, ForkFrom, Head, HeadVersion, IdentityVerifier, Log, LogError, Predecessor, RootBasis, SegmentRef, Versioned, continues,
        root_digest,
    },
};
use rtdb_types::{Anomaly, AnomalyCategory, Result, kernel::Pos};
use uuid::Uuid;

use super::{MultiDatabase, Tenure, fork::ParentRoot, roots::{ColdImage, ColdRoot, root_key}};
use crate::{journal::Seat, replay::Committed};

/// A `Hot` head this node's CAS installed: `segment` is the one this writer alone appends to.
#[derive(Clone)]
pub struct Won {
    pub log: Arc<dyn Log>,
    pub db: DbId,
    /// The head's version after the CAS, which the writer's next seal expects.
    pub version: HeadVersion,
    pub segment: SegmentRef,
    /// The root the writer opens from: on a wake, the `Cold` head the CAS replaced; on a failover or a move, what
    /// [`Won::failover`] finds.
    pub root: ColdImage,
    /// The fenced segments that hold the records between `root` and `segment`, oldest first: empty on a wake.
    pub tail: Vec<SegmentRef>,
}

impl Won {
    /// The `Won` of a failover, a move or a reseal onto new members, where the CAS that returned `won` replaced a `Hot`
    /// head: walks the genesis predecessors from the genesis `won` carries down to the newest root object, and takes
    /// every fenced segment above that root as the tail. Each step checks the recorded end against the seal its
    /// predecessor's writer signed, and refuses `rtdb/predecessor-unsigned` otherwise.
    /// A walk that reaches a parked root older than every root object, or a database with none, opens from that root,
    /// which is `Empty` or has its own object. Refuses `rtdb/root-missing` otherwise, `rtdb/root-mismatch` when the
    /// root object at a parked root's position is not the root the genesis names by digest, and [`FENCE_CERTIFICATE`]
    /// when the genesis's `RootBasis` does not admit the `through` and chain it names: the root object carries neither,
    /// so the basis Logkeeper carries is what binds them.
    pub async fn failover(log: Arc<dyn Log>, store: &dyn ObjectStore, db: DbId, won: Versioned) -> Result<Self> {
        let Some(current) = won.head.segment() else { return Err(super::no_writer()) };
        let version = won.version;
        let newest = super::roots::newest_cold(store, db.0).await?;
        let mut tail = Vec::new();
        let mut segment = current.clone();
        let root = loop {
            let covering = newest.as_ref().filter(|root| root.through() >= segment.genesis.floor());
            match (&segment.genesis.predecessor, covering) {
                (Predecessor::Root { digest, through, chain, basis }, Some(root)) if root.through() == *through => {
                    if root_digest(&root.encode()?) != *digest {
                        return Err(Anomaly::fault("rtdb/root-mismatch", "The root object is not the root the genesis continues"));
                    }
                    basis.check(*through, chain, log.verifier()).map_err(|_| fence_certificate())?;
                    break root.clone();
                }
                (_, Some(root)) => break root.clone(),
                (Predecessor::Segment { .. }, None) => {
                    let older = log.predecessor(&segment).await.map_err(log_anomaly)?
                        .ok_or_else(|| Anomaly::fault("rtdb/genesis-missing", "A segment's predecessor has no genesis"))?;
                    if !continues(&older, &segment.genesis.predecessor, log.verifier()) {
                        return Err(Anomaly::fault("rtdb/predecessor-unsigned",
                            "A segment's recorded predecessor end is not what that predecessor's writer signed"));
                    }
                    tail.push(older.clone());
                    segment = older;
                }
                // A database's birth root carries its window, so only its root object, written before its first append,
                // can stand for it.
                (Predecessor::Root { .. } | Predecessor::Empty, None) => {
                    return Err(Anomaly::fault("rtdb/root-missing", "The root a genesis continues has no root object"));
                }
            }
        };
        tail.reverse();
        Ok(Self { log, db, version, segment: current, root: ColdImage::of(&root)?, tail })
    }

    /// The writer's self-seal (SPEC r4 Q1(a)): seals the head, which names this key's segment, onto fresh members with
    /// this key as writer, and returns the `Won` a fresh residence opens with. The residence writing the old segment
    /// withdraws first ([`MultiDatabase::needs_reseal`] says when).
    pub async fn reseal(log: Arc<dyn Log>, store: &dyn ObjectStore, db: DbId) -> Result<Self> {
        let won = log.reseal(db).await.map_err(log_anomaly)?;
        Self::failover(log, store, db, won).await
    }
}

/// The head this residence writes under: its database and the version its next seal expects.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriterSeat {
    pub(crate) db: DbId,
    pub(crate) version: HeadVersion,
    /// The `through` of the root this writer opened from.
    pub(crate) opened: Lsn,
}

/// Where this residence stands on the head register, as a writer.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Seating {
    /// Not seated: a scratch residence, or one whose seat a move or a park ended.
    Unseated,
    Seated(WriterSeat),
    /// An adapter handoff fenced this residence's segment and withdrew its writer. The head still names the segment
    /// until a successor's claim seals over it; only [`MultiDatabase::open_writer`] here leaves this state.
    HandedOff,
}

impl Seating {
    pub(crate) fn held(self) -> Option<WriterSeat> {
        match self {
            Self::Seated(seat) => Some(seat),
            Self::Unseated | Self::HandedOff => None,
        }
    }
}

impl MultiDatabase {
    /// Installs this residence as the writer of the `Hot` head `won` names, and reports the position it opened at.
    ///
    /// It reads the head first and refuses `rtdb/no-writer` unless the head names `won.segment` at `won.version`: a
    /// writer appends nothing until it has observed its own CAS (SPEC r4 §2.3). It opens from `won.root`, replays the
    /// records above it from `won.tail` and its own segment, settles what a previous writer left
    /// pending, and only then appends. A fork child's first writer appends `Forked` as the first record of its own,
    /// right after the parent root's `through`.
    /// When the genesis names the root it opens from, the root's basis is checked as [`MultiDatabase::check_root_basis`]
    /// checks it.
    pub async fn open_writer(&mut self, won: Won) -> Result<Pos> {
        if self.writer.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/open-writer",
                "An active writer reopens only through a fresh residence"));
        }
        let head = won.log.head(won.db).await.map_err(log_anomaly)?;
        match head.head {
            Head::Hot { segment, .. } if segment == won.segment.id && head.version == won.version => {}
            _ => return Err(super::no_writer()),
        }
        let cold = won.root.decode()?;
        let named = match &won.segment.genesis.predecessor {
            Predecessor::Root { digest, through, chain, basis } if root_digest(&won.root.root) == *digest => {
                if *through != cold.through() {
                    return Err(Anomaly::fault("rtdb/root-mismatch", "The root a wake opens from is not exact where its genesis names it"));
                }
                basis.check(*through, chain, won.log.verifier()).map_err(|_| fence_certificate())?;
                Some(basis.clone())
            }
            _ => None,
        };
        // Head versions only grow, so they order this writer's entries after every earlier writer's.
        let tenure = Tenure { epoch: Epoch(won.version.0) };
        self.stream = self.stream.seated(Seat {
            log: Arc::clone(&won.log), segment: won.segment, tail: won.tail, epoch: tenure.epoch,
            witnessed: Arc::clone(&self.witnessed),
        });
        self.seat = Seating::Seated(WriterSeat { db: won.db, version: won.version, opened: cold.through() });
        if self.fresh.as_ref().is_none_or(|probe| probe.db() != won.db) {
            self.fresh = Some(super::FreshProbe::new(Arc::clone(&won.log), won.db));
        }
        self.clear_exact_mirror();
        let state = Committed::from_cold(self.options.database, &self.catalogs, &cold).await?;
        self.install_committed(state);
        if let Some(basis) = &named {
            self.check_root_basis(&cold, basis).await?;
        }
        self.refresh().await?;
        self.witnessed.resume(self.state().witnessed.clone());
        if self.state().epoch > tenure.epoch {
            return Err(super::no_writer());
        }
        self.tenure = Some(tenure);
        let unwritten = self.state().head == cold.through();
        if matches!(cold, ColdRoot::Fork(_) | ColdRoot::Empty { .. }) && unwritten {
            // A failover finds these bytes only as a root object, so a creator that skipped writing it is covered here.
            super::roots::put_birth_root(self.store.as_ref(), self.options.database, &won.root).await?;
        }
        let first = match cold {
            ColdRoot::Fork(fork) if unwritten => Some(rtdb_format::journal::Record::Forked {
                parent: fork.parent, at: fork.at, root: fork.root, cap: fork.cap().map(|cap| cap.0),
            }),
            _ => None,
        };
        self.start_writer(tenure, first).await?;
        let state = self.state();
        Ok(Pos(state.coordinates.position(state.head)?))
    }

    /// What Logkeeper's check of `basis`, the basis `cold` was installed on, cannot see, with `cold`'s fold installed:
    /// - a fork child's `RootBasis::Fork` names the parent, and the parent root its `ForkRoot` names at the `through`
    ///   its log continues after ([`FORK_BASIS`]); the parent root, read from the store by that digest, is remembered
    ///   for Logkeeper's `RootFetch`, and a read that fails only goes unremembered;
    /// - a cold re-root's `prev` names the root object it replaced ([`REROOT_ROOT`]), and its one leaf is the
    ///   `Restored` record the new root's fold carries ([`REROOT_LEAVES`]). Logkeeper checks only that the leaves fold
    ///   the previous chain onto the new one, so a re-root naming leaves of records its root does not hold would pass.
    async fn check_root_basis(&self, cold: &ColdRoot, basis: &RootBasis) -> Result<()> {
        match (cold, basis) {
            (ColdRoot::Fork(fork), RootBasis::Fork { parent, from: ForkFrom::Root(prev), cap }) => {
                if Uuid::from_u128(parent.db.0) != fork.parent || prev.root != fork.parent_root
                    || prev.through != fork.log_through || *cap != fork.log_through
                {
                    return Err(Anomaly::fault(FORK_BASIS, "A fork child's basis names another parent root than its ForkRoot"));
                }
                let named = ParentRoot { parent: parent.clone(), prev: (**prev).clone(), last_masking: fork.last_masking };
                match named.object(self.store.as_ref()).await {
                    Ok(bytes) => self.options.domain_storage.parent_roots().remember_root(parent.clone(), prev, bytes),
                    Err(error) => tracing::warn!(database = %self.options.database, code = %error.code,
                        "A fork child's parent root was not read, so a proof over it reads it again"),
                }
                Ok(())
            }
            (ColdRoot::Fork(_), _) => Err(Anomaly::fault(FORK_BASIS, "A fork child's head is not on a Fork basis")),
            (ColdRoot::Root(_), RootBasis::Reroot { prev }) => {
                match self.store.get(&root_key(self.options.database, prev.through)?).await {
                    Ok(previous) if root_digest(&previous) != prev.root => {
                        return Err(Anomaly::fault(REROOT_ROOT, "A re-root's basis names another root than the one it replaced"));
                    }
                    Ok(_) => {}
                    Err(rtdb_storage::Error::MissingObject(_)) => tracing::warn!(database = %self.options.database,
                        "The root a re-root replaced has been collected, so its digest goes unchecked"),
                    Err(error) => return Err(error.into()),
                }
                let state = self.state();
                let at = state.coordinates.position(cold.through())?;
                let leaf = super::restore::folded_restore_leaf(&state.transactions.head().meta, at)?;
                if prev.leaves.as_slice() != std::slice::from_ref(&leaf) {
                    return Err(Anomaly::fault(REROOT_LEAVES, "A re-root's leaves are not the Restored record its root folded"));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// A member of this writer's segment fenced or expired it, or was lost: the writer must self-seal ([`Won::reseal`]).
    pub fn needs_reseal(&self) -> bool {
        self.stream.seat().is_some_and(|seat| seat.log.needs_reseal(seat.segment.id))
    }

    /// The head version this writer's next seal expects, once [`MultiDatabase::open_writer`] installed it.
    pub fn head_version(&self) -> Option<HeadVersion> {
        self.seat.held().map(|seat| seat.version)
    }

    /// An adapter handoff ([`MultiDatabase::adapter_handoff`]) fenced this residence's segment and withdrew its writer,
    /// and no writer was opened here since. A writer recovering an interrupted write is not handed off.
    pub fn handed_off(&self) -> bool {
        matches!(self.seat, Seating::HandedOff)
    }
}

/// The code of a head whose fence certificate does not admit the end it records, or a log refusal of one
/// (`LogError::InvalidFence`).
pub const FENCE_CERTIFICATE: &str = "rtdb/fence-certificate";

/// The code of a fork child whose head's basis is not a `Fork` naming the parent root its `ForkRoot` names.
pub const FORK_BASIS: &str = "rtdb/fork-basis";

/// The code of a cold re-root whose basis names a root other than the root object it replaced.
pub const REROOT_ROOT: &str = "rtdb/reroot-root";

/// The code of a cold re-root whose leaves are not the leaf of the `Restored` record its root folded.
pub const REROOT_LEAVES: &str = "rtdb/reroot-leaves";

/// Checks a head value read from a register before anything acts on it: following its `successor`, adopting it,
/// answering `Gone` or `Elsewhere` from it, waking, restoring, reading or forking from it, a timer settling on it. The
/// register's compare-and-set cannot inspect values (the TLA+ round-2 reader rule), so every reader checks the
/// `RootBasis` a `Cold` or `End` carries rather than trust whoever wrote it: Logkeeper's `Head::check_basis` under
/// `verifier`, the cell CA's ([`Log::verifier`]). Refuses [`FENCE_CERTIFICATE`] when:
/// - the basis does not admit the position and chain the head records: a fence certificate whose replies are not from
///   distinct members of the sealed segment under keeper identities the cell CA issued, a quorum's certificate on a
///   declared loss or a minority's anywhere else, a re-root whose leaves do not fold the previous chain to this one, or
///   an `Empty` basis off position zero. A head stripped of its basis has none of these to show;
/// - an `End` is `lost` and its basis is not a declared loss's, or the other way round.
///
/// A `Hot` value passes: keepers and the genesis walk check its genesis.
pub fn checked_head(head: &Head, verifier: &dyn IdentityVerifier) -> Result<()> {
    head.check_basis(verifier).map_err(|_| fence_certificate())
}

pub(super) fn fence_certificate() -> Anomaly {
    Anomaly::fault(FENCE_CERTIFICATE, "A head's root basis does not admit the end and chain it records")
}

/// A log refusal as the anomaly a caller of the writer's entry points sees.
pub(crate) fn log_anomaly(error: LogError) -> Anomaly {
    match error {
        LogError::Moved { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/head-moved",
            "The head moved since it was read"),
        LogError::TailBeyondRoot { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/tail-beyond-root",
            "The log recovered records past the root"),
        LogError::RootBeyondTail { .. } => Anomaly::fault("rtdb/root-beyond-tail", "A root claims positions the log does not hold"),
        LogError::StaleRoot { .. } => Anomaly::fault("rtdb/stale-root", "A re-root does not move past the parked root"),
        LogError::ChainMismatch { .. } => Anomaly::fault("rtdb/chain-mismatch",
            "A park names a log chain digest other than the one its fence recovered"),
        LogError::InvalidFence | LogError::InvalidBasis => Anomaly::fault(FENCE_CERTIFICATE,
            "A fence certificate or root basis does not admit the recorded end and chain"),
        LogError::ForkParent => Anomaly::fault(FENCE_CERTIFICATE, "The fork basis does not match the parent root"),
        LogError::RootUnavailable => Anomaly::new(AnomalyCategory::Unavailable, "rtdb/log-unavailable",
            "The fork's parent root could not be read"),
        LogError::ChainTooLong { links, max } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/chain-too-long",
            format!("The fork basis crosses {links} log segments, above the limit of {max}")),
        LogError::NotLost => Anomaly::new(AnomalyCategory::Conflict, "rtdb/not-lost",
            "A quorum of the segment answered its fence: nothing is lost, so seal or fail over instead"),
        LogError::Fenced | LogError::Expired | LogError::NotWriter | LogError::NotSilent { .. } => super::no_writer(),
        LogError::NotInScope => Anomaly::new(AnomalyCategory::Forbidden, "rtdb/log-scope", "The database is outside this node's scope"),
        LogError::UnprovenLoss => Anomaly::incorrect("rtdb/unproven-loss", "A declared loss needs evidence naming a lost quorum"),
        LogError::Ended => Anomaly::gone("The database has ended"),
        LogError::NotFound => Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-database", "The database has no head"),
        LogError::Exists => Anomaly::new(AnomalyCategory::Conflict, "rtdb/database-exists", "The database already has a head"),
        LogError::Busy => Anomaly::new(AnomalyCategory::Busy, "rtdb/log-busy", "The log is throttling"),
        LogError::FormatUnsupported | LogError::Corrupted => Anomaly::fault("rtdb/log-format", "The log served a value this build cannot read"),
        LogError::NotFenced | LogError::Needed { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/segment-needed",
            "The database still needs the segment"),
        LogError::Gap { .. } | LogError::Full | LogError::Trimmed { .. } | LogError::Punctured | LogError::TooLarge { .. }
        | LogError::Unavailable => {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb/log-unavailable", "The log did not answer")
        }
    }
}
