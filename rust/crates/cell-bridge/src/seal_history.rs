use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use logkeeper_contract::{BatchSeal, Digest32, Lsn, SegmentGenesis, SegmentId, chain_base};
use rtdb_reclaim_ledger::seal_archive::Archive;
use rtdb_log::{DatabaseLog, log_address::names, log_error, segment_continuity::SegmentContinuation};
use rtdb_value::coord::Version;
use rtdb_frame_evidence::writer_evidence::VerifiedSeal;
use rtdb_fold_persisted::history::evidence::{archived_birth, archived_frame, live_frame};
use {rtdb_value::error::Anomaly, rtdb_log::{sealed_frame::{SealedBirth, SealedFrame, SealedFrames, SealedRestore}, writer_seal::WriterSeal}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_walk;

use page_step::{Begin, LiveBatch, Probe, RestoreSource, Source, advance, begin, ends, probe, probe_genesis, probe_page, retained_batch};
use restore_walk::{Next, RestoreWalk};

pub struct SealHistory {
    store: Arc<UnitStore>,
    domain: String,
}

pub enum HistoryStart {
    After(WriterSeal),
    Genesis { segment: SegmentId, chain: Digest32, position: Lsn },
}

enum PageAnchor {
    After(WriterSeal),
    Genesis(SegmentGenesis),
}

#[derive(Debug)]
pub enum HistoryError {
    Retired(u64),
    Undone(rtdb_history::lineage::RestoreMark),
    /// The database left the pool read: the route's pool and generation (round 28 G3).
    Moved { pool: rtdb_store::register::Pool, route_generation: rtdb_cell_records::records::RouteGeneration },
    Unsealable,
    Discontinuous,
    Read(Anomaly),
}

pub enum ChainEnd {
    More(Version),
    Birth,
    Floor(crate::floor_evidence::FloorEvidence),
}

pub struct RestoreChainPage {
    pub entries: Vec<SealedRestore>,
    pub end: ChainEnd,
}

impl From<Anomaly> for HistoryError {
    fn from(error: Anomaly) -> Self { Self::Read(error) }
}

impl SealHistory {
    pub fn new(store: Arc<UnitStore>, domain: String) -> Self {
        Self { store, domain }
    }

    /// The unit store the history and the lineage manifests are read from.
    pub fn store(&self) -> &UnitStore { &self.store }

    pub(crate) async fn kept_frame(&self, log: &DatabaseLog, at: Lsn) -> rtdb_value::error::Result<Option<SealedFrame>> {
        let held = archived_frame(self.store.as_ref(), &self.domain, log.database(), at, log.verifier.now().replication()).await?;
        Ok(page_step::named_frame(held.map(|frame| {
            let named = names(&frame.witness.genesis.log_ref, &log.db);
            (frame, named)
        })))
    }

    pub fn archive(&self, log: &DatabaseLog) -> Archive<'_> {
        Archive::new(self.store.as_ref(), &self.domain, log.database(), log.verifier.now().replication())
    }

    pub(crate) async fn kept_birth(&self, log: &DatabaseLog) -> rtdb_value::error::Result<Option<SealedBirth>> {
        Ok(self.kept_any_birth(log).await?.and_then(|birth| {
            let forked = birth.is_forked();
            page_step::fork_birth(birth, forked)
        }))
    }

    pub async fn kept_any_birth(&self, log: &DatabaseLog) -> rtdb_value::error::Result<Option<SealedBirth>> {
        archived_birth(&self.archive(log), |born| born.same_database(&log.db)).await
    }

    pub async fn page(
        &self, log: &DatabaseLog, start: HistoryStart, through: Lsn, max: usize,
    ) -> Result<Vec<SealedFrames>, HistoryError> {
        let database = log.database();
        let archive = Archive::new(self.store.as_ref(), &self.domain, database, log.verifier.now().replication());
        let at = match &start {
            HistoryStart::After(after) => batch(after)?.last,
            HistoryStart::Genesis { position, .. } => *position,
        };
        self.check_head(log, &start, at, through).await?;
        let page = Self::read_page(&archive, log, &start, at, through, max).await;
        self.check_head(log, &start, at, through).await?;
        page
    }

    async fn restore_head(
        log: &DatabaseLog, registers: &rtdb_cell_records::registers::Registers,
        here: (&rtdb_store::register::Cell, &rtdb_store::register::Pool),
    ) -> Result<rtdb_log::scoped_head::HeadObservation, HistoryError> {
        use logkeeper_contract::Head;
        let observed = log.observe_head().await.map_err(log_error)?;
        log.check_head(&observed.head.value).map_err(log_error)?;
        let ended = match &observed.head.value {
            Head::Ended { cut, .. } => Some(cut.through.0),
            Head::Open { .. } | Head::Sealed { .. } => None,
        };
        match page_step::restore_source(log.holds_pool(&observed.head), ended) {
            RestoreSource::Local => return Ok(observed),
            RestoreSource::Retired(end) => return Err(HistoryError::Retired(end)),
            RestoreSource::Departure => {}
        }
        let (cell, pool) = here;
        let db = rtdb_store::register::Db(log.database());
        Err(match registers.control_records().departure(cell, pool, db, &observed.head).await.map_err(HistoryError::Read)? {
            rtdb_cell_records::records::Departure::Moved(route) => {
                HistoryError::Moved { pool: route.pool, route_generation: route.generation }
            }
            rtdb_cell_records::records::Departure::Gone => HistoryError::Retired(observed.head.value.recorded().0),
        })
    }

    pub async fn restore_chain(
        &self, log: &DatabaseLog, registers: &rtdb_cell_records::registers::Registers, here: (&rtdb_store::register::Cell, &rtdb_store::register::Pool),
        from_marker: Option<u64>, max: usize,
    ) -> Result<RestoreChainPage, HistoryError> {
        let observed = Self::restore_head(log, registers, here).await?;
        let floor = rtdb_log::restorable_floor::RestorableFloor::from_head(&observed.head).map_err(log_error)?;
        let last = observed.last_restore(&log.db)?;
        let start = match begin(from_marker, floor.position, last.as_ref().map(|last| last.marker_version().0)) {
            Begin::At(marker) => Version(marker),
            Begin::NothingRestored => return Ok(RestoreChainPage { entries: Vec::new(), end: ChainEnd::Birth }),
            Begin::NoMarker => return Err(HistoryError::Discontinuous),
            Begin::Unknown => return Err(HistoryError::Unsealable),
        };
        let walk = RestoreWalk::from(start, floor.position, max);
        self.walk_restores(log, &observed, last.as_ref(), walk).await
    }

    async fn walk_restores(
        &self, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation,
        last: Option<&SealedRestore>, mut walk: RestoreWalk,
    ) -> Result<RestoreChainPage, HistoryError> {
        let mut entries = Vec::new();
        let end = loop {
            let marker = match walk.next() {
                Next::Read(marker) => marker,
                Next::More(marker) => break ChainEnd::More(marker),
                Next::Birth => break ChainEnd::Birth,
                Next::Floor => {
                    break ChainEnd::Floor(crate::floor_evidence::restorable_floor(log, observed, Some(self)).await?);
                }
            };
            let held = last.map(|entry| (entry.marker_version().0, entry));
            let entry = match page_step::head_restore(marker.0, held) {
                Some(entry) => entry.clone(),
                None => self.predecessor(log, marker).await?,
            };
            walk = walk.take(&entry.opening.fields).ok_or(HistoryError::Discontinuous)?;
            entries.push(entry);
        };
        Ok(RestoreChainPage { entries, end })
    }

    /// The signed opening of the `Restored` that `version`, a restore's predecessor, names (engine audit A9), at its own home LSN,
    /// resolved through the retained restore index. Anything else is unsealable.
    pub async fn predecessor(&self, log: &DatabaseLog, version: Version) -> Result<SealedRestore, HistoryError> {
        rtdb_reclaim_ledger::receipt_seals::restore_marker(self.store.as_ref(), &self.domain, &log.db, version, log.facts()).await?
            .ok_or(HistoryError::Unsealable)
    }

    async fn read_page(
        archive: &Archive<'_>, log: &DatabaseLog, start: &HistoryStart, mut at: Lsn, through: Lsn, max: usize,
    ) -> Result<Vec<SealedFrames>, HistoryError> {
        if !page_step::anchor(at.0, through.0) { return Err(HistoryError::Discontinuous); }
        let mut prior = match start {
            HistoryStart::After(after) => {
                Self::check_anchor(archive, log, after).await?;
                PageAnchor::After(after.clone())
            }
            HistoryStart::Genesis { segment, chain, position } => {
                PageAnchor::Genesis(Self::check_genesis(archive, log, *segment, *chain, *position).await?)
            }
        };
        let mut result = Vec::new();
        while let Some(count) = page_step::remaining(at.0, through.0, result.len(), max) {
            let next = Self::page_seals(archive, log, at, through, count).await?;
            for seal in next {
                let signed = batch(seal.witness())?;
                let linked = links(log, &prior, &seal.witness().genesis, signed)?;
                let (end, complete) = advance(at.0, through.0, linked, signed.previous_last.0, signed.last.0)
                    .ok_or(HistoryError::Discontinuous)?;
                at = Lsn(end);
                prior = PageAnchor::After(seal.witness().clone());
                result.push(seal);
                if complete { return Ok(result); }
            }
        }
        Ok(result)
    }

    async fn page_seals(
        archive: &Archive<'_>, log: &DatabaseLog, at: Lsn, through: Lsn, count: usize,
    ) -> Result<Vec<SealedFrames>, HistoryError> {
        let mut source = Source::Archive;
        loop {
            let seals = match source {
                Source::Archive | Source::Recheck => archive.seals_after(at, through, count).await?,
                Source::Live => Self::live_seals(log, at, count).await?,
            };
            match probe_page(source, seals) {
                Probe::Found(page) => return Ok(page),
                Probe::Read(next) => source = next,
                Probe::Missing => return Err(HistoryError::Unsealable),
            }
        }
    }

    async fn check_genesis(
        archive: &Archive<'_>, log: &DatabaseLog, segment: SegmentId, chain: Digest32, position: Lsn,
    ) -> Result<SegmentGenesis, HistoryError> {
        let (first, limit) = page_step::genesis_limit(position.0).ok_or(HistoryError::Discontinuous)?;
        let first = Lsn(first);
        let mut source = Source::Archive;
        loop {
            let held = match source {
                Source::Archive | Source::Recheck => archive.seals_after(position, first, limit).await?
                    .pop().map(|entry| entry.into_parts().0.genesis),
                Source::Live => log.segment_holding(first).await.map_err(log_error)?.into_segment_or_loss()?
                    .map(|(live, _)| live.genesis),
            };
            let checked = held.map(|genesis| {
                let usable = page_step::usable_genesis(names(&genesis.log_ref, &log.db), genesis.well_formed());
                let opens = usable && page_step::opens_at(genesis.base.0, first.0, genesis.id() == segment, chain_base(segment) == chain);
                (genesis, opens)
            });
            match probe_genesis(source, checked) {
                Probe::Found(genesis) => return Ok(genesis),
                Probe::Read(next) => source = next,
                Probe::Missing => return Err(HistoryError::Discontinuous),
            }
        }
    }

    async fn check_anchor(archive: &Archive<'_>, log: &DatabaseLog, after: &WriterSeal) -> Result<(), HistoryError> {
        let signed = batch(after)?;
        let at = signed.last;
        if !page_step::usable_genesis(names(&after.genesis.log_ref, &log.db), after.genesis.well_formed()) {
            return Err(HistoryError::Discontinuous);
        }
        let mut source = Source::Archive;
        let held = loop {
            let witness = match source {
                Source::Archive | Source::Recheck => archive.cut(at).await?.map(|cut| cut.witness),
                Source::Live => log.seal_holding(at).await.map_err(log_error)?.into_option_or_loss()?
                    .map(|(genesis, seal)| WriterSeal { genesis, seal: Some(seal) }),
            };
            match probe(source, witness) {
                Probe::Found(held) => break held,
                Probe::Read(next) => source = next,
                Probe::Missing => return Err(HistoryError::Unsealable),
            }
        };
        if !page_step::held_anchor(held.genesis == after.genesis, signed.reseals(batch(&held)?)) {
            return Err(HistoryError::Discontinuous);
        }
        Ok(())
    }

    async fn live_seals(log: &DatabaseLog, after: Lsn, max: usize) -> Result<Vec<SealedFrames>, HistoryError> {
        let next = Lsn(page_step::next_position(after.0).ok_or(HistoryError::Unsealable)?);
        let Some((segment, segment_end)) = log.segment_holding(next).await.map_err(log_error)?.into_segment_or_loss()? else {
            return Ok(Vec::new());
        };
        let seals = match log.segments().seals_after(&segment, after, segment.genesis.last_allowed, max).await {
            Ok(seals) => seals,
            Err(refusal) => match log.classify_segment_read_refusal::<Vec<BatchSeal>>(&segment, next, segment_end, refusal)
                .await
                .map_err(log_error)?
                .into_option_or_loss()?
            {
                Some(seals) => seals,
                None => return Ok(Vec::new()),
            },
        };
        let mut result = Vec::with_capacity(seals.len());
        for seal in seals {
            let at = Lsn(page_step::next_position(seal.previous_last.0).ok_or(HistoryError::Discontinuous)?);
            let retained = log.retained_frame_batch(&segment, at, segment_end).await?.into_option_or_loss()?;
            match retained_batch(retained.map(|frames| {
                let witness = frames.witness().seal.map(|held| held.reseals(&seal));
                (frames, witness)
            })) {
                LiveBatch::Take(frames) => result.push(frames),
                LiveBatch::Stop => break,
                LiveBatch::Broken => return Err(HistoryError::Discontinuous),
            }
        }
        Ok(result)
    }

    async fn check_head(&self, log: &DatabaseLog, start: &HistoryStart, at: Lsn, through: Lsn) -> Result<(), HistoryError> {
        let observed = log.observe_head().await.map_err(log_error)?;
        let floor = rtdb_log::restorable_floor::RestorableFloor::from_head(&observed.head).map_err(log_error)?;
        if let Some(version) = page_step::floor_version(floor.position) {
            let boundary = crate::floor_evidence::exact_floor_frame(
                &rtdb_writer::runtime::VerifiedFloorFrames, log, &observed, Some(self), Version(version),
            ).await?;
            if let Some(end) = page_step::retired_at(at.0, boundary.position().0) {
                return Err(HistoryError::Retired(end));
            }
        }
        if observed.last_restore(&log.db)?.is_none() {
            return Ok(());
        }
        let genesis = match *start {
            HistoryStart::Genesis { segment, chain, .. } => Some((segment, chain)),
            HistoryStart::After(_) => None,
        };
        self.check_restore_boundaries(log, &observed, genesis, at, through).await
    }

    async fn check_restore_boundaries(
        &self, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation,
        genesis: Option<(SegmentId, Digest32)>, at: Lsn, through: Lsn,
    ) -> Result<(), HistoryError> {
        let asked = ends(genesis.is_some(), at.0, through.0);
        for boundary in asked.first.into_iter().chain(asked.last).map(Lsn) {
            let frame = self.read_boundary(log, observed, boundary).await?;
            if !page_step::archived_frame(frame.position()?.0, boundary.0, names(&frame.witness.genesis.log_ref, &log.db)) {
                return Err(HistoryError::Discontinuous);
            }
            if let Some((segment, chain)) = page_step::opening_at(asked.first, boundary.0, genesis) {
                let opened = &frame.witness.genesis;
                if !page_step::opens_at(opened.base.0, boundary.0, opened.id() == segment, chain_base(segment) == chain) {
                    return Err(HistoryError::Discontinuous);
                }
            }
            let version = frame.checked_home_version(log.database().into(), boundary, log.facts())?;
            if let Some(mark) = observed.undone_restore(&log.db, version)? {
                return Err(HistoryError::Undone(mark));
            }
        }
        Ok(())
    }

    async fn read_boundary(
        &self, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, boundary: Lsn,
    ) -> Result<SealedFrame, HistoryError> {
        match live_frame(log, observed, boundary).await? {
            Some(frame) => Ok(frame),
            None => self.kept_frame(log, boundary).await?.ok_or(HistoryError::Unsealable),
        }
    }
}

fn batch(witness: &WriterSeal) -> Result<&BatchSeal, HistoryError> {
    let held = witness.seal.as_ref().map(|seal| (seal, seal.previous_last.0, seal.last.0));
    let seal = page_step::batch_candidate(held).ok_or(HistoryError::Discontinuous)?;
    VerifiedSeal::verify(&witness.genesis, seal).map_err(|_| HistoryError::Discontinuous)?;
    Ok(seal)
}

fn links(log: &DatabaseLog, prior: &PageAnchor, genesis: &SegmentGenesis, seal: &BatchSeal) -> Result<bool, HistoryError> {
    let prior = match prior {
        PageAnchor::After(prior) => prior,
        PageAnchor::Genesis(opened) => return Ok(page_step::opens(
            opened == genesis, seal.previous == chain_base(genesis.id()),
        )),
    };
    if !page_step::same_history(
        names(&genesis.log_ref, &log.db), genesis.well_formed(), prior.genesis.feed_key == genesis.feed_key,
    ) {
        return Ok(false);
    }
    let before = batch(prior)?;
    if genesis == &prior.genesis { return Ok(seal.links_onto(before)); }
    if !page_step::starts_at(before.last.0, genesis.predecessor_end().0, seal.previous_last.0, seal.previous == chain_base(genesis.id())) {
        return Ok(false);
    }
    Ok(genesis.continuation_of(&prior.genesis, Some(before), Some(log.verifier.as_ref())).is_ok())
}
