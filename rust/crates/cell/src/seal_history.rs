use std::sync::Arc;

use logkeeper_contract::{BatchSeal, Digest32, Lsn, Predecessor, Refusal, SegmentGenesis, SegmentId, chain_base};
use rtdb_keys::storage::{ObjectStore, seal_archive::Archive};
use rtdb_log::{DatabaseLog, log_error};
use rtdb_types::{Anomaly, sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};

pub struct SealHistory {
    store: Arc<dyn ObjectStore>,
    domain: String,
}

pub enum HistoryStart {
    After(WriterSeal),
    Genesis { segment: SegmentId, chain: Digest32, position: Lsn },
}

#[derive(Debug)]
pub enum HistoryError {
    Retired(u64),
    Unsealable,
    Discontinuous,
    Read(Anomaly),
}

impl From<Anomaly> for HistoryError {
    fn from(error: Anomaly) -> Self { Self::Read(error) }
}

impl SealHistory {
    pub fn new(store: Arc<dyn ObjectStore>, domain: String) -> Self {
        Self { store, domain }
    }

    pub(crate) async fn kept_cut(&self, log: &DatabaseLog, position: u64) -> rtdb_types::Result<Option<WriterSeal>> {
        let archive = Archive::new(self.store.as_ref(), &self.domain, log.database());
        Ok(archive.cut(position).await?.map(|(_, witness)| witness).filter(|witness| witness.genesis.db.same_database(&log.db)))
    }

    pub(crate) async fn kept_birth(&self, log: &DatabaseLog) -> rtdb_types::Result<Option<SealedBirth>> {
        let archive = Archive::new(self.store.as_ref(), &self.domain, log.database());
        archive.birth().await?.filter(|(_, witness)| witness.genesis.db == log.db).map(|(frame, witness)| {
            let birth = SealedBirth { witness, frame };
            birth.verify()?;
            Ok(birth)
        }).transpose()
    }

    pub async fn page(
        &self, log: &DatabaseLog, start: HistoryStart, through: Lsn, max: usize,
    ) -> Result<Vec<SealedFrames>, HistoryError> {
        let database = rtdb_types::log_address::database(&log.db);
        let archive = Archive::new(self.store.as_ref(), &self.domain, database);
        let at = match &start {
            HistoryStart::After(after) => batch(after)?.last,
            HistoryStart::Genesis { position, .. } => *position,
        };
        check_floor(log, at).await?;
        let page = Self::read_page(&archive, log, start, at, through, max).await;
        check_floor(log, at).await?;
        page
    }

    async fn read_page(
        archive: &Archive<'_>, log: &DatabaseLog, start: HistoryStart, mut at: Lsn, through: Lsn, max: usize,
    ) -> Result<Vec<SealedFrames>, HistoryError> {
        if at > through { return Err(HistoryError::Discontinuous); }
        let (mut after, genesis) = match start {
            HistoryStart::After(after) => {
                Self::check_anchor(archive, log, &after).await?;
                (Some(after), None)
            }
            HistoryStart::Genesis { segment, chain, position } => {
                (None, Some(Self::check_genesis(archive, log, segment, chain, position).await?))
            }
        };
        let mut result = Vec::new();
        while at < through && result.len() < max {
            let count = max - result.len();
            let kept = archive.seals_after(at.0, through.0, count).await?;
            let next = if kept.is_empty() {
                let read = Self::live_seals(log, at, count).await?;
                if read.is_empty() {
                    // A roll can publish the pack and remove its key during the keeper read.
                    archive.seals_after(at.0, through.0, count).await?
                } else {
                    read
                }
            } else {
                kept
            };
            if next.is_empty() { return Err(HistoryError::Unsealable); }
            for seal in next {
                let signed = batch(&seal.witness)?;
                let linked = match &after {
                    Some(after) => links(log, after, &seal.witness)?,
                    None => genesis.as_ref() == Some(&seal.witness.genesis)
                        && signed.previous_last == at && signed.previous == chain_base(seal.witness.genesis.id()),
                };
                if !linked { return Err(HistoryError::Discontinuous); }
                at = signed.last;
                after = Some(seal.witness.clone());
                result.push(seal);
                if at >= through { return Ok(result); }
            }
        }
        Ok(result)
    }

    async fn check_genesis(
        archive: &Archive<'_>, log: &DatabaseLog, segment: SegmentId, chain: Digest32, position: Lsn,
    ) -> Result<SegmentGenesis, HistoryError> {
        let first = Lsn(position.0.checked_add(1).ok_or(HistoryError::Discontinuous)?);
        let matches = |genesis: &SegmentGenesis| genesis.db == log.db && genesis.well_formed()
            && genesis.base == first && genesis.id() == segment && chain_base(genesis.id()) == chain;
        let archived = || async {
            Ok::<_, Anomaly>(archive.seals_after(position.0, first.0, 1).await?.pop().map(|entry| entry.witness.genesis))
        };
        if let Some(genesis) = archived().await? {
            return matches(&genesis).then_some(genesis).ok_or(HistoryError::Discontinuous);
        }
        if let Some(live) = log.segment_holding(first).await.map_err(log_error)?
            && matches(&live.genesis)
        {
            return Ok(live.genesis);
        }
        archived().await?.filter(matches).ok_or(HistoryError::Discontinuous)
    }

    async fn check_anchor(archive: &Archive<'_>, log: &DatabaseLog, after: &WriterSeal) -> Result<(), HistoryError> {
        let at = batch(after)?.last;
        if after.genesis.db != log.db || !after.genesis.well_formed() {
            return Err(HistoryError::Discontinuous);
        }
        let held = match archive.cut(at.0).await? {
            Some((_, held)) => Some(held),
            None => match log.seal_holding(at).await {
                Ok(Some((genesis, seal))) => Some(WriterSeal { genesis, seal: Some(seal) }),
                Ok(None) | Err(Refusal::NotFound) => archive.cut(at.0).await?.map(|(_, held)| held),
                Err(error) => return Err(log_error(error).into()),
            },
        };
        let held = held.ok_or(HistoryError::Unsealable)?;
        if held.genesis != after.genesis || !batch(after)?.reseals(batch(&held)?) {
            return Err(HistoryError::Discontinuous);
        }
        Ok(())
    }

    async fn live_seals(log: &DatabaseLog, after: Lsn, max: usize) -> Result<Vec<SealedFrames>, HistoryError> {
        let next = Lsn(after.0.checked_add(1).ok_or(HistoryError::Unsealable)?);
        let Some(segment) = log.segment_holding(next).await.map_err(log_error)? else { return Ok(Vec::new()); };
        let seals = match log.reads.seals_after(&segment, after, max).await {
            Ok(seals) => seals,
            Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => return Ok(Vec::new()),
            Err(error) => return Err(log_error(error).into()),
        };
        let mut result = Vec::with_capacity(seals.len());
        for seal in seals {
            let at = Lsn(seal.previous_last.0.checked_add(1).ok_or(HistoryError::Discontinuous)?);
            let frames = match log.frame_batch(&segment, at).await {
                Ok(frames) => frames,
                Err(error) if error.category == rtdb_types::AnomalyCategory::NotFound => break,
                Err(error) => return Err(error.into()),
            };
            if !frames.witness.seal.is_some_and(|held| held.reseals(&seal)) { return Err(HistoryError::Discontinuous); }
            result.push(frames);
        }
        Ok(result)
    }
}

async fn check_floor(log: &DatabaseLog, at: Lsn) -> Result<(), HistoryError> {
    let head = log.head().await.map_err(log_error)?;
    let floor = rtdb_log::restorable_floor::RestorableFloor::from_head(&head).map_err(log_error)?.position;
    if at.0 < floor { return Err(HistoryError::Retired(floor)); }
    Ok(())
}

fn batch(witness: &WriterSeal) -> Result<&BatchSeal, HistoryError> {
    witness.seal.as_ref().filter(|seal| seal.last > seal.previous_last
        && seal.span_valid(witness.genesis.base) && seal.verifies_batch(&witness.genesis.header()))
        .ok_or(HistoryError::Discontinuous)
}

fn links(log: &DatabaseLog, prior: &WriterSeal, next: &WriterSeal) -> Result<bool, HistoryError> {
    if next.genesis.db != log.db || !next.genesis.well_formed() || prior.genesis.feed_key != next.genesis.feed_key {
        return Ok(false);
    }
    let before = batch(prior)?;
    let seal = batch(next)?;
    if next.genesis == prior.genesis { return Ok(seal.links_onto(before)); }
    let genesis = &next.genesis;
    if genesis.predecessor_end() != before.last || seal.previous_last != before.last || seal.previous != chain_base(genesis.id()) {
        return Ok(false);
    }
    Ok(continues(log, &prior.genesis, before, genesis))
}

fn continues(log: &DatabaseLog, prior: &SegmentGenesis, before: &BatchSeal, next: &SegmentGenesis) -> bool {
    match &next.predecessor {
        Predecessor::Segment { id, base, end, members, chain, seal, fence, .. } => {
            *id == prior.id() && *base == prior.base && members == &prior.members
                && *end == before.last && *chain == before.chain
                && seal.as_ref().is_none_or(|seal| seal.reseals(before) && seal.verifies_batch(&prior.header()))
                && fence.check_for(*id, prior.predecessor_end(), members, log.verifier.as_ref()).ok() == Some((*end, *chain, true))
        }
        Predecessor::Checkpoint(checkpoint) => {
            checkpoint.genesis() == &prior.header() && checkpoint.db == prior.db
                && checkpoint.through == before.last && checkpoint.chain == before.chain
                && checkpoint.verify_evidence(log.verifier.as_ref()).is_ok()
        }
        Predecessor::Root { .. } | Predecessor::Empty => false,
    }
}
