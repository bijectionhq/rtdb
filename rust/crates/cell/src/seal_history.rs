use std::sync::Arc;

use logkeeper_contract::{BatchSeal, Lsn, Predecessor, Refusal, SegmentGenesis, chain_base};
use rtdb_keys::storage::{ObjectStore, seal_archive::Archive};
use rtdb_log::{DatabaseLog, log_error};
use rtdb_types::{Anomaly, writer_seal::WriterSeal};

pub struct SealHistory {
    store: Arc<dyn ObjectStore>,
    domain: String,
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

    pub async fn page(
        &self, log: &DatabaseLog, after: WriterSeal, through: Lsn, max: usize,
    ) -> Result<Vec<WriterSeal>, HistoryError> {
        let database = rtdb_types::log_address::database(&log.db);
        let archive = Archive::new(self.store.as_ref(), &self.domain, database);
        let end = batch(&after)?.last;
        check_floor(&archive, end).await?;
        let page = Self::read_page(&archive, log, after, through, max).await;
        check_floor(&archive, end).await?;
        page
    }

    async fn read_page(
        archive: &Archive<'_>, log: &DatabaseLog, mut after: WriterSeal, through: Lsn, max: usize,
    ) -> Result<Vec<WriterSeal>, HistoryError> {
        Self::check_anchor(archive, log, &after).await?;
        let mut result = Vec::new();
        let mut at = batch(&after)?.last;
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
                if !links(log, &after, &seal)? { return Err(HistoryError::Discontinuous); }
                at = batch(&seal)?.last;
                after = seal.clone();
                result.push(seal);
                if at >= through { return Ok(result); }
            }
        }
        Ok(result)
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

    async fn live_seals(log: &DatabaseLog, after: Lsn, max: usize) -> Result<Vec<WriterSeal>, HistoryError> {
        let next = Lsn(after.0.checked_add(1).ok_or(HistoryError::Unsealable)?);
        let Some(segment) = log.segment_holding(next).await.map_err(log_error)? else { return Ok(Vec::new()); };
        match log.reads.seals_after(&segment, after, max).await {
            Ok(seals) => Ok(seals.into_iter().map(|seal| WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) }).collect()),
            Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => Ok(Vec::new()),
            Err(error) => Err(log_error(error).into()),
        }
    }
}

async fn check_floor(archive: &Archive<'_>, at: Lsn) -> Result<(), HistoryError> {
    let floor = archive.floor().await?;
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
