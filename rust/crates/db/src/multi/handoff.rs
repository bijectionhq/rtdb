//! The original writer release and its retained signed application prefix.

use rtdb_format::journal::Record;
use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
use rtdb_stream_journal::{Epoch, Lsn};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{Lease, MultiDatabase, journal_error};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleasedHolding {
    pub hold: [u8; 16],
    pub writer_epoch: Epoch,
    pub cut: SignedApplicationCut,
}

impl MultiDatabase {
    pub(super) async fn append_holding_release(&mut self, lease: Lease, hold: [u8; 16]) -> Result<ReleasedHolding> {
        if hold == [0; 16] || self.stream.activation_scope.is_none() || self.stream.history.is_none() {
            return Err(invalid());
        }
        let release = self.reserve_control(lease, self.state().generation, Record::HoldingRelease { hold, lease_until: lease.until })?;
        let through = release.at;
        let observed = match self.commit_one(lease, release).await {
            Ok(_) => self.read_released_holding(hold).await?,
            Err(append) => {
                if self.refresh().await.is_err() { return Err(append); }
                self.read_released_holding(hold).await.map_err(|_| append)?
            }
        };
        let observed = exact_release(observed, lease.epoch, through)?;
        self.release_finished_proposer(lease.epoch, through).await;
        Ok(observed)
    }

    /// Reads the certified release previously committed for the same holding operation.
    pub async fn previous_holding_release(&mut self, hold: [u8; 16]) -> Result<Option<ReleasedHolding>> {
        if self.confirm_cold_sql().await?.is_some() {
            let cold = self.cold_sql.as_ref().expect("confirmed cold writer");
            return match cold.hold(hold) {
                Some(active) if active.until.is_none() => self.read_released_holding_at(hold, Lsn(active.from)).await.map(Some),
                Some(_) => Err(invalid()),
                None => Ok(None),
            };
        }
        self.refresh().await?;
        if !self.state().holds.contains(hold) { return Ok(None); }
        self.read_released_holding(hold).await.map(Some)
    }

    pub(super) async fn read_released_holding(&self, id: [u8; 16]) -> Result<ReleasedHolding> {
        let hold = self
            .state()
            .holds
            .get(id)
            .filter(|hold| hold.until.is_none())
            .ok_or_else(invalid)?;
        let through = Lsn(hold.from);
        if self.state().head < through {
            return Err(invalid());
        }
        self.read_released_holding_at(id, through).await
    }

    pub(super) async fn read_released_holding_at(&self, id: [u8; 16], through: Lsn) -> Result<ReleasedHolding> {
        let journal = self
            .stream
            .history
            .as_ref()
            .filter(|_| self.stream.activation_scope.is_some())
            .ok_or_else(invalid)?;
        let stream = self.journal_stream();
        let page = self.stream.read(through).await.map_err(journal_error)?;
        let (_, payload) = page.records.first().filter(|(at, _)| *at == through).ok_or_else(invalid)?;
        let proof = journal.inclusion(stream, through, through).await.map_err(journal_error)?;
        let leaf = proof.verify(journal.anchor()).map_err(|_| invalid())?;
        let cut = SignedApplicationCut::verify(&proof.cut(), ApplicationStream { stream, anchor: journal.anchor() })?;
        let payload_sha256: [u8; 32] = Sha256::digest(payload).into();
        if leaf.at != through || leaf.stream != stream || cut.through != through || leaf.payload_sha256 != payload_sha256 {
            return Err(invalid());
        }
        let entry = self.stream.decode_unproven(through, payload).await?;
        if entry.epoch != leaf.writer_epoch || !matches!(entry.record, Record::HoldingRelease { hold, .. } if hold == id)
        {
            return Err(invalid());
        }
        Ok(ReleasedHolding {
            hold: id,
            writer_epoch: leaf.writer_epoch,
            cut,
        })
    }

    /// The new live writer has recovered the exact retained source release.
    pub async fn confirm_released_holding(&mut self, hold: [u8; 16]) -> Result<ReleasedHolding> {
        self.confirm_linearizable().await?;
        let lease = self.authority()?;
        let release = self.read_released_holding(hold).await?;
        if release.writer_epoch >= lease.epoch {
            return Err(invalid());
        }
        self.require_authority(lease)?;
        Ok(release)
    }

    /// Drops the retained source cut only after the installed authority has
    /// verified the matching completed retirement.
    pub(crate) async fn settle_released_holding(&mut self, release: ReleasedHolding) -> Result<()> {
        self.confirm_linearizable().await?;
        let history = self.stream.history.as_ref().ok_or_else(invalid)?;
        if !release.cut.valid()
            || self.stream.id != release.cut.stream
            || history.anchor().journal().0 != release.cut.journal
        {
            return Err(invalid());
        }
        if self.state().holds.get(release.hold).is_none() {
            return Ok(());
        }
        if self.read_released_holding(release.hold).await? != release {
            return Err(invalid());
        }
        self.unhold_journal(release.hold).await
    }
}

pub(super) fn exact_release(release: ReleasedHolding, epoch: Epoch, through: Lsn) -> Result<ReleasedHolding> {
    if release.writer_epoch != epoch || release.cut.through != through { return Err(invalid()); }
    Ok(release)
}

pub(super) fn invalid() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/writer-handoff-cut",
        "The application writer release is not an exact retained signed handoff",
    )
}
