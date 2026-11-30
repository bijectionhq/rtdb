//! The original writer release and its retained signed application prefix.

use rtdb_format::journal::Record;
use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
use rtdb_stream_journal::{Epoch, Lsn};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{MultiDatabase, journal_error, next};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleasedHolding {
    pub hold: [u8; 16],
    pub writer_epoch: Epoch,
    pub cut: SignedApplicationCut,
}

impl MultiDatabase {
    pub(super) async fn hold_writer_release(&mut self, hold: [u8; 16]) -> Result<Lsn> {
        if self.stream.activation_scope.is_none() || self.stream.history.is_none() {
            return Err(invalid());
        }
        let at = next(self.state().head)?;
        self.hold_journal(hold, at, None).await?;
        if self.state().head != at {
            return Err(invalid());
        }
        next(at)
    }

    pub(super) async fn read_released_holding(&self, id: [u8; 16]) -> Result<ReleasedHolding> {
        let journal = self
            .stream
            .history
            .as_ref()
            .filter(|_| self.stream.activation_scope.is_some())
            .ok_or_else(invalid)?;
        let hold = self
            .state()
            .holds
            .get(id)
            .filter(|hold| hold.until.is_none())
            .ok_or_else(invalid)?;
        let from = Lsn(hold.from);
        let through = next(from)?;
        if self.state().head < through {
            return Err(invalid());
        }
        let stream = self.journal_stream();
        let page = self.stream.read(from).await.map_err(journal_error)?;
        let mut records = page.records.iter();
        let (Some((first_at, first)), Some((last_at, last))) = (records.next(), records.next())
        else {
            return Err(invalid());
        };
        if *first_at != from || *last_at != through {
            return Err(invalid());
        }
        let read = |at, hash: [u8; 32]| async move {
            let proof = journal
                .inclusion(stream, at, through)
                .await
                .map_err(journal_error)?;
            let leaf = proof.verify(journal.anchor()).map_err(|_| invalid())?;
            let cut = SignedApplicationCut::verify(
                &proof.cut(),
                ApplicationStream {
                    stream,
                    anchor: journal.anchor(),
                },
            )?;
            if leaf.at != at
                || leaf.stream != stream
                || leaf.payload_sha256 != hash
                || cut.through != through
            {
                return Err(invalid());
            }
            Ok((cut, leaf.writer_epoch))
        };
        let ((first_cut, first_epoch), (cut, writer_epoch)) = tokio::try_join!(
            read(from, Sha256::digest(first).into()),
            read(through, Sha256::digest(last).into()),
        )?;
        if first_cut != cut || first_epoch != writer_epoch {
            return Err(invalid());
        }
        let first = self.stream.decode_unproven(from, first).await?;
        let last = self.stream.decode_unproven(through, last).await?;
        if first.epoch != writer_epoch
            || last.epoch != writer_epoch
            || first.generation != last.generation
            || !matches!(first.record, Record::Hold(held) if held == hold)
            || !matches!(last.record, Record::WriterRelease { .. })
        {
            return Err(invalid());
        }
        Ok(ReleasedHolding {
            hold: id,
            writer_epoch,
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
}

pub(super) fn invalid() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/writer-handoff-cut",
        "The application writer release is not an exact retained signed handoff",
    )
}
