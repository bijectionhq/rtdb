//! The read fence (F8): what a linearizable read needs from the journal.

use rtdb_index::head::HeadState;
use rtdb_maintenance::jobs::JobRoot;
use rtdb_stream_journal::{Genesis, JournalError, Lsn, StreamId};
use rtdb_types::{
    Anomaly, AnomalyCategory, AnomalyKind, Result,
    kernel::{Epoch as AdapterEpoch, Incarnation},
    rtdb_v1::Basis,
};
use sha2::{Digest, Sha256};

use super::{MultiDatabase, Role, journal_error, no_writer};

/// A keeper-confirmed holder head and the virtual position selected from it.
/// The caller leases `root` before projection and checks inclusion at `at` on `stream`.
pub struct AdapterReadView {
    pub head: HeadState,
    pub generation: u64,
    pub root: Option<JobRoot>,
    pub stream: StreamId,
    pub incarnation: Incarnation,
    pub confirmed: Lsn,
    pub at: Lsn,
    /// Bounds the row projection. `at` remains the exact position for the proof, even when it is a control record.
    /// `None` is a prefix before the first batch or inherited fork cut.
    pub basis: Option<Basis>,
}

impl MultiDatabase {
    pub(super) async fn capture_adapter_writer(
        &mut self,
        root_genesis: &Genesis,
    ) -> Result<(Incarnation, AdapterEpoch)> {
        let Role::Writer(epoch) = self.role() else {
            return Err(no_writer());
        };
        let incarnation = self.adapter_incarnation(root_genesis)?;
        self.confirm_linearizable().await?;
        Ok((incarnation, AdapterEpoch(epoch.0)))
    }

    pub(super) async fn capture_adapter_read(
        &mut self,
        root_genesis: &Genesis,
        at: Option<Lsn>,
    ) -> Result<AdapterReadView> {
        let Role::Writer(_) = self.role() else {
            return Err(no_writer());
        };
        let incarnation = self.adapter_incarnation(root_genesis)?;
        let confirmed = self.confirm_linearizable().await?;
        let at = at.unwrap_or(confirmed);
        if at > confirmed {
            return Err(Anomaly::new(
                AnomalyCategory::Busy,
                "rtdb/basis-ahead",
                "The read position exceeds the confirmed journal head",
            )
            .with_kind(AnomalyKind::BasisAhead));
        }
        let state = self.state();
        let head = self.head();
        let current = head.cut().basis;
        let basis = if at == Lsn(0) || current.position() == 0 {
            None
        } else {
            let position = if let (Lsn(1), Some(lineage)) = (at, head.meta.lineage()) {
                lineage.predecessor.through.0
            } else {
                state.coordinates.position(at)?.min(current.position())
            };
            Some(Basis::new(current.incarnation(), position))
        };
        Ok(AdapterReadView {
            head,
            generation: state.generation,
            root: self.job_root(),
            stream: self.stream.id,
            incarnation,
            confirmed,
            at,
            basis,
        })
    }

    fn adapter_incarnation(&self, root_genesis: &Genesis) -> Result<Incarnation> {
        if root_genesis.stream_id() != self.stream.id {
            return Err(journal_error(JournalError::Corrupted));
        }
        Ok(Incarnation(Sha256::digest(root_genesis.bytes()).into()))
    }

    /// Makes this residence's state cover every commit up to now, or refuses.
    ///
    /// - **On the writer**, `head_lin` must show this session still holding its
    ///   tenure, at a head equal to the writer's own last committed LSN.
    /// - **Elsewhere**, the residence reads through `head()`, so `applied >= head()`
    ///   when this returns.
    ///
    /// A head that cannot be read refuses too: the fence never guesses.
    /// The write pipeline calls this between its commit groups, so no append of
    /// this writer is in flight and its own head cannot run ahead of its
    /// acknowledged prefix.
    pub(super) async fn confirm_linearizable(&mut self) -> Result<Lsn> {
        if self.writer.is_none() && let Some(probe) = self.fresh.clone() {
            return self.confirm_fresh(&probe).await;
        }
        let head = self.stream.head_lin().await.map_err(journal_error)?;
        if head.ended {
            self.tenure = None;
            self.withdraw_writer();
            return Err(Anomaly::gone("The database journal has ended"));
        }
        if let Some(writer) = self.writer.as_ref().filter(|writer| !writer.recovering) {
            let tenure = writer.tenure;
            let acknowledged = writer.acknowledged;
            // A takeover can replace the holder while leaving the LSN unchanged.
            if head.released || !head.holds(tenure.epoch) {
                self.tenure = None;
                self.withdraw_writer();
                return Err(no_writer());
            }
            let head = head.head;
            if head != acknowledged {
                tracing::debug!(database = %self.options.database, epoch = ?tenure.epoch, ?head, ?acknowledged,
                    "The quorum-confirmed journal head differs from the writer's acknowledged head");
                return Err(no_writer());
            }
            return Ok(head);
        }
        self.catch_up(head.head).await?;
        Ok(head.head)
    }
}
