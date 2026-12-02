use std::sync::Arc;

use rtdb_crypt::Generation;
use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
use rtdb_stream_journal::{Journal as _, Lsn};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{MultiDatabase, Record, next, no_writer};
use crate::{journal::journal_error, replay::{Committed, ReplayError}};

mod decision;

/// The exact terminal in the deployment journal, before catalog and KMS settlement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeploymentRetirement {
    pub incarnation: Uuid,
    pub terminal: Lsn,
    pub generation: u64,
    pub lease_until: i64,
}

/// The committed application cut and generation that passed journal-side disposal checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetirementReadback {
    cut: SignedApplicationCut,
    generation: Generation,
}

impl RetirementReadback {
    pub fn cut(self) -> SignedApplicationCut { self.cut }
    pub fn generation(self) -> Generation { self.generation }
}

impl MultiDatabase {
    /// Checks the journal-side prerequisites for a cut sealed by activation.
    /// Every replayed ciphertext must be part of that cut.
    pub async fn inspect_retirement_cut(&self, cut: SignedApplicationCut) -> Result<RetirementReadback> {
        let journal = self.stream.history.as_ref().ok_or_else(retirement_cut_conflict)?;
        let stream = self.stream.id;
        if self.stream.activation_scope.is_none() || !cut.valid()
            || cut.journal != journal.anchor().journal().0 || cut.stream != stream
        {
            return Err(retirement_cut_conflict());
        }
        if journal.head(stream).await.map_err(journal_error)? != cut.through {
            return Err(retirement_cut_conflict());
        }
        let archive = journal.archive(stream, cut.through).await.map_err(journal_error)?;
        let application = ApplicationStream { stream, anchor: journal.anchor() };
        if SignedApplicationCut::verify(&archive.cut(), application)? != cut {
            return Err(retirement_cut_conflict());
        }

        let mut replay = self.stream.clone();
        replay.verified_archive = Some(Arc::new(archive));
        let state = if journal.verified_writer_grant(stream).await.map_err(journal_error)?.is_some() {
            let historical = journal.historical_published_cut(stream).await.map_err(journal_error)?;
            if SignedApplicationCut::verify(&historical.proof, application)? != cut {
                return Err(retirement_cut_conflict());
            }
            Committed::read_historical(&replay, self.store.as_ref(), &historical, None).await
        } else {
            Committed::read_through(&replay, self.store.as_ref(), cut.through, None).await
        }.map_err(|error| match error {
            ReplayError::Regressed(error) | ReplayError::Failed { error, .. } => error,
        })?;
        let lower = self.lower();
        if state.lease.is_some_and(|(epoch, until)| state.released != Some(epoch) && lower <= until) {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/deployment-lease",
                "The last application writer lease has not drained"));
        }
        if state.transactions.recover_pending().is_some() || state.transactions.pending_erasure().is_some() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/deployment-pending-writes",
                "The sealed cut has an unsettled transaction or erasure"));
        }
        if let Some(rotation) = state.rotation {
            let number = rotation.generation.checked_sub(1).filter(|number| *number != 0)
                .ok_or_else(retirement_cut_conflict)?;
            let previous = Generation { database: self.options.database, number };
            if !rotation.retirement_armed || !replay.kms.generation_destroyed(previous).await? {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/key-rotation-pending",
                    "The sealed cut has an unsettled retiring generation"));
            }
        }
        if state.transactions.index().has_custody_groups() {
            return Err(independent_custody_required());
        }
        if !decision::reader_holds_clear(state.holds.blocks(cut.through.0, lower), state.store_holds.has_live_readers(lower)) {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/deployment-held",
                "A journal or Store reader hold retains this application cut"));
        }
        let reachability = state.closure_inputs().resolve(&replay, self.store.as_ref(), state.epoch).await?;
        if reachability.pins().next().is_some() || reachability.contains_pinned_files() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/deployment-pins",
                "Release dependent checkpoint pins before retiring the deployment"));
        }
        let terminal = replay.read(cut.through).await.map_err(journal_error)?;
        if terminal.floor != state.floor
            || !matches!(terminal.records.as_slice(), [(at, _)] if *at == cut.through)
            || journal.head(stream).await.map_err(journal_error)? != cut.through
        {
            return Err(retirement_cut_conflict());
        }
        Ok(RetirementReadback {
            cut,
            generation: Generation { database: self.options.database, number: state.generation },
        })
    }

    pub async fn deployment_retirement(&mut self) -> Result<Option<DeploymentRetirement>> {
        self.refresh().await?;
        Ok(self
            .state()
            .retired
            .map(|(terminal, lease_until)| self.retirement(terminal, lease_until)))
    }

    pub async fn retire_deployment(&mut self) -> Result<DeploymentRetirement> {
        if let Some(retirement) = self.deployment_retirement().await? {
            return Ok(retirement);
        }
        let lease = self.authority()?;
        self.require_destroyed_generation()?;
        if self.durable_transactions().index().has_custody_groups() {
            return Err(independent_custody_required());
        }
        if self.reachability(lease).await?.pins().next().is_some() {
            return Err(Anomaly::new(
                AnomalyCategory::Busy,
                "rtdb/deployment-pins",
                "Release dependent checkpoint pins before retiring the deployment",
            ));
        }
        let head = self.state().head;
        let writer = self.writer.as_ref().ok_or_else(no_writer)?;
        if writer.pipeline.next_position() != self.state().coordinates.position(next(head)?)?
            || self.state().transactions.recover_pending().is_some()
        {
            return Err(Anomaly::new(
                AnomalyCategory::Busy,
                "rtdb/deployment-pending-writes",
                "The deployment writer is settling an admitted transaction",
            ));
        }
        let terminal = next(head)?;
        self.append_control(
            lease,
            Record::DeploymentRetirement {
                lease_until: lease.until,
            },
        )
        .await?;
        self.withdraw_writer();
        Ok(self.retirement(terminal, lease.until))
    }

    fn retirement(&self, terminal: Lsn, lease_until: i64) -> DeploymentRetirement {
        DeploymentRetirement {
            incarnation: self.options.database,
            terminal,
            generation: self.state().generation,
            lease_until,
        }
    }
}

fn retirement_cut_conflict() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/deployment-retirement-cut",
        "The retirement cut is not the exact head of the commissioned application")
}

fn independent_custody_required() -> Anomaly {
    Anomaly::unsupported("rtdb/deployment-custody",
        "Deployment retirement requires a complete independent custody key closure")
}
