use rtdb_crypt::DestructionGrant;
use rtdb_index::fold_meta::{EraseBy, destroy_by};
use rtdb_store::{ErasurePlan, Retirement};
use rtdb_tx::transact::{Erasure, Receipt, ScopedTransact};

use super::{
    Anomaly, AnomalyCategory, Tenure, Lsn, MultiDatabase, Record, Result, Timestamp, erasure_pending,
    flush::Trigger, no_writer,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RotationReceipt {
    pub generation: u64,
    /// The `Announce` the new generation was first written under.
    pub announce: Lsn,
    pub unreadable_by: Timestamp,
}

#[derive(Clone, Copy)]
pub(super) struct ArmedRotation {
    cut: Lsn,
    retirement: Retirement,
    destroyed: bool,
}

impl ArmedRotation {
    pub(super) fn retired_generation(&self) -> rtdb_types::kernel::KeyName {
        self.retirement.generation()
    }

    pub(super) fn pending_destruction_at(&self) -> Option<i64> {
        (!self.destroyed).then(|| self.retirement.unreadable_by())
    }

    pub(super) fn cut(&self) -> Lsn { self.cut }

    /// The same rotation, due no later than the destroy time of the legal deadline `cap`.
    pub(super) fn capped(self, cap: Option<i64>) -> Self {
        match cap {
            Some(cap) => Self { retirement: self.retirement.capped(destroy_by(Timestamp(cap)).0), ..self },
            None => self,
        }
    }
}

impl MultiDatabase {
    /// The δ_e of the erase at `erase`: the earlier of its folded legal deadline and the erasure deadline the first
    /// rotation after it recorded in its retained `KeyRetirement`. An erase whose legal deadline has passed is due now.
    /// Refuses only where the fold holds neither, as for an erase inherited through a fork.
    pub(super) fn erasure_deadline(&self, erase: rtdb_types::kernel::Pos) -> Result<Timestamp> {
        let state = self.state();
        let legal = match state.transactions.head().meta.erase_by(erase.0) {
            EraseBy::Passed => return Ok(Timestamp::MIN),
            EraseBy::Due(deadline) => Some(deadline),
            EraseBy::Unknown => None,
        };
        let grace = i64::try_from(self.options.retired_generation_grace.as_micros()).unwrap_or(i64::MAX);
        let recorded = state.records.iter().filter_map(|record| match record {
            Record::KeyRetirement { rotation_lsn, unreadable_by: Some(deadline), .. } => Some((*rotation_lsn, *deadline)),
            _ => None,
        })
            .filter(|(rotation_lsn, _)| state.coordinates.position(Lsn(*rotation_lsn)).is_ok_and(|position| position > erase.0))
            .min_by_key(|(rotation_lsn, _)| *rotation_lsn)
            .map(|(_, deadline)| Timestamp(deadline.saturating_add(grace)));
        legal.into_iter().chain(recorded).min().ok_or_else(|| Anomaly::fault(
            "rtdb.multi/erasure-deadline-unknown", format!("The erase at {} has neither a legal nor a recorded deadline", erase.0)))
    }

    /// The earliest legal deadline of the erases before the rotation cut at `cut`, which no deadline of that rotation
    /// may pass.
    pub(super) fn legal_cap(&self, cut: Lsn) -> Result<Option<i64>> {
        let position = self.state().coordinates.position(cut)?;
        Ok(self.state().transactions.head().meta.earliest_erase_by(position).map(|deadline| deadline.0))
    }

    pub(super) async fn check_erase_storage(&self, _tenure: Tenure) -> Result<()> {
        self.require_destroyed_generation()
    }

    pub(super) async fn finish_pending_erasure(&mut self) -> Result<()> {
        Box::pin(async move {
        if self.state().rotation.is_none() && self.state().transactions.pending_erasure().is_some() {
            let checked = async {
                self.check_erase_storage(self.authority()?).await?;
                self.ensure_pending_notice().await
            }.await;
            if let Err(error) = checked {
                self.arm_obligations().await;
                return Err(error);
            }
            self.rotate_keys().await?;
        } else if self.state().rotation.is_some() {
            let finished = self.finish_key_rotation().await;
            self.arm_obligations().await;
            finished?;
        }
        Ok(())
        }).await
    }

    pub(super) async fn complete_erase_receipt(&mut self, mut receipt: Receipt, scope: Option<ScopedTransact<'_>>) -> Result<Receipt> {
        if receipt.erasure == Some(Erasure::Pending) {
            self.finish_pending_erasure().await?;
            let stored = self.current_tx_status(&receipt.key, scope).await?;
            if !matches!(stored.erasure, Some(Erasure::Armed { .. })) {
                return Err(erasure_pending());
            }
            receipt.erasure = stored.erasure;
        }
        Ok(receipt)
    }

    /// Moves writes to the next generation: the newest root is re-announced under it, and the journal then trims to
    /// roots under it. The old generation stays readable until `destroy_retired_generation`.
    pub async fn rotate_keys(&mut self) -> Result<RotationReceipt> {
        Box::pin(async move {
            let rotated = async {
                self.refresh().await?;
                let tenure = self.authority()?;
                if self.state().rotation.is_some() {
                    return self.finish_key_rotation().await?.ok_or_else(missing_rotation);
                }
                self.begin_key_rotation(tenure).await?;
                self.finish_key_rotation().await?.ok_or_else(missing_rotation)
            }.await;
            self.arm_obligations().await;
            rotated
        }).await
    }

    /// Re-announces the newest root under the next generation, which folds the rotation it commits.
    pub(super) async fn begin_key_rotation(&mut self, tenure: Tenure) -> Result<()> {
        while self.flush_as(tenure, Trigger::Park).await?.is_some() {}
        // A data root holds the fold metadata at its cut, so the records after it are named by a catalog-only root first.
        self.announce_catalog(tenure).await?;
        let (_, newest) = self.state().announces.clone()
            .ok_or_else(|| rotation_busy("The database has no announced root to rotate under"))?;
        let cut = self.state().head.0.checked_add(1).map(Lsn).ok_or_else(missing_rotation)?;
        let generation = self.rotation_plan(self.state().generation, cut)?.next_generation();
        self.stream.keys.create(generation.generation).await?;
        self.options.units.keys().create(generation).await?;
        self.append_control_in_generation(tenure, generation.generation, Record::Announce(newest.announce)).await
    }

    /// Destroys the generation the last rotation retired, under the reclamation grant that condemns it; repeatable.
    /// Refuses while a retained root or a fork child's pinned root may still name pages or records sealed under it.
    pub async fn destroy_retired_generation(&mut self, grant: &DestructionGrant) -> Result<RotationReceipt> {
        Box::pin(async move {
            self.refresh().await?;
            let receipt = self.finish_key_rotation().await?.ok_or_else(|| Anomaly::incorrect(
                "rtdb/no-retired-generation", "No key rotation has retired a generation"))?;
            let armed = self.writer.as_ref().and_then(|writer| writer.rotation).ok_or_else(no_writer)?;
            if !armed.destroyed {
                self.require_retired_unnamed(armed).await?;
                self.destroy_armed(armed, grant).await?;
            }
            Ok(receipt)
        }).await
    }

    /// Destroys the retired generation at its erasure deadline whatever still names it: erasure wins over the
    /// availability of a root that did not drain it in time.
    pub(super) async fn force_destroy_retired_generation(&mut self, grant: &DestructionGrant) -> Result<()> {
        let armed = self.writer.as_ref().and_then(|writer| writer.rotation).ok_or_else(no_writer)?;
        if !armed.destroyed {
            self.destroy_armed(armed, grant).await?;
        }
        Ok(())
    }

    async fn destroy_armed(&mut self, mut armed: ArmedRotation, grant: &DestructionGrant) -> Result<()> {
        armed.retirement.destroy(&self.stream.keys, grant, (self.clock)().0).await?;
        self.options.units.forget_generation(armed.retired_generation());
        armed.destroyed = true;
        self.writer.as_mut().ok_or_else(no_writer)?.rotation = Some(armed);
        Ok(())
    }

    pub(super) async fn finish_key_rotation(&mut self) -> Result<Option<RotationReceipt>> {
        Box::pin(async move {
        let Some(rotation) = self.state().rotation else {
            return Ok(None);
        };
        let tenure = self.authority()?;
        let plan = self.rotation_plan(
            rotation
                .generation
                .checked_sub(1)
                .ok_or_else(missing_rotation)?,
            rotation.cut,
        )?;
        if !rotation.committed {
            self.append_control(
                tenure,
                Record::KeyRotate {
                    generation: rotation.generation,
                    at: rotation.cut.0,
                },
            )
            .await?;
        }
        let keys = self.stream.keys.clone();
        let armed = match self
            .writer
            .as_ref()
            .and_then(|writer| writer.rotation)
            .filter(|armed| armed.cut == rotation.cut)
        {
            Some(armed) => armed,
            None => {
                let (observed_at, retirement) = match rotation.retirement {
                    Some(observation) => {
                        let retirement = match observation.unreadable_by {
                            Some(deadline) => plan.retirement_by(deadline),
                            None => plan.retirement(observation.observed_at)?,
                        };
                        (observation.observed_at, retirement)
                    }
                    None => {
                        // Sample only after seeing KeyRotate commit, and persist the observation so successors keep
                        // the original deadline.
                        let observed_at = self.upper();
                        // A rotation that commits after the legal deadline's destroy time is due at once: its deadline
                        // cannot precede its own observation.
                        let retirement = match self.legal_cap(rotation.cut)? {
                            Some(cap) => plan.retirement(observed_at)?.capped(destroy_by(Timestamp(cap)).0.max(observed_at)),
                            None => plan.retirement(observed_at)?,
                        };
                        self.append_control(tenure, Record::KeyRetirement {
                            generation: rotation.generation,
                            rotation_lsn: plan.rotation_lsn(),
                            observed_at,
                            unreadable_by: Some(retirement.unreadable_by()),
                            armed: false,
                        }).await?;
                        (observed_at, retirement)
                    }
                };
                self.require_authority(tenure)?;
                self.token_keys.install(&keys, rotation.generation).await?;
                if !rotation.retirement_armed {
                    self.append_control(tenure, Record::KeyRetirement {
                        generation: rotation.generation,
                        rotation_lsn: plan.rotation_lsn(),
                        observed_at,
                        unreadable_by: Some(retirement.unreadable_by()),
                        armed: true,
                    }).await?;
                }
                self.trim_to_recovery_roots(tenure).await?;
                let armed = ArmedRotation {
                    cut: rotation.cut,
                    retirement,
                    destroyed: keys.destroyed(retirement.generation().generation).await?,
                };
                self.writer.as_mut().ok_or_else(no_writer)?.rotation = Some(armed);
                armed
            }
        };
        Ok(Some(RotationReceipt {
            generation: rotation.generation,
            announce: rotation.cut,
            unreadable_by: Timestamp(armed.retirement.unreadable_by()),
        }))
        }).await
    }

    /// Refuses while a retained root or a fork child's pinned root may still name pages or records sealed under the
    /// retired generation.
    pub(super) async fn require_retired_unnamed(&self, armed: ArmedRotation) -> Result<()> {
        let old = armed.retirement.generation();
        let named = self.state().announces.iter()
            .flat_map(|(previous, newest)| previous.iter().chain([newest]))
            .any(|announced| announced.announce.keys.contains(&old));
        if named {
            return Err(rotation_busy("A retained root still names the retired generation; flush first"));
        }
        // A pin's root registers without keys unless it is also retained, so only a retained one says what it names.
        let retained = self.state().announces.iter()
            .flat_map(|(previous, newest)| previous.iter().chain([newest]))
            .map(|announced| ((announced.announce.through.0, announced.announce.root), &announced.announce.keys))
            .collect::<std::collections::BTreeMap<_, _>>();
        if self.state().transactions.head().meta.fork_pins()
            .any(|(_, pin)| retained.get(&(pin.at, pin.root)).is_none_or(|keys| keys.contains(&old)))
        {
            return Err(rotation_busy("A fork child pins a root that may reach files or pages sealed under the retired generation"));
        }
        let retention = crate::domain::Retention::new(self.options.collection_grace, self.options.drift_micros);
        if crate::domain::named_generations(self.store.as_ref(), retention, (self.clock)().0).await?.contains(&old) {
            return Err(rotation_busy("A registered root, or one a collector still walks, names the retired generation"));
        }
        if !self.notice_laggards(Some(old.generation)).await?.is_empty() {
            return Err(rotation_busy("A fork descendant has not applied an erasure notice sealed under the retired generation"));
        }
        Ok(())
    }

    pub(super) fn require_armed_rotation(&self) -> Result<()> {
        if self.state().transactions.pending_erasure().is_some() {
            return Err(erasure_pending());
        }
        if let Some(rotation) = self.state().rotation
            && !self
                .writer
                .as_ref()
                .and_then(|writer| writer.rotation)
                .is_some_and(|armed| armed.cut == rotation.cut)
        {
            return Err(rotation_busy(
                "Recover the key rotation before admitting writes",
            ));
        }
        Ok(())
    }

    pub(super) fn require_destroyed_generation(&self) -> Result<()> {
        if self.state().rotation.is_some() && !self.rotation_destroyed() {
            return Err(rotation_busy(
                "The retiring generation still has a recovery obligation",
            ));
        }
        Ok(())
    }

    pub(super) fn rotation_destroyed(&self) -> bool {
        self.state().rotation.is_some_and(|rotation| {
            self.writer.as_ref().and_then(|writer| writer.rotation)
                .is_some_and(|armed| armed.cut == rotation.cut && armed.destroyed)
        })
    }

    pub(super) fn rotation_plan(&self, old: u64, cut: Lsn) -> Result<ErasurePlan> {
        ErasurePlan::new(
            self.stream.keys.name(old),
            cut.0,
            self.stream.quiet_micros(),
            self.options.drift_micros as u64,
        )
    }
}

fn rotation_busy(message: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/key-rotation-pending", message)
}

fn missing_rotation() -> Anomaly {
    Anomaly::fault(
        "rtdb/key-rotation",
        "The expected key rotation is absent from the applied prefix",
    )
}
