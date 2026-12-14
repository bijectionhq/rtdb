//! Seals the initial cold head and records its birth.

use super::*;

impl Seats {
    pub(super) async fn birth_origin(&self, db: Db) -> Result<Option<rtdb_log::scoped_head::BirthOrigin>> {
        use rtdb_log::scoped_head::BirthOrigin;
        use rtdb_unit_store::crypt::lineage::{Birth, lineage};

        let buffers = self.databases.opener().buffers();
        let manifest = lineage(buffers.object_store().as_ref(), db.0).await?;
        Ok(manifest.born_of.map(|parent| match parent.birth {
            Birth::Fork { .. } => BirthOrigin::Fork(parent.database),
            Birth::DeclaredLoss => BirthOrigin::DeclaredLoss(parent.database),
        }))
    }

    /// Refuses an id anything ever used, read fresh: a head (an ended one is [`crate::errors::PLANNED_ENDED`]), a
    /// disposal tombstone, or a birth root that no head followed.
    pub async fn require_unclaimed(&self, db: Db) -> Result<()> {
        let name = db.to_string();
        if let Some(existing) = self.observe(db).await? {
            return Err(decide::claim_refused(&name, db, &existing.head.value));
        }
        let storage = self.databases.opener();
        if storage.disposed(db.0).await? {
            return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{name} is disposed")));
        }
        if storage.newest_root(db.0).await?.is_some() {
            return Err(Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, format!("{name} has a birth root")));
        }
        Ok(())
    }

    /// Births `db` `Cold` with no writer. Create-only: a head already there is the birth that stands, and a
    /// retry answers it.
    pub async fn birth(&self, db: Db, plan: &crate::lifecycle::acts::BirthPlan) -> Result<crate::lifecycle::acts::Born> {
        use crate::lifecycle::acts::BirthPlan;
        if let BirthPlan::Created { founder, .. } = plan {
            founder.require_birth(&self.cell, db, &self.pool)?;
        }
        if let Some(existing) = self.observe(db).await? {
            if matches!(existing.head.value, Head::End { .. }) {
                return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{db} ended; no database is born under it again")));
            }
            return self.born(db, existing).await;
        }
        if self.databases.opener().disposed(db.0).await? {
            return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{db} is disposed")));
        }
        let (root, basis) = match plan {
            BirthPlan::Created { window, census, custody_edep, .. } => {
                let cold = RootImage::empty_birth(*window, census.clone())?.with_birth_custody_edep(*custody_edep)?;
                // Before the head: a failover finds the birth window only in this object.
                let buffers = self.databases.opener().buffers();
                rtdb_fold_persisted::durable_roots::put_birth_root(buffers.object_store().as_ref(), db.0, &cold, None).await?;
                (cold.root, RootBasis::Empty)
            }
            BirthPlan::Forked { parent, cut_position, filter, window, custody_edep } => {
                let (root, basis) = self.fork_root(*parent, db, *cut_position, filter.as_ref(), *window, *custody_edep).await?;
                (root, basis)
            }
            BirthPlan::LossSuccessor { lost, custody_edep, .. } => self.loss_successor_root(*lost, db, *custody_edep).await?,
        };
        let log = self.log(db);
        let created = match basis {
            RootBasis::Empty => log.create(root).await,
            basis => {
                let registered = self.registered_fork_image(db, &root, &basis).await?;
                let folded = self.fold_fork_birth(&registered).await?;
                crate::fences::FenceEnrollments::new(self.registers.shared().objects().clone(), self.cell.clone())
                    .enroll_birth(DatabaseId::from_uuid(db.0), folded.fence_floors()).await?;
                let deadlines = self.fork_reaction_roots(&registered, &folded).await?;
                let image = registered.image();
                log.adopt_fork_with_deadlines(image.root.clone(), image.basis.clone(), deadlines).await
            }
        };
        match created {
            Ok(_) | Err(WriteError::Definite(Refusal::Exists)) => {}
            Err(error @ WriteError::Unknown(_)) => if self.observe(db).await?.is_none() { return Err(write_error(error)) },
            Err(error) => return Err(write_error(error)),
        }
        let born = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        self.born(db, born).await
    }

    pub(super) async fn born(&self, db: Db, observed: HeadObservation) -> Result<crate::lifecycle::acts::Born> {
        let log = self.log(db);
        if matches!(&observed.head.value, Head::Cold(image) if matches!(image.basis, RootBasis::Fork { .. }))
            && let rtdb_log::deadline::RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(log_error)?
            && roots.slots.is_some()
        {
            crate::due_runner::row_deadlines::arm_fork(
                &self.registers, &self.pool, db, roots, self.node.as_str(),
            ).await?;
        }
        let birth = log.birth_evidence(&observed.head.value).await?;
        let birth_bytes = birth.as_ref().map(|birth| birth.encode()).transpose()?.unwrap_or_default();
        Ok(crate::lifecycle::acts::Born {
            version: observed.head.version.0,
            lsn: observed.head.value.recorded().0,
            writer_epoch: observed.writer_epoch,
            birth_bytes, loss_cut: None,
        })
    }

    /// Writes `child`'s birth root object. A retry that finds the object a fork of `parent` published answers it.
    pub(super) async fn publish_birth_root(&self, parent: Db, child: Db, cold: RootImage) -> Result<(Bytes, RootBasis)> {
        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let store = buffers.object_store();
        let witnessed = rtdb_log::KeeperTime::new(&self.own.database(parent.0))
            .witness().await?;
        match rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), child.0, &cold, Some(witnessed)).await {
            Ok(()) => Ok((cold.root, cold.basis)),
            Err(error) => {
                let Some(published) = rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), child.0).await? else {
                    return Err(error);
                };
                match published.decode()? {
                    ColdRoot::Fork(fork) if fork.parent == parent.0 => {
                        if let RootBasis::Fork { parent, .. } = &published.basis
                            && let Some(image) = fork.checkpoint_image(parent)?
                        {
                            storage.parent_roots().remember_object(parent.db.clone(), &image);
                        }
                        Ok((published.root, published.basis))
                    }
                    _ => Err(Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth")),
                }
            }
        }
    }
}
