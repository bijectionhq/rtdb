//! Seals the initial cold head and records its birth.

use super::*;

impl Seats {
    pub(super) async fn birth_origin(&self, db: Db) -> Result<Option<rtdb_log::scoped_head::BirthOrigin>> {
        use rtdb_log::scoped_head::BirthOrigin;
        use rtdb_lineage::{lineage::Birth, lineage::lineage};

        let buffers = self.databases.opener().buffers();
        let manifest = lineage(buffers.object_store().as_ref(), db.0).await?;
        if let Some(parent) = manifest.born_of {
            return Ok(Some(match parent.birth {
                Birth::Fork { .. } | Birth::BitemporalFork { .. } => BirthOrigin::Fork(parent.database),
                Birth::DeclaredLoss => BirthOrigin::DeclaredLoss(parent.database),
            }));
        }
        // A regional replacement's source was never born in this storage domain, so no manifest names it: its imported
        // birth root does.
        Ok(self.imported_birth(db.0).await?.map(|imported| BirthOrigin::DeclaredLoss(imported.predecessor())))
    }

    /// `db`'s imported birth root, when it was born a regional replacement or an in-Cell successor of one.
    pub(super) async fn imported_birth(&self, db: uuid::Uuid) -> Result<Option<rtdb_fold_persisted::durable_roots::ImportedRoot>> {
        let store = self.databases.opener().store();
        let Some(birth) = rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), db).await? else { return Ok(None) };
        Ok(match birth.decode()? {
            ColdRoot::Imported(imported) => Some(imported),
            _ => None,
        })
    }

    /// Rejects a disposal tombstone or an existing birth root during a fresh claim.
    pub async fn require_unused_media(&self, db: Db) -> Result<()> {
        let name = db.to_string();
        let storage = self.databases.opener();
        if storage.disposed(db.0).await? {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, format!("{name} is disposed")));
        }
        if storage.newest_root(db.0).await?.is_some() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, format!("{name} has a birth root")));
        }
        Ok(())
    }

    /// Publishes a cold head create-only and settles a replay against the occupying head.
    pub async fn birth(
        &self, db: Db, plan: &crate::lifecycle::acts::BirthPlan, admission: crate::lifecycle::acts::BirthAdmission,
    ) -> Result<crate::lifecycle::acts::Born> {
        use crate::lifecycle::acts::{BirthAdmission, BirthPlan};
        if let BirthPlan::Created { founder, .. } = plan {
            founder.require_birth(&self.cell, db, &self.pool)?;
        }
        if admission == BirthAdmission::Fresh {
            self.require_unused_media(db).await?;
        } else if self.databases.opener().disposed(db.0).await? {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, format!("{db} is disposed")));
        }
        let edge = match plan {
            BirthPlan::Created { .. } => None,
            BirthPlan::Forked { parent, .. } | BirthPlan::LossSuccessor { lost: parent, .. } =>
                Some((*parent, self.arm_fork_edge(*parent, db).await?)),
        };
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
                self.arm_filtered_birth_erasures(&registered, &folded).await?;
                rtdb_cell_records::fences::FenceEnrollments::new(self.registers.directory().shared().objects().clone(), self.cell.clone())
                    .enroll_birth(DatabaseId::from_uuid(db.0), folded.fence_floors()).await?;
                let deadlines = self.fork_reaction_roots(&registered, &folded).await?;
                let image = registered.image();
                log.adopt_fork_with_deadlines(image.root.clone(), image.basis.clone(), deadlines).await
            }
        };
        let born = match created {
            Ok(_) => self.observe(db).await?.ok_or_else(|| log_error(Refusal::Corrupted))?,
            Err(WriteError::Definite(Refusal::Exists)) => {
                let existing = self.observe(db).await?.ok_or_else(|| log_error(Refusal::Corrupted))?;
                if admission == BirthAdmission::Fresh || matches!(existing.head.value, Head::End { .. }) {
                    return Err(decide::claim_refused(&db.to_string(), db, &existing.head.value));
                }
                existing
            }
            Err(error) => return Err(write_error(error)),
        };
        if let Some((parent, edge)) = &edge {
            self.settle_fork_edge(*parent, db, edge, matches!(plan, BirthPlan::Forked { .. })).await;
        }
        self.born(db, born).await
    }

    pub async fn birth_evidence(&self, db: Db) -> Result<Option<Vec<u8>>> {
        let Some(observed) = self.observe(db).await? else { return Ok(None) };
        self.log(db).birth_evidence(&observed.head.value).await?.map(|birth| birth.encode()).transpose()
    }

    pub(super) async fn born(&self, db: Db, observed: HeadObservation) -> Result<crate::lifecycle::acts::Born> {
        let log = self.log(db);
        if matches!(&observed.head.value, Head::Cold(image) if matches!(image.basis, RootBasis::Fork { .. }))
            && let rtdb_log::deadline::RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(log_error)?
            && roots.slots.is_some()
        {
            rtdb_cell_due::due_runner::row_deadlines::arm_fork(
                &self.registers, &self.pool, db, roots, self.node.as_str(), &self.databases.opener().settings().memory,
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
                    _ => Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth")),
                }
            }
        }
    }
}
