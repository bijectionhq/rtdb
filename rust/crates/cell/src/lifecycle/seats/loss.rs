//! Ends a declared-lost head and constructs its successor root.

use super::*;

impl Seats {
    /// Declares `db`'s `Hot` head at `version` lost to `successor` (already born from `db`'s newest durable
    /// root): `End{Lost{successor}}` sealed without a quorum fence, over the operator's `evidence`. The caller
    /// waited out the quiet window first. A head sealed onward by a quorum lost nothing and refuses
    /// [`rtdb_cell_records::errors::LOSS_REFUTED`]; a retry that finds the loss sealed to `successor` answers it.
    pub(in crate::lifecycle) async fn declare_lost(&self, db: Db, version: u64, order: Box<crate::lifecycle::acts::LossOrder>) -> Result<SealOutcome> {
        decide::check_loss_evidence(&order.evidence)?;
        let successor = order.successor;
        let current = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        let name = db.to_string();
        match decide::loss(&name, db, current.head.value.clone(), successor, &order.evidence) {
            Loss::Declare { .. } => {}
            Loss::Declared => return Err(head_moved(db, "reopen the selected loss envelope")),
            Loss::SealedOnward => return Err(decide::not_lost(&name, db)),
            Loss::Refused(refused) => return Err(refused),
        }
        rtdb_log::head_annex::HeadAnnex::decode(&current.head.annex).ok_or_else(|| log_error(Refusal::Corrupted))?;
        if current.head.version.0 != version {
            return Err(head_moved(db, format!("expected version {version}, found {}", current.head.version.0)));
        }
        let durable = self.loss_durable(db, &current.head.value).await?
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::LOSS_DURABLE, format!("{db} has a loss successor but no durable point")))?;
        let continued = Continued {
            successor: log_address::successor_ref(self.own.scope.pool.clone(), successor.0),
            root: durable.1,
            durable: match &durable.0 {
                DurablePoint::Checkpoint { checkpoint, stamps } => Some(((**checkpoint).clone(), stamps.clone())),
                DurablePoint::Empty | DurablePoint::Fork { .. } => None,
            },
        };
        let next = decide::lost(&order.evidence, Some(continued));
        let envelope = crate::lifecycle::pool_heads::encode_terminal(&crate::lifecycle::pool_heads::PreparedTerminal::Loss {
            predecessor: version,
            database: db,
            cut: SuspensionCut {
                head_version: version,
                head_position: current.head.value.recorded().0,
                time_micros: current.cut.time_micros,
                frame_digest: current.cut.frame_digest,
            },
            order,
        })?;
        let sealed = crate::lifecycle::pool_heads::seal_end(&self.log(db), db, current.head.version, next, envelope).await?;
        self.release(db).await;
        match sealed {
            Ok(head) => Ok(SealOutcome::Sealed { version: head.version.0, lsn: head.value.recorded().0, writer_epoch: current.writer_epoch }),
            // A quorum answered the fence: nothing was lost, and nothing was written. The segment is fenced, and the
            // next wake fails it over as a takeover does.
            Err(Refusal::NotLost) => Err(decide::not_lost(&name, db)),
            Err(refusal) => Err(log_error(refusal)),
        }
    }

    /// What a declared loss of `db` over `head` continues: `db`'s durable point ([`Self::durable`]), judged by
    /// [`decide::loss_cover`] against `head`'s hot segment before any successor root or seal.
    async fn loss_durable(&self, db: Db, head: &Head) -> Result<Option<(DurablePoint, Bytes)>> {
        let point = self.durable(db).await?;
        if let Some((durable, _)) = &point {
            let hot_base = match head {
                Head::Hot { genesis, .. } => Some(genesis.base),
                _ => None,
            };
            decide::loss_cover(&db.to_string(), db, durable, hot_base)?;
        }
        Ok(point)
    }

    /// The declared-loss successor inherits the lost database's newest durable checkpoint or its birth root, which
    /// reaches every position a quorum sealed ([`Self::loss_durable`]). The hot segment above that cut can be
    /// unavailable.
    pub(super) async fn loss_successor_root(
        &self, lost: Db, successor: Db, custody_edep: Option<u64>,
    ) -> Result<(Bytes, RootBasis)> {
        let observed = self.observe(lost).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        let (durable, _) = self.loss_durable(lost, &observed.head.value).await?
            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::LOSS_DURABLE_PENDING, format!("{lost} has no durable point a successor can continue; retry")))?;
        let lost_log = self.own.database(lost.0);
        let witnessed = rtdb_log::KeeperTime::new(&lost_log).witness().await?;
        let (cold, basis) = match &durable {
            DurablePoint::Checkpoint { checkpoint, .. } => {
                self.databases.reader_database(DatabaseId::from(lost.0)).await?.fork_lost(&lost_log, checkpoint, successor.0, witnessed.upper(), custody_edep).await?
            }
            DurablePoint::Fork { .. } | DurablePoint::Empty => {
                let buffers = self.databases.opener().buffers();
                rtdb_fold_persisted::durable_roots::put_unflushed_loss_successor(buffers.object_store().as_ref(), lost.0, successor.0, witnessed, custody_edep).await
                    ?
            }
        };
        if let RootBasis::Fork { parent, .. } = &basis
            && let ColdRoot::Fork(fork) = cold.decode()?
            && let Some(image) = fork.checkpoint_image(parent)?
        {
            self.databases.opener().parent_roots().remember_object(parent.db.clone(), &image);
        }
        Ok((cold.root, basis))
    }
}
