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
        let durable = self.durable(db).await?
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
        let sealed = self.seal_end(db, current.head.version, next, envelope).await?;
        self.release(db).await;
        match sealed {
            Ok(head) => Ok(SealOutcome::Sealed { version: head.version.0, lsn: head.value.recorded().0, writer_epoch: current.writer_epoch }),
            // A quorum answered the fence: nothing was lost, and nothing was written. The segment is fenced, and the
            // next wake fails it over as a takeover does.
            Err(Refusal::NotLost) => Err(decide::not_lost(&name, db)),
            Err(refusal) => Err(log_error(refusal)),
        }
    }

    /// An `End` seal of `db` from `expected`, retried while its outcome is unknown and the head did not move.
    pub(super) async fn seal_end(&self, db: Db, expected: HeadVersion, next: Next, envelope: Bytes) -> Result<std::result::Result<Versioned<Head>, Refusal>> {
        let log = self.log(db);
        for _ in 0..SEAL_ATTEMPTS {
            match log.seal_terminal_at(expected, next.clone(), envelope.clone()).await {
                Ok(Sealed::Settled(head)) => return Ok(Ok(head)),
                Ok(Sealed::Hot { .. }) => return Err(Anomaly::from_code(rtdb_cell_records::errors::SEAL, "An End seal installed a Hot head")),
                Err(WriteError::Definite(refusal)) => return Ok(Err(refusal)),
                Err(WriteError::Unknown(unknown)) => {
                    let observed = log.observe_head().await.map_err(log_error)?;
                    rtdb_log::checked_head(&log, &observed.head.value)?;
                    match decide::after_unknown_seal(&next, expected, &observed.head) {
                        AfterUnknown::Retry => {
                            tracing::debug!(target: "rtdb_multi::cell", %db, cause = ?unknown.cause,
                                "An end seal's outcome was unknown and the head did not move; sealing again");
                        }
                        AfterUnknown::Landed if expected.0.checked_add(1) == Some(observed.head.version.0) => {
                            let scope = log.scoped_heads.as_ref().ok_or_else(|| log_error(Refusal::InvalidBasis))?;
                            let selected = scope.read_control_record(
                                &log.db, &observed.head.annex, rtdb_log::head_annex::ControlKind::Terminal,
                            ).await.map_err(log_error)?;
                            if selected == envelope { return Ok(Ok(observed.head)); }
                            return Ok(Err(Refusal::HeadMoved { current: Box::new(observed.head) }));
                        }
                        AfterUnknown::Landed | AfterUnknown::Moved => {
                            return Ok(Err(Refusal::HeadMoved { current: Box::new(observed.head) }));
                        }
                    }
                }
            }
        }
        Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN,
            format!("{db}: the log could not settle a seal's outcome; retry")))
    }

    /// The declared-loss successor inherits the lost database's newest durable checkpoint or its birth root.
    /// The segment above that cut can be unavailable.
    pub(super) async fn loss_successor_root(
        &self, lost: Db, successor: Db, custody_edep: Option<u64>,
    ) -> Result<(Bytes, RootBasis)> {
        let (durable, _) = self.durable(lost).await?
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
