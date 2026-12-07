use logkeeper_contract::{DbRef, FeedKey, Head, Predecessor, RetireUnborn, RetireUnbornOutcome, RootBasis, UnbornFenceReceipt};
use rtdb_log::{log_error, write_error};
use rtdb_store::{PutOutcome, directory::{Cell, Db, log_ended::{EndWitness, LogEnded}, registers::{
    named::{DiscardedBirth, ForkDiscard, ForkDiscardFence, ForkDisposition, NamedRecord},
}}};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};

use super::{CellLifecycle, Outcome};
use crate::records::DropOrigin;
use crate::registers::due::DueKind;

pub(crate) fn fork_discard_order(cell: &Cell, child: Db, named: &NamedRecord) -> Result<ForkDiscard> {
    let owner = named.provisioned.as_ref().filter(|provisioned| provisioned.is_fork)
        .ok_or_else(fork_conflict)?;
    let nonce = owner.owner.fork_nonce().ok_or_else(fork_conflict)?;
    let identity = serde_json::to_vec(&(cell, &owner.pool, child, &named.feed_key, &owner.owner.principal, nonce, &owner.request))
        .map_err(|error| Anomaly::fault("rtdb.multi/fork-disposition", error.to_string()))?;
    let reservation: [u8; 32] = Sha256::new().chain_update(b"rtdb/fork-reservation/v1\0").chain_update(identity).finalize().into();
    let decision = Sha256::new().chain_update(b"rtdb/fork-discard/v1\0").chain_update(reservation).finalize().into();
    Ok(ForkDiscard { reservation, decision })
}

impl CellLifecycle {
    pub(crate) async fn discard_fork(&self, child: Db, order: ForkDiscard) -> Result<(Outcome, Option<ForkDiscardFence>)> {
        let records = self.registers.shared().named_records();
        let named = records.named(self.cell(), child).await?.ok_or_else(fork_conflict)?.value;
        let owner = named.provisioned.as_ref().ok_or_else(fork_conflict)?;
        if owner.pool != self.options.pool || fork_discard_order(self.cell(), child, &named)? != order {
            return Err(fork_conflict());
        }
        let source = named.fork_source.ok_or_else(fork_conflict)?;
        let pool = &owner.pool;
        let mut state = records.fork_disposition(pool, child).await?;
        if state.is_none() {
            let due = self.timer(DueKind::Fork, child, std::time::Duration::ZERO);
            self.arm(&due, Some("discard")).await?;
            records.put_fork_disposition(pool, child, None, &ForkDisposition::Discarding { order, fence: None }).await?;
            state = records.fork_disposition(pool, child).await?;
        }
        let state = state.ok_or_else(pending)?;
        let known_fence = match state.value {
            ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. } => return Err(attach_selected()),
            ForkDisposition::Discarded { order: held, fence } if held == order => return Ok((Outcome::Done, Some(fence))),
            ForkDisposition::Discarding { order: held, fence } if held == order => fence,
            ForkDisposition::Discarded { .. } | ForkDisposition::Discarding { .. } => return Err(fork_conflict()),
        };
        let log = self.db_log(child);
        let fence = match known_fence {
            Some(fence) => fence,
            None => {
                let retirement = unborn_retirement(&log.db, &named.feed_key, order)?;
                let result = log.heads.retire_unborn(retirement.clone()).await.map_err(write_error)?;
                let fence = match result {
                    RetireUnbornOutcome::RetiredUnborn(receipt) if receipt == retirement.receipt() => ForkDiscardFence::Unborn(receipt.bytes()),
                    RetireUnbornOutcome::RetiredUnborn(_) => return Err(fork_conflict()),
                    RetireUnbornOutcome::Occupied(record) => {
                        if record.db != log.db || record.feed_key != retirement.feed_key { return Err(fork_conflict()); }
                        log.check_head(&record.head).map_err(log_error)?;
                        let origin = DropOrigin { caller_label: order.decision.to_vec(), ..Default::default() };
                        let drops = self.registers.control_records();
                        let drop = drops.dropped(pool, child).await?;
                        if drop.as_ref().is_some_and(|record| record.origin != origin) {
                            return Err(fork_conflict());
                        }
                        let prior_birth = self.read_fork_birth(child).await?;
                        if let Some(bytes) = &prior_birth {
                            check_birth(&log.db, &retirement.feed_key, source, bytes)?;
                        } else {
                            let basis = match &record.head {
                                Head::Cold(image) => Some(&image.basis),
                                Head::Hot { genesis, .. } => match &genesis.predecessor {
                                    Predecessor::Root { basis, .. } => Some(basis),
                                    Predecessor::Empty | Predecessor::Checkpoint(_) | Predecessor::Segment { .. } => None,
                                },
                                Head::End { basis, .. } => Some(basis),
                            };
                            let initial = matches!(basis, Some(RootBasis::Fork { parent, cap })
                                if rtdb_log::log_address::database(&parent.db) == source.parent.0 && cap.0 == source.cut.position);
                            if !initial && drop.is_none() { return Err(pending()); }
                        }
                        match self.end_database(child, false, &origin).await? {
                            Outcome::Done => {},
                            other => return Ok((other, None)),
                        }
                        let ended = log.observe_head().await.map_err(log_error)?;
                        log.check_head(&ended.head.value).map_err(log_error)?;
                        if !matches!(&ended.head.value, Head::End { cause: logkeeper_contract::EndCause::Terminal { memo, .. }, .. } if memo.is_empty()) {
                            return Err(pending());
                        }
                        let position = ended.head.value.recorded().0;
                        let birth = match self.read_fork_birth(child).await?.or(prior_birth) {
                            Some(bytes) => {
                                check_birth(&log.db, &retirement.feed_key, source, &bytes)?;
                                DiscardedBirth::Sealed(bytes)
                            }
                            None if position == source.cut.position => DiscardedBirth::EndedBeforeSeal,
                            None => return Err(pending()),
                        };
                        let drop = drops.dropped(pool, child).await?.filter(|record| record.origin == origin).ok_or_else(pending)?;
                        ForkDiscardFence::Born { head_version: ended.head.version.0, position, unreadable_by_micros: drop.unreadable_by_micros, birth }
                    }
                };
                let next = ForkDisposition::Discarding { order, fence: Some(fence.clone()) };
                if records.put_fork_disposition(pool, child, Some(&state.tag), &next).await? == PutOutcome::Conflict {
                    return Err(pending());
                }
                fence
            }
        };

        let reclaimed = self.reclaim_fork_discard(child, source, &named.feed_key, order, &fence).await?;
        if !reclaimed {
            // An unborn fence excludes every serving head. A Writing attempt already has durable work that
            // will collect its inaccessible artifacts independently of the reservation's receipt.
            let covered_unborn = matches!(&fence, ForkDiscardFence::Unborn(_))
                && self.storage.forks.staging(child)?.has_writers().await?;
            if !covered_unborn { return Err(pending()); }
        }
        let state = records.fork_disposition(pool, child).await?.ok_or_else(pending)?;
        if state.value == (ForkDisposition::Discarded { order, fence: fence.clone() }) {
            return Ok((Outcome::Done, Some(fence)));
        }
        if state.value != (ForkDisposition::Discarding { order, fence: Some(fence.clone()) }) { return Err(fork_conflict()); }
        let finished = ForkDisposition::Discarded { order, fence: fence.clone() };
        if records.put_fork_disposition(pool, child, Some(&state.tag), &finished).await? == PutOutcome::Conflict {
            return Err(pending());
        }
        Ok((Outcome::Done, Some(fence)))
    }

    pub(super) async fn reclaim_fork_discard(
        &self, child: Db, source: rtdb_store::directory::registers::named::ForkSource, feed_key: &[u8], order: ForkDiscard, fence: &ForkDiscardFence,
    ) -> Result<bool> {
        let log = self.db_log(child);
        let ended = match fence {
            ForkDiscardFence::Unborn(bytes) => {
                let receipt = UnbornFenceReceipt::decode(bytes).ok_or_else(fork_conflict)?;
                let retirement = unborn_retirement(&log.db, feed_key, order)?;
                LogEnded::retired_unborn(&retirement, &receipt).map_err(|_| fork_conflict())?
            }
            ForkDiscardFence::Born { head_version, position, birth, .. } => {
                let head = log.head().await.map_err(log_error)?;
                if head.version.0 != *head_version || head.value.recorded().0 != *position { return Err(fork_conflict()); }
                match birth {
                    DiscardedBirth::Sealed(_) => LogEnded::checked(child.0, EndWitness::Drop(&head.value))?,
                    DiscardedBirth::EndedBeforeSeal => LogEnded::unsealed_fork(child.0, &head.value, logkeeper_contract::Lsn(source.cut.position))?,
                }
            }
        };
        self.storage.forks.close_fork_edge(source.parent, child).await?;
        self.storage.disposal.dispose_fork(ended).await
    }
}

fn unborn_retirement(child: &DbRef, feed_key: &[u8], order: ForkDiscard) -> Result<RetireUnborn> {
    let feed_key = FeedKey::new(feed_key.to_vec()).ok_or_else(fork_conflict)?;
    Ok(RetireUnborn { child: child.clone(), feed_key, reservation: order.reservation, decision: order.decision })
}

fn check_birth(db: &logkeeper_contract::DbRef, key: &FeedKey, source: rtdb_store::directory::registers::named::ForkSource, bytes: &[u8]) -> Result<()> {
    let birth = rtdb_log::sealed_frame::SealedBirth::decode(bytes)?;
    let point = birth.branch().ok_or_else(fork_conflict)?;
    if &birth.witness.genesis.db != db || &birth.witness.genesis.feed_key != key
        || point.cut.basis.database.0 != source.parent.0.into_bytes() || point.cut.basis.version.0 != source.cut.position
        || point.time_micros() != source.cut.time_micros
    { return Err(fork_conflict()); }
    Ok(())
}

pub(super) const ATTACH_SELECTED: &str = "rtdb.multi/fork-attach-selected";

fn attach_selected() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, ATTACH_SELECTED, "Attach owns the reserved fork")
}

fn pending() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/fork-discard-pending", "The reserved fork's disposal is pending")
}

fn fork_conflict() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/fork-disposition", "The disposal names another fork reservation")
}
