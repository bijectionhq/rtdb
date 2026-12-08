mod order;

use logkeeper_contract::{EndCause, Head};
use order::{TerminalMode, TerminalReply};
use rtdb_store::register::Db;
use crate::records::NameRecord;
use rtdb_value::coord::TerminalCut;
use rtdb_store::directory::registers::terminal::{TerminalCause, TerminalDecision, TerminalRefusal};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::decide::{self, Outcome, Place, SuccessorFork};
use crate::wire::{SplitChildRefusal, TerminalAnswer};

use super::CellLifecycle;

impl CellLifecycle {
    pub async fn replay_terminal(&self, name: &str, db: Db, decision: TerminalDecision) -> Result<TerminalAnswer> {
        let reply = order::seal_terminal(&self.registers, self.cell(), &self.db_log(db), name, decision, TerminalMode::ReplayOnly, None).await?;
        self.answer(name, db, reply).await
    }

    /// Parks the parent at a confirmed cut and checks its children before ordering the end.
    pub async fn seal_terminal(&self, name: &str, decision: TerminalDecision, replay: bool) -> Result<(Outcome, Option<TerminalAnswer>)> {
        if replay {
            let (db, dropped) = match self.registers.control_records().name(self.pool(), name).await?.map(|observed| observed.value) {
                Some(NameRecord::Bound { db, .. }) => (db, false),
                Some(NameRecord::Dropped { db }) => (db, true),
                Some(NameRecord::Moved { pool, .. }) => return Ok((Outcome::Elsewhere { pool }, None)),
                Some(NameRecord::Retiring { .. }) | None => return Ok((Outcome::Gone, None)),
            };
            let answer = self.replay_terminal(name, db, decision).await?;
            let answer = if !dropped && matches!(answer, TerminalAnswer::Gone) { TerminalAnswer::NoDecision } else { answer };
            return Ok((Outcome::Done, Some(answer)));
        }
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        if let TerminalCause::Split { children, source } = &decision.cause {
            let mut ids = std::collections::BTreeSet::new();
            let min_children = if source.is_some() { 1 } else { 2 };
            if decision.expected.position == 0 || decision.expected.time_micros.is_none()
                || !(min_children..=logkeeper_contract::MAX_SPLIT_SUCCESSORS).contains(&children.len())
                || children.iter().any(|(child, _)| *child == db || child.0.is_nil() || !ids.insert(*child))
            {
                return Err(Anomaly::incorrect("rtdb.multi/seal-terminal", "A split requires a positive timed cut and bounded distinct filtered children"));
            }
            if source.is_some_and(|source| source.database.0.is_nil() || source.cut.position == 0 || source.cut.time_micros.is_none()) {
                return Err(Anomaly::incorrect("rtdb.multi/seal-terminal", "A split source requires a database and a positive timed cut"));
            }
        }
        let Some(mut current) = self.head(db).await? else { return Ok((Outcome::Gone, None)) };
        if !matches!(current.value, Head::End { .. }) {
            if decision.retain_for > 0 {
                let cap = self.history_policy().max_window.as_secs();
                if decision.retain_for > cap {
                    return Err(Anomaly::incorrect("rtdb.multi/terminal-retention",
                        format!("This history policy allows a terminal retention hold of at most {cap} seconds")));
                }
            }
            self.require_unsuspended(db).await?;
        }
        if matches!(decide::place(&current, self.options.me), Place::Here) {
            if !self.held.lock().contains_key(&db) { self.wake(db, false).await?; }
            self.park(db).await?;
            let Some(parked) = self.head(db).await? else { return Ok((Outcome::Gone, None)) };
            current = parked;
        }
        let mode = match decide::place(&current, self.options.me) {
            Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, None)),
            Place::Ended { moved: Some(pool) } => return Ok((Outcome::Elsewhere { pool }, None)),
            Place::Ended { moved: None } => TerminalMode::Recover,
            Place::Here => return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict",
                format!("{name} was woken again before its terminal seal; retry"))),
            Place::Parked { .. } => {
                let through = current.value.recorded().0;
                let recorded = if through == 0 { None } else { self.storage.parked.cold_cut_time(db, through).await? };
                if through != decision.expected.position || !decide::expected_time_holds(decision.expected.time_micros, recorded) {
                    return Ok((Outcome::Done, Some(TerminalAnswer::HeadMoved { position: through, time_micros: recorded })));
                }
                if let Some(refused) = self.check_terminal_children(name, db, &decision).await? {
                    return Ok((Outcome::Done, Some(refused)));
                }
                TerminalMode::Order
            }
        };
        let parked_seal = if matches!(&current.value, Head::End { cause: EndCause::Terminal { memo, .. }, .. } if memo.is_empty()) {
            None
        } else {
            self.parked_seal_at(db, &current.value, current.value.recorded()).await?
        };
        let reply = order::seal_terminal(&self.registers, &self.options.cell, &self.db_log(db), name, decision, mode,
            parked_seal.as_ref()).await?;
        Ok((Outcome::Done, Some(self.answer(name, db, reply).await?)))
    }

    async fn check_terminal_children(&self, name: &str, db: Db, decision: &TerminalDecision) -> Result<Option<TerminalAnswer>> {
        match &decision.cause {
            TerminalCause::Successor(successor) => self.not_forked_at(name, db, *successor, &decision.expected).await,
            TerminalCause::Split { children, source } => {
                let (source_db, source_cut) = source.map_or((db, decision.expected), |source| (source.database, source.cut));
                for (child, filter_digest) in children {
                    let refused = |cause| Some(TerminalAnswer::SplitChildRejected { child: *child, cause });
                    let named = self.registers.control_records().binding(self.cell(), *child).await?;
                    let Some(reservation) = named.and_then(|named| named.provisioned).filter(|reserved| reserved.is_fork) else {
                        return Ok(refused(SplitChildRefusal::NotReserved));
                    };
                    if reservation.access == crate::records::TenantAccess::Hidden {
                        let retry = crate::lifecycle_retries::retry_record(&self.registers, &reservation.pool, &reservation.owner).await?;
                        let Some(retry) = retry.filter(|retry| retry.value.planned == Some(*child) && retry.value.request == reservation.request
                            && retry.value.outcome.is_some() && retry.value.fork.is_some())
                        else {
                            return Ok(refused(SplitChildRefusal::NotReserved));
                        };
                        if crate::lifecycle_retries::fork_retired(&self.registers, &reservation.pool, &reservation.owner).await?
                            || self.fork_time().await?.0.div_euclid(1_000) >= retry.value.expires_at
                        {
                            return Ok(refused(SplitChildRefusal::NotReserved));
                        }
                    }
                    let child_log = self.logs.pools.of(&reservation.pool)?.database(child.0);
                    let head = match child_log.head().await {
                        Ok(head) => {
                            super::checked(&child_log, &head.value)?;
                            if matches!(&head.value, logkeeper_contract::Head::End { cause, .. }
                                if !matches!(cause, logkeeper_contract::EndCause::Moved { .. }))
                            {
                                return Ok(refused(SplitChildRefusal::NotReserved));
                            }
                            head
                        }
                        Err(logkeeper_contract::Refusal::NotFound) => return Ok(refused(SplitChildRefusal::NotReserved)),
                        Err(error) => return Err(rtdb_log::log_error(error)),
                    };
                    if !matches!(self.storage.forks.child_birth(source_db, *child).await?,
                        rtdb_unit_store::crypt::lineage::ChildBirth::Forked { .. })
                    {
                        return Ok(refused(SplitChildRefusal::NotReserved));
                    }
                    let birth = child_log.fork_birth_evidence(&head.value).await?
                        .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/fork-birth-pending",
                            "The reserved split child's signed birth is unavailable"))?;
                    let birth = birth.forked().ok_or_else(rtdb_log::seal_pack::malformed)?;
                    let point = birth.branch().ok_or_else(rtdb_log::seal_pack::malformed)?;
                    if point.cut.basis.database.0 != source_db.0.into_bytes() || birth.child().0 != child.0.into_bytes() {
                        return Ok(refused(SplitChildRefusal::NotReserved));
                    }
                    if point.cut.basis.version.0 != source_cut.position || point.time_micros() != source_cut.time_micros {
                        return Ok(refused(SplitChildRefusal::WrongCut));
                    }
                    if point.filter.map(|digest| digest.0) != Some(*filter_digest) {
                        return Ok(refused(SplitChildRefusal::WrongFilter));
                    }
                }
                Ok(None)
            }
        }
    }

    async fn not_forked_at(&self, name: &str, db: Db, successor: Db, expected: &TerminalCut) -> Result<Option<TerminalAnswer>> {
        let birth = self.storage.forks.child_birth(db, successor).await?;
        Ok(match decide::successor_fork(birth, expected) {
            SuccessorFork::At => None,
            SuccessorFork::NotAt { fork: None } => Some(TerminalAnswer::NotForkedAt { fork_cut: None }),
            SuccessorFork::NotAt { fork: Some((position, as_of)) } => {
                let time_micros = match as_of {
                    Some(as_of) => Some(as_of),
                    None => self.cut_time(name, position).await.ok().flatten(),
                };
                Some(TerminalAnswer::NotForkedAt { fork_cut: Some(TerminalCut { position, time_micros }) })
            }
            SuccessorFork::Unrecorded => return Err(decide::successor_unrecorded(successor)),
        })
    }

    /// `reply` on the wire; a moved head carries the time this node reads at its position, when it reads one.
    async fn answer(&self, name: &str, db: Db, reply: TerminalReply) -> Result<TerminalAnswer> {
        Ok(match reply {
            TerminalReply::Sealed(decision) => TerminalAnswer::Sealed {
                evidence: order::terminal_evidence(&self.registers, &self.options.cell, &self.db_log(db), &decision).await?,
                decision,
            },
            TerminalReply::Terminal(decision) => TerminalAnswer::Terminal(decision),
            TerminalReply::Refused(TerminalRefusal::HeadMoved { position }) => {
                TerminalAnswer::HeadMoved { position, time_micros: self.cut_time(name, position).await.ok().flatten() }
            }
            TerminalReply::Refused(TerminalRefusal::NotForkedAt { fork_cut }) => TerminalAnswer::NotForkedAt { fork_cut },
            TerminalReply::Refused(TerminalRefusal::Gone) => TerminalAnswer::Gone,
            TerminalReply::Refused(TerminalRefusal::Ended) => TerminalAnswer::Ended,
            TerminalReply::NoDecision => TerminalAnswer::NoDecision,
            TerminalReply::NoRecord => TerminalAnswer::Gone,
        })
    }
}

