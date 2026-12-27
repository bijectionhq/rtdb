//! Drop, terminal seals, quarantine and declared loss.

use rtdb_value::error::public;
use std::convert::Infallible;
use std::time::Duration;
use rtdb_effects::plan::drive;
use rtdb_erase_ledger::failed_read::FailedRead;
use rtdb_cell_registers::standing::errors::STANDING_STATE;
use rtdb_store::register::Db;
use rtdb_store::register::{CasOutcome, Tagged};
use rtdb_value::counter::next_u64;
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::timestamp::Timestamp;
use super::*;
use crate::decide::LossEvidence;
use rtdb_fold_persisted::obligations::{Disposition, EndDisposition};
use crate::lifecycle::desk::{DropScope, GenesisDatabase, IdClaim};
use crate::lifecycle::region_recovery::import_end_step::{Stands, Watch, watch};
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_registers::records::{DropRecord, ForkDiscard, ForkDiscardTarget, ForkDisposition, LifecycleOutcome, NamedRecord, TerminalSealEvidenceRecord};
use crate::seat::SeatKind;
use crate::residency::Tenancy;
use rtdb_cell_registers::standing::{Service, Standing, StandingEvent, TerminalDecision, quarantined};
use super::birth::birth_conflict;
use super::clear_run::{self, Act, Told, Unfinished};
use super::{drop_run, expire_run, loss_run};
use super::verbs::{over, quarantined_during};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_w31_step;

/// The incident that a clearance ends, and the standing that marks it.
struct Clearance {
    evidence: rtdb_cell_registers::records::QuarantineEvidenceRecord,
    current: Standing,
}

/// What one call declares about a lost database, and the standing that it was read in.
struct Declaration<'a> {
    name: &'a DatabaseName,
    successor_name: DatabaseName,
    successor: Db,
    window: Duration,
    evidence: LossEvidence,
    stated: rtdb_cell_registers::records::LossStated,
    custody_edep: Option<u64>,
    end_position: u64,
    current: Standing,
}

impl Declaration<'_> {
    /// Whether an End selects this declaration's own order. Two calls under one retry key can state different times.
    fn is_of(&self, original: &LossOrder) -> bool {
        terminal_step::declaration_matches_order(
            &original.name == self.name,
            original.successor_name == self.successor_name,
            original.successor == self.successor,
            original.window == self.window,
            original.custody_edep == self.custody_edep,
            original.evidence == self.evidence,
            original.stated.basis == self.stated.basis,
        )
    }
}

/// What one call orders about the end of a database. `lost` is the operator's evidence of lost keepers.
struct DropOrder<'a> {
    name: &'a DatabaseName,
    record: DropRecord,
    scope: DropScope,
    lost: Option<LossEvidence>,
}

/// The head that a Drop goes over, and the dues that its end leaves.
struct DropDue {
    version: u64,
    lsn: u64,
    current: Standing,
    /// The code of the try to finish the restore that hides the head, if that says that something is damaged or gone.
    damaged: Option<String>,
    dropped: DueSet,
}

/// The head that a Drop reads, and [`DropDue::damaged`].
type DropBase = (u64, u64, Standing, Option<String>);

/// What the birth and the seal of a declared loss take from its check.
struct LossChecked {
    /// The dues of the ended head.
    after: DueSet,
    source: Rebuildable,
}

/// The born successor of a declared loss, and the dues of the head that ends for it.
struct LossBorn {
    after: DueSet,
    born: super::Born,
}

/// The caller for which the id of a stopped create is kept.
struct AwaitingCaller {
    /// The name that it asked for.
    name: String,
    /// When it first asked. Absent for a birth that genesis declared.
    asked_micros: Option<i64>,
}

/// What the end of an unnamed database came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnboundEnd {
    /// This call ended the database or fenced its unborn id.
    Ended,
    /// Nothing remains to end.
    Settled,
    /// The unborn id is still kept for its caller, so the timer has to ask again. `asked_micros` is when that caller first
    /// asked, and absent for a birth that genesis declared.
    Awaited { asked_micros: Option<i64> },
    /// An import from a lost region holds the id, so the timer has to ask again. If the import gives way, this birth's record is
    /// ended then.
    Held,
}

/// What the timer of an import attempt found ([`LifecycleActs::end_unborn_import`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImportEnd {
    /// The images have not certainly ended, so a repeat of the import can still bear the database and publish it.
    Open,
    /// The database is published, or it has ended.
    Settled,
    /// It is born and Control has no record of it. A record of the import can still admit it, so nothing ends it here.
    Unrecorded,
    /// It is born and recorded, and its route was never published, so nobody is served. No repeat of the import can finish it.
    Unpublished,
    /// This call fenced its unborn id and ordered its disposal.
    Unborn,
}

fn terminal_unsettled(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, format!("{db}: no terminal seal is recorded; retry"))
}

fn terminal_outcome(db: Db, end_version: u64, decision: &TerminalDecision) -> Result<(u64, LifecycleOutcome)> {
    let tag = match decision {
        TerminalDecision::Sealed { .. } => terminal_step::TerminalDecisionTag::Sealed,
        TerminalDecision::Split { .. } => terminal_step::TerminalDecisionTag::Split,
        TerminalDecision::Dropped { .. } | TerminalDecision::Lost { .. } => terminal_step::TerminalDecisionTag::DroppedOrLost,
    };
    match (terminal_step::terminal_outcome_kind(tag), decision) {
        (terminal_step::TerminalOutcomeKind::Sealed, TerminalDecision::Sealed { successor, end_position, .. }) => {
            Ok((*end_position, LifecycleOutcome::TerminalSealed {
                database: db,
                successor: *successor,
                end_position: *end_position,
                end_version,
            }))
        }
        (terminal_step::TerminalOutcomeKind::Split, TerminalDecision::Split { children, end_position, .. }) => {
            Ok((*end_position, LifecycleOutcome::TerminalSplit {
                database: db,
                children: children.iter().map(|(id, digest)| (Db(*id), *digest)).collect(),
                end_position: *end_position,
                end_version,
            }))
        }
        _ => Err(over(db, decision)),
    }
}

/// The decision that `evidence` asks for, over a head that recorded `end_position`.
fn asked_decision(evidence: &TerminalSealEvidenceRecord, evidence_digest: [u8; 32], end_position: u64) -> TerminalDecision {
    if terminal_step::asked_decision_is_split(evidence.is_split()) {
        TerminalDecision::Split {
            children: evidence.split_children.iter().map(|(child, digest)| (child.0, *digest)).collect(),
            end_position,
            evidence_digest,
        }
    } else {
        TerminalDecision::Sealed {
            successor: evidence.successor,
            capture_digest: evidence.capture_digest,
            end_position,
            evidence_digest,
        }
    }
}

/// A terminal seal requires an unsuspended database.
fn require_terminal_standing(standing: &Standing, decision: &TerminalDecision, pool: &Pool, cell: &Cell) -> Result<()> {
    standing.step(StandingEvent::End(decision.clone())).map_err(|refusal| refusal.into_anomaly())?;
    if let Standing::Live {
        service: Service::Suspending { identity, cut, .. } | Service::Suspended { identity, fence: cut, .. }, ..
    } = standing {
        return Err(identity.refusal(cut, pool, cell));
    }
    Ok(())
}

fn loss_outcome(pool: &Pool, database: Db, successor: Db, end_position: u64, born: super::Born) -> LifecycleOutcome {
    let cut = born.loss_cut.as_ref().and_then(|record| record.surviving).map(|surviving| rtdb_cell_registers::records::LossCut {
        version: surviving.position, time_micros: surviving.time_micros,
    });
    LifecycleOutcome::Lost {
        database, successor, writer_epoch: born.writer_epoch, pool: pool.clone(), end_position,
        birth_bytes: born.birth_bytes, cut, undone: None, cause: None,
    }
}

/// What the `standing` of `db`, read at `version`, says to a call that declares its loss.
fn found_lost(db: Db, version: u64, standing: &Standing) -> loss_run::Found<Anomaly> {
    match standing {
        Standing::Ended(TerminalDecision::Lost { successor, end_position }) =>
            loss_run::Found::Lost { version, end: *end_position, named: successor.as_u128() },
        Standing::Ended(decision) => loss_run::Found::Ended(over(db, decision)),
        Standing::Live { .. } => loss_run::Found::Open { version },
    }
}

/// The name passes from the lost database `db` to its born `successor`.
fn succession_records(name: &DatabaseName, db: Db, successor: Db, born: &super::Born) -> Vec<PostSealRecord> {
    vec![PostSealRecord::Name(NameWrite::Succeed { name: name.clone(), lost: db, successor, loss_cut: born.loss_cut.clone() })]
}

fn loss_seal_pending(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_BUSY, format!("The loss that {db} was born to succeed can still be sealed; retry unbound cleanup"))
}

/// Whether a read of a prepared fork's head says that the fork is on its way to its pool, there already, or ended there.
/// A fork leaves by its attach, which publishes no move, so the pool that it left answers not-held once its route stands.
pub(super) fn left_this_pool(error: &Anomaly) -> bool {
    terminal_step::left_this_pool_error(
        error.is_gone(),
        error.is_not_here(),
        error.moved_to().is_some(),
        [rtdb_log::errors::MOVING, rtdb_cell_registers::errors::MOVE_IN_FLIGHT].contains(&error.code),
    )
}

impl LifecycleActs {
    /// Drop: seals `End{Dropped}`, bracketed by the standing ⊔ dropped cover and the dropped exact
    /// report, and records the drop evidence and `Dropped` name after the seal. A quarantined
    /// database is dropped only in [`DropScope::Quarantined`]. `lost` is the operator's evidence of lost keepers, which is
    /// read only when a stamp hides the head and nobody can finish it. A Resume that its caller left is finished first,
    /// or withdrawn if it cannot be finished.
    pub async fn drop_database(
        &self, db: Db, name: &DatabaseName, record: DropRecord, scope: DropScope, lost: Option<LossEvidence>,
    ) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let order = &DropOrder { name, record, scope, lost };
        let tenancy = &tenancy;
        let port = |act| async move {
            Ok::<_, Infallible>(self.drop_act(db, tenancy, order, act).await.unwrap_or_else(drop_run::Told::Failed))
        };
        let Ok(end) = drive(drop_run::begin(), port).await;
        end.map_err(|unfinished| match unfinished {
            drop_run::Unfinished::Unobserved => quarantined(db),
            drop_run::Unfinished::Unsettled => crate::lifecycle::pool_heads::seal_unsettled(db),
            drop_run::Unfinished::Failed(error) => error,
        })
    }

    /// Carries out one act of the Drop of `db` that `order` asks for. An error says nothing of whether a write landed.
    async fn drop_act(
        &self, db: Db, tenancy: &Tenancy, order: &DropOrder<'_>,
        act: drop_run::Act<DropBase, Box<DropDue>, Box<SealPlan<SealOp>>, Anomaly>,
    ) -> Result<drop_run::Told<DropBase, Box<DropDue>, Box<SealPlan<SealOp>>, LifecycleOutcome, Anomaly>> {
        use drop_run::{Act, Found, Told};
        use terminal_w31_step::DropFound;
        let DropOrder { name, record, scope, lost } = order;
        Ok(match act {
            Act::Settle => {
                self.settle_or_withdraw(db, tenancy, None).await?;
                Told::Settled
            }
            // The Drop ends the parked head under the restore only once it is proven that nobody can finish it. A read that
            // fails proves nothing.
            Act::Prove { unfinished } => {
                let damaged = FailedRead::of(&unfinished).is_final().then(|| unfinished.code.name.to_owned());
                let abandoned = record.counters.abandoned;
                let base = self.heads.base_under_lost_restore(db, lost.as_ref(), abandoned, damaged.as_deref()).await;
                match base {
                    Ok(Some((version, lsn, standing))) => Told::Proved((version, lsn, standing, damaged)),
                    Ok(None) => return Err(unfinished),
                    Err(refused) if terminal_w31_step::refuses_evidence(
                        refused.code == rtdb_cell_registers::errors::LOSS_EVIDENCE,
                        refused.code == rtdb_cell_registers::errors::LOSS_REFUTED,
                    ) => return Err(refused),
                    Err(unproven) => {
                        let mut refused = unfinished.with_context("unproven", unproven.code.name.into());
                        // It names the statement that ends the database where nobody can repair what was not read.
                        if let Some(why) = unproven.message {
                            refused.message = Some(format!("{}. {why}", refused.message.unwrap_or_default()));
                        }
                        return Err(refused);
                    }
                }
            }
            Act::Read => {
                let (version, lsn, standing) = self.heads.read_standing(db).await?;
                Told::Read((version, lsn, standing, None))
            }
            Act::Derive { base: (version, lsn, current, damaged), .. } => {
                let dropped = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
                let found = match terminal_w31_step::drop_found(
                    matches!(&current, Standing::Ended(TerminalDecision::Dropped { .. })),
                    current.is_ended(),
                    *scope == DropScope::observed(version, &current),
                ) {
                    DropFound::Dropped => Found::Dropped,
                    DropFound::Over => Found::Over,
                    DropFound::Open { observed } => Found::Open { observed },
                };
                Told::Derived { found, due: Box::new(DropDue { version, lsn, current, damaged, dropped }) }
            }
            // The position that was read is the end that the Drop decided.
            Act::Finish(due) => {
                let DropDue { version, current, dropped, .. } = *due;
                let Standing::Ended(TerminalDecision::Dropped { end_position }) = current else {
                    return Err(terminal_unsettled(db));
                };
                let evidence = self.heads.selected_drop(db, version).await?;
                if !terminal_step::quarantined_drop_scope_matches(
                    matches!(scope, DropScope::Quarantined { .. }),
                    matches!(&evidence, DropEvidence::Named { scope: selected, .. } if selected == scope),
                ) {
                    return Err(Anomaly::ended());
                }
                let outcome = Self::drop_outcome(db, name, &evidence, end_position)?;
                self.finish_standing_seal_locked(tenancy, version, end_position, &dropped, super::drop_projections(db, evidence)).await?;
                Told::Finished(outcome)
            }
            Act::Check { under_restore, due } => {
                let DropDue { version, lsn, current, damaged, dropped } = *due;
                let (record, scope, lost) = (record.clone(), *scope, lost.clone());
                self.require_listed(db, &record.basis).await?;
                self.retain_completed_resume(db, &current).await?;
                current.step(StandingEvent::End(TerminalDecision::Dropped { end_position: lsn }))
                    .map_err(|refusal| refusal.into_anomaly())?;
                let standing = self.heads.derive(db, self.standing_disposition(db)).await?;
                let evidence = DropEvidence::Named { name: (*name).clone(), record, scope };
                Told::Checked(Box::new(SealPlan::for_drop(
                    &standing,
                    dropped,
                    if under_restore {
                        SealOp::DropUnderRestore { expected_version: version, evidence, lost, damaged }
                    } else {
                        SealOp::Drop { expected_version: version, standing: current, evidence }
                    },
                    next_u64(version, || rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted))?,
                )))
            }
            Act::Seal(plan) => match self.execute_seal_plan_locked(db, tenancy, *plan, Vec::new()).await? {
                SealOutcome::Sealed { version, lsn, .. } =>
                    Told::Sealed(Self::drop_outcome(db, name, &self.heads.selected_drop(db, version).await?, lsn)?),
                SealOutcome::Equivocated(_) => return Err(quarantined_during("drop")),
            },
        })
    }

    /// Refuses the drop of `db` unless it is the database that the owner of the holds listed, or continues it. A database
    /// continues another one only if the signed birth of each successor, from the last back to the listed one, says that it
    /// succeeds the declared loss of the one before it. A birth that cannot be read shows nothing.
    ///
    /// The owner learned the successor from an answer. A wrong answer would end the database of somebody else under a decision
    /// that never looked at its holds. RTDB's records of the names come from the same source as that answer, so they decide
    /// nothing here.
    async fn require_listed(&self, db: Db, basis: &rtdb_cell_registers::records::DropBasis) -> Result<()> {
        use rtdb_cell_registers::records::DropBasis;
        use rtdb_history::disposal::{Custody, Operation};
        use terminal_step::{DropProof, DropRoute};

        let evidence = match basis {
            DropBasis::Unbound => DropProof::Unbound {
                managed: self.records.named(&self.cell, db).await?.map(|birth| birth.value.custody == Custody::Managed),
            },
            DropBasis::Family { root, statement } => {
                statement.require_dropped(*root)?;
                let custody = self.records.custody(&self.cell, db).await?;
                if custody.admits(Operation::Drop, statement.evidence()) { return Ok(()); }
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::DROP_STATEMENT,
                    format!("{db} requires its custodian's statement, and the drop of {root} carries none that covers it")));
            }
            DropBasis::Ordered(statement) => {
                statement.require_dropped(db)?;
                let custody = self.records.custody(&self.cell, db).await?;
                DropProof::Ordered { listed: statement.listed, admitted: custody.admits(Operation::Drop, statement.evidence()) }
            }
        };
        let listed = match terminal_step::drop_route(evidence) {
            DropRoute::Refuse => return Err(Anomaly::from_code(rtdb_cell_registers::errors::DROP_STATEMENT,
                format!("{db} requires its custodian's statement before drop"))),
            DropRoute::Unbound => return Ok(()),
            DropRoute::Trace(listed) => listed,
        };
        let (mut at, mut line) = (db, std::collections::BTreeSet::from([db]));
        while at != listed {
            let signed = self.heads.signed_predecessor(at).await?.map(|lost| (lost, line.insert(lost)));
            at = terminal_step::next_link(signed).ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::DROP_STATEMENT,
                format!("The statement was made for {listed}, and no signed birth shows that {db} continues it")))?;
        }
        Ok(())
    }

    fn drop_outcome(db: Db, name: &DatabaseName, evidence: &DropEvidence, end_position: u64) -> Result<LifecycleOutcome> {
        let is_named = matches!(evidence, DropEvidence::Named { .. });
        let same_name = matches!(evidence, DropEvidence::Named { name: original, .. } if original == name);
        if !terminal_step::drop_outcome_valid(is_named, same_name) {
            return Err(Anomaly::ended());
        }
        let DropEvidence::Named { record, .. } = evidence else { return Err(Anomaly::ended()); };
        Ok(LifecycleOutcome::Dropped { database: db, end_position, record: record.clone() })
    }

    /// Verifies the terminal seal and stages its evidence at the exact head version its End compares. A restore that another
    /// caller left pending is ended first. When its record was committed, the head moved, and a seal of the undone cut is
    /// refused.
    ///
    /// A database that no writer has opened yet is seated once, as for a suspension. Its birth record moves the head past the
    /// inherited cut, so an order at that cut is refused with the head that stands, and a new order at that head can end it.
    pub async fn seal_terminal(&self, db: Db, evidence: TerminalSealEvidenceRecord) -> Result<LifecycleOutcome> {
        self.settle_hidden_restore(db).await?;
        let (version, lsn, current) = self.heads.read_standing(db).await?;
        let evidence_digest = evidence.digest();
        if let Standing::Ended(decision) = &current {
            return self.finish_terminal_winner(db, version, decision, evidence_digest).await;
        }
        evidence.validate_split()?;
        let mut decision = asked_decision(&evidence, evidence_digest, lsn);
        self.retain_completed_resume(db, &current).await?;
        require_terminal_standing(&current, &decision, &self.pool, &self.cell)?;
        let predecessor = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            let opened = self.sign_birth(db, &tenancy, version).await?;
            let prepared = self.heads.prepare_terminal_seal(db, opened, &evidence).await;
            if terminal_step::release_signer(prepared.is_err(), opened != version) { self.give_up_signer(db, &tenancy).await; }
            prepared?
        };
        if predecessor != version {
            let (parked_version, parked_at, parked_standing) = self.heads.read_standing(db).await?;
            if parked_version != predecessor {
                return self.settle_terminal_seal(db, evidence_digest).await;
            }
            decision = asked_decision(&evidence, evidence_digest, parked_at);
            require_terminal_standing(&parked_standing, &decision, &self.pool, &self.cell)?;
        }
        self.record_terminal_evidence(db, predecessor, evidence, evidence_digest, &decision).await
    }

    /// Writes the evidence of the terminal seal over `predecessor` once, and then seals its `decision`.
    async fn record_terminal_evidence(
        &self, db: Db, predecessor: u64, mut evidence: TerminalSealEvidenceRecord, evidence_digest: [u8; 32],
        decision: &TerminalDecision,
    ) -> Result<LifecycleOutcome> {
        evidence.sealed_batch = self.heads.terminal_cut_seal(db, &evidence).await?;
        if terminal_step::arm_retention(evidence.retain_for, evidence.retain_until_micros.is_some()) {
            let upper = self.heads.fork_time(rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT).await?.hi_micros();
            let duration = Duration::from_secs(evidence.retain_for);
            let overflow = || Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_RETENTION, "Terminal retention hold overflows timestamp range");
            if !terminal_step::retention_fits(duration.as_micros()) { return Err(overflow()); }
            let until = rtdb_domain::lapse::arm(Timestamp(upper), duration).ok_or_else(overflow)?;
            evidence.retain_until_micros = Some(until.0);
        }
        let key = self.records.terminal_evidence_key(&self.cell, db, predecessor)?;
        if let CasOutcome::Conflict = self.records.terminal_evidence().create(&key, &evidence).await? {
            let recorded = self.records.terminal_evidence().read(&key).await?.map(|tagged| tagged.value);
            match recorded {
                Some(recorded) if recorded.digest() == evidence_digest => {}
                Some(_) => return self.settle_terminal_evidence_conflict(db, predecessor, evidence_digest).await,
                None => return self.settle_terminal_seal(db, evidence_digest).await,
            }
        }
        self.seal_terminal_end(db, predecessor, evidence_digest, decision).await
    }

    /// Seals the End with `decision` over `predecessor`. Where the answer leaves the seal in doubt, the head says what stands.
    async fn seal_terminal_end(
        &self, db: Db, predecessor: u64, evidence_digest: [u8; 32], decision: &TerminalDecision,
    ) -> Result<LifecycleOutcome> {
        let standing = self.heads.derive(db, self.standing_disposition(db)).await?;
        let after = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
        let plan = SealPlan::bracketed(
            &standing,
            after,
            SealOp::End { expected_version: predecessor, decision: decision.clone() },
            predecessor + 1,
        );
        match self.execute_seal_plan(db, plan, Vec::new()).await {
            Ok(SealOutcome::Sealed { version, .. }) => terminal_outcome(db, version, decision).map(|(_, outcome)| outcome),
            Ok(SealOutcome::Equivocated(_)) => Err(quarantined_during("terminal seal")),
            Err(error) if terminal_w31_step::asks_the_head(
                error.is_gone(),
                error.code == rtdb_log::errors::HEAD_MOVED,
                error.code == rtdb_log::errors::LOG_UNKNOWN,
                error.code == STANDING_STATE,
            ) => {
                self.settle_terminal_seal(db, evidence_digest).await
            }
            Err(error) => Err(error),
        }
    }

    async fn settle_terminal_seal(&self, db: Db, evidence_digest: [u8; 32]) -> Result<LifecycleOutcome> {
        let (version, _, standing) = self.heads.read_standing(db).await?;
        match standing {
            Standing::Ended(decision) => self.finish_terminal_winner(db, version, &decision, evidence_digest).await,
            Standing::Live { .. } => Err(terminal_unsettled(db)),
        }
    }

    async fn settle_terminal_evidence_conflict(
        &self, db: Db, predecessor: u64, evidence_digest: [u8; 32],
    ) -> Result<LifecycleOutcome> {
        let (version, _, standing) = self.heads.read_standing(db).await?;
        match standing {
            Standing::Live { .. } if version == predecessor => Err(Anomaly::from_code(
                rtdb_log::errors::LOG_BUSY, format!("{db}: another terminal seal is prepared at head {predecessor}; retry"),
            ).with_context("predecessor", predecessor.into())),
            Standing::Live { .. } => Err(terminal_unsettled(db)),
            Standing::Ended(decision) => self.finish_terminal_winner(db, version, &decision, evidence_digest).await,
        }
    }

    async fn finish_terminal_winner(&self, db: Db, version: u64, decision: &TerminalDecision, requested_digest: [u8; 32]) -> Result<LifecycleOutcome> {
        let (is_sealed_or_split, digest_eq) = match decision {
            TerminalDecision::Sealed { evidence_digest, .. } | TerminalDecision::Split { evidence_digest, .. } => {
                (true, *evidence_digest == requested_digest)
            }
            TerminalDecision::Dropped { .. } | TerminalDecision::Lost { .. } => (false, true),
        };
        if !terminal_step::terminal_winner_digest_matches(is_sealed_or_split, digest_eq) {
            return Err(over(db, decision));
        }
        let (end_position, outcome) = terminal_outcome(db, version, decision)?;
        let after = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
        self.finish_standing_seal(db, version, end_position, &after, Vec::new()).await?;
        Ok(outcome)
    }

    fn map_loss_unfinished(db: Db, expected_version: u64, unfinished: loss_run::Unfinished<Anomaly>) -> Anomaly {
        match unfinished {
            loss_run::Unfinished::Superseded { found } => crate::decide::loss_superseded(db, expected_version, found),
            loss_run::Unfinished::Decided => crate::decide::loss_decided(db),
            loss_run::Unfinished::Unsettled => crate::lifecycle::pool_heads::seal_unsettled(db),
            loss_run::Unfinished::Over(error) | loss_run::Unfinished::Failed(error) => error,
        }
    }

    /// Declared loss: judges the evidence against the hot segment, births the successor from the lost database's newest
    /// durable root, then seals `Ended{Lost{successor}}`; `name` passes from the lost database to the successor after the seal.
    /// Logkeeper waits out the lost writer's head lease inside the seal, and that is the only wait of the act.
    ///
    /// The caller recorded `successor` and `expected_version`, the version of the lost head, under the operator's retry key,
    /// and calls with the same ones each time. A call that finds the loss sealed answers it. Any other call runs the
    /// whole seal, with its wait: nothing durable proves an earlier one. The seal replaces `expected_version` alone, so of all the calls
    /// for one version one seal lands.
    ///
    /// Only an `Open` head is ever lost, and a pending restore stands on a parked one, so a successor never starts from a
    /// restore: one that is still pending is ended before the loss is judged, or given up when its own segment is the lost one.
    #[allow(clippy::too_many_arguments)]
    pub async fn declare_lost(
        &self,
        db: Db,
        name: &DatabaseName,
        successor: (DatabaseName, Db),
        expected_version: u64,
        window: Duration,
        evidence: LossEvidence,
        stated: rtdb_cell_registers::records::LossStated,
        custody_edep: Option<u64>,
    ) -> Result<LifecycleOutcome> {
        let (successor_name, successor) = successor;
        let (version, lsn, current) = self.loss_standing(db, name, &evidence).await?;
        let found = found_lost(db, version, &current);
        let declaration = &Declaration {
            name, successor_name, successor, window, evidence, stated, custody_edep, end_position: lsn, current,
        };
        let port = |act| async move {
            match self.loss_act(db, declaration, act).await {
                Ok(told) => Ok::<_, Infallible>(told),
                Err(why) => {
                    let unsealed = terminal_step::loss_failure_is_unsealed(
                        why.has_detail(public::LOSS_REFUTED),
                        why.code == rtdb_cell_registers::errors::LOSS_DURABLE,
                        why.code == rtdb_log::errors::HEAD_MOVED,
                    );
                    Ok(loss_run::Told::Failed { why, unsealed })
                }
            }
        };
        let Ok(end) = drive(loss_run::begin(expected_version, successor.0.as_u128(), found), port).await;
        end.map_err(|unfinished| Self::map_loss_unfinished(db, expected_version, unfinished))
    }

    /// Carries out one act of the loss of `db` that `declaration` states. An error says nothing of whether a write landed.
    async fn loss_act(
        &self, db: Db, declaration: &Declaration<'_>, act: loss_run::Act<LossChecked, LossBorn>,
    ) -> Result<loss_run::Told<LossChecked, LossBorn, LifecycleOutcome, Anomaly>> {
        use loss_run::{Act, Told};
        let Declaration { name, successor_name, successor, window, evidence, stated, custody_edep, end_position, current } = declaration;
        let (successor, window, custody_edep, end_position) = (*successor, *window, *custody_edep, *end_position);
        Ok(match act {
            Act::Finish { version, end, .. } => {
                let order = self.finish_sealed_loss(db, version, end).await?;
                let same_order = declaration.is_of(&order);
                Told::Finished { same_order, outcome: loss_outcome(&self.pool, db, order.successor, end, order.born) }
            }
            Act::Check { over } => {
                let after = self.heads.derive(db, Disposition::Ended(EndDisposition::Moved)).await?;
                let decision = TerminalDecision::Lost { successor: successor.0, end_position };
                current.step(StandingEvent::End(decision)).map_err(|refusal| refusal.into_anomaly())?;
                let source = self.records.require_rebuildable(&self.cell, db).await?;
                self.retain_completed_resume(db, current).await?;
                self.heads.admit_loss(db, over, successor, evidence).await?;
                Told::Checked(LossChecked { after, source })
            }
            Act::Birth { over, checked: LossChecked { after, source }, .. } => {
                let origin = self.records.named(&self.cell, db).await?.ok_or_else(|| birth_conflict(db))?.value;
                let (terms, seed) = self.records.birth_terms(&self.cell, db).await?;
                let named = NamedRecord {
                    succeeds: Some(db),
                    succeeds_at: Some(over),
                    ordering: origin.ordering, custody: origin.custody,
                    birth_access: Some(self.inherited_tenant_access(db).await?),
                    audience_seed: Some(seed),
                    ..NamedRecord::new(successor_name.as_str(), terms.statement)
                };
                // A successor whose loss is refused is given up. Its birth declares nothing lost.
                let born = crate::lifecycle::aside(self.execute_birth(successor, BirthPlan::LossSuccessor { lost: source, evidence: evidence.clone(), window, custody_edep }, named, IdClaim::Again)).await?;
                Told::Born(LossBorn { after, born })
            }
            // A declared loss introduces no predecessor dues. Its previous report remains
            // in force until End, so planning the seal needs no read from the lost segment.
            Act::Seal { over, born: LossBorn { after, born }, .. } => {
                let plan = SealPlan::unbracketed(
                    SealOp::DeclareLost {
                        expected_version: over, end_position,
                        order: Box::new(LossOrder {
                            name: (*name).clone(), successor_name: successor_name.clone(), successor, window, custody_edep,
                            evidence: evidence.clone(), stated: stated.clone(), born: born.clone(),
                        }),
                    },
                    after,
                    next_u64(over, || rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted))?,
                );
                match self.execute_seal_plan(db, plan, succession_records(name, db, successor, &born)).await? {
                    SealOutcome::Sealed { lsn, .. } => {
                        // The End landed, so no failure from here on may say that it did not.
                        self.publish_standing(successor, None).await.map_err(|why| Anomaly::from_code(
                            rtdb_cell_registers::errors::ACT_OUTCOME,
                            format!("{db} was declared lost, and its successor is not published yet ({}); retry", why.code.name),
                        ))?;
                        Told::Sealed(loss_outcome(&self.pool, db, successor, lsn, born))
                    }
                    SealOutcome::Equivocated(_) => return Err(quarantined_during("declared loss")),
                }
            }
            Act::Read => {
                let (version, _, standing) = self.heads.read_standing(db).await?;
                Told::Stands(found_lost(db, version, &standing))
            }
            Act::GiveUp => {
                let _ = crate::lifecycle::aside(self.end_unbound(successor)).await;
                Told::GivenUp
            }
        })
    }

    /// The standing a declared loss is judged over. Only a head that a pending restore hides costs the call the database's
    /// turn, because a wake that waits for lost keepers can hold it for long.
    ///
    /// A restore whose own segment is lost cannot be ended by its keepers. The evidence can name that segment, and the
    /// declaration then gives the restore up and declares nothing: the parked database under it is complete.
    async fn loss_standing(&self, db: Db, name: &DatabaseName, evidence: &LossEvidence) -> Result<(u64, u64, Standing)> {
        match self.heads.read_standing(db).await {
            Err(error) if error.code == rtdb_log::errors::REFUSED_BUSY => {
                let tenancy = self.residency.tenancy(db);
                let _turn = tenancy.lock_turn().await;
                if let Err(unsettled) = self.heads.settle_standing_restore(db).await {
                    return Err(match self.heads.give_up_lost_restore(db, evidence).await? {
                        true => crate::decide::restore_given_up(name.as_str(), db),
                        false => unsettled,
                    });
                }
                self.heads.read_standing(db).await
            }
            read => read,
        }
    }

    /// Completes what a call left out that stopped after it had sealed the loss of `db` at `version`. The End selects the
    /// whole order, so any later caller can do it: the name passes to the sealed successor, whoever asks.
    async fn finish_sealed_loss(&self, db: Db, version: u64, end_position: u64) -> Result<LossOrder> {
        let mut order = self.heads.selected_loss(db, version).await?;
        // The call that sealed the loss can have stopped before it asked.
        self.heads.arm_lost_collection(db).await?;
        if order.born.loss_cut.is_none() {
            let surviving = self.heads.surviving_cut(order.successor).await?;
            order.born.loss_cut = Some(rtdb_cell_registers::records::LossRecord::decided(order.successor, surviving));
        }
        let after = self.heads.derive(db, Disposition::Ended(EndDisposition::Moved)).await?;
        let records = succession_records(&order.name, db, order.successor, &order.born);
        self.finish_standing_seal(db, version, end_position, &after, records).await?;
        self.publish_standing(order.successor, None).await?;
        Ok(order)
    }

    /// Whether the loss of `lost` that `successor` continues is accepted and its records can still be completed.
    async fn owes_loss_finish(&self, lost: Db, successor: Db, seals_at: Option<u64>) -> Result<bool> {
        let accepted = self.heads.loss_successor_status(lost, successor, seals_at).await? == super::LossSuccessorStatus::Accepted;
        let recorded = accepted && self.records.named(&self.cell, lost).await?.is_some();
        Ok(terminal_w29_step::owes_loss_finish(accepted, recorded))
    }

    /// Completes the loss that `successor` was born to continue, once its seal stands. The successor's own unbound timer
    /// comes here, so a loss whose caller never returns is finished without one.
    async fn finish_loss_into(&self, successor: Db) -> Result<()> {
        let Some(named) = self.records.named(&self.cell, successor).await? else { return Ok(()) };
        let Some(lost) = named.value.succeeds else { return Ok(()) };
        if !self.owes_loss_finish(lost, successor, named.value.succeeds_at).await? { return Ok(()); }
        let Some(view) = self.heads.head_view(lost).await? else { return Ok(()) };
        if let Standing::Ended(TerminalDecision::Lost { end_position, .. }) = view.standing {
            match self.finish_sealed_loss(lost, view.version, end_position).await {
                Err(unread) if unread.code == rtdb_cell_registers::errors::TERMINAL_EVIDENCE_DAMAGED =>
                    self.finish_unread_loss(lost, successor, view.version, end_position).await?,
                finished => drop(finished?),
            }
        }
        Ok(())
    }

    /// [`Self::finish_sealed_loss`] where the record of the order is damaged. The head names the successor, the birth record of
    /// `lost` its name, and the successor's birth root the shared cut, so the name passes without the order. A caller of the
    /// loss is still refused, because nobody can compare what it asks with what was sealed.
    async fn finish_unread_loss(&self, lost: Db, successor: Db, version: u64, end_position: u64) -> Result<()> {
        self.heads.arm_lost_collection(lost).await?;
        let records = match self.records.named(&self.cell, lost).await?.and_then(|named| named.value.name) {
            Some(name) => {
                let cut = rtdb_cell_registers::records::LossRecord::decided(successor, self.heads.surviving_cut(successor).await?);
                vec![PostSealRecord::Name(NameWrite::Succeed {
                    name: DatabaseName::parse(&name)?, lost, successor, loss_cut: Some(cut),
                })]
            }
            None => Vec::new(),
        };
        let after = self.heads.derive(lost, Disposition::Ended(EndDisposition::Moved)).await?;
        self.finish_standing_seal(lost, version, end_position, &after, records).await?;
        self.publish_standing(successor, None).await
    }

    /// Accepts the history bounded by the held batch `seal` of a quarantined database and clears
    /// its quarantine (Pass C §3.4, T40). Under the turn: the quarantine evidence `Standing`
    /// references must record `seal` as its held batch; the keepers' recovery must reseal that
    /// batch through its last position, which `Standing` then records as verified; the held
    /// batch's exact successor is installed by a direct roll continuing it; only then does the
    /// plan clear the quarantine, and a wake seats the writer onward from the successor. A
    /// database no longer quarantined answers cleared, so a retry replays the clearance.
    pub async fn clear_quarantine(&self, db: Db, seal: &[u8]) -> Result<LifecycleOutcome> {
        let cleared = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.clear_quarantine_locked(db, &tenancy, seal).await
        };

        cleared
    }

    fn map_clear_end(db: Db, end: std::result::Result<(), Unfinished<Anomaly>>) -> Result<LifecycleOutcome> {
        match end {
            Ok(()) => Ok(LifecycleOutcome::QuarantineCleared { database: db }),
            Err(Unfinished::Moved) => Err(Anomaly::from_code(
                rtdb_log::errors::HEAD_MOVED, format!("{db}'s head changed during quarantine clearance"),
            )),
            Err(Unfinished::Unsettled) => Err(crate::lifecycle::pool_heads::seal_unsettled(db)),
            Err(Unfinished::Failed(error)) => Err(error),
        }
    }

    async fn clear_quarantine_locked(&self, db: Db, tenancy: &Tenancy, seal: &[u8]) -> Result<LifecycleOutcome> {
        let (version, _, current) = self.heads.read_standing(db).await?;
        let quarantine = match &current {
            Standing::Live { quarantine: Some(quarantine), .. } => *quarantine,
            Standing::Live { quarantine: None, .. } => {
                self.seat_after_clearance(db, tenancy, &current).await?;
                return Ok(LifecycleOutcome::QuarantineCleared { database: db });
            }
            Standing::Ended(decision) => return Err(over(db, decision)),
        };
        let evidence = self.records.read_quarantine_evidence(&self.cell, db, &quarantine.evidence_digest).await?;
        if !terminal_step::quarantine_evidence_matches(evidence.held.is_some(), evidence.held.as_deref() == Some(seal)) {
            return Err(quarantined(db));
        }
        let clearance = &Clearance { evidence, current };
        let port = |act| async move {
            match self.clear_act(db, tenancy, seal, clearance, act).await {
                Ok(told) => Ok::<_, Infallible>(told),
                Err(error) => Ok(Told::Failed(error)),
            }
        };
        let Ok(end) = drive(clear_run::begin(version), port).await;
        Self::map_clear_end(db, end)
    }

    async fn clear_quarantine_seal(
        &self, db: Db, tenancy: &Tenancy, verified: Standing, over: u64,
    ) -> Result<Told<Anomaly>> {
        let next_standing = verified.step(StandingEvent::ClearQuarantine).map_err(|refusal| refusal.into_anomaly())?;
        let suspended = next_standing.is_suspended();
        let exact = self.heads.derive(db, self.standing_disposition(db)).await?;
        let clearance = next_u64(over, || rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted))?;
        let plan = SealPlan::unbracketed(SealOp::CommitStanding { expected_version: over, next_standing }, exact, clearance);
        if let SealOutcome::Equivocated(_) = self.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await? {
            return Err(quarantined_during("quarantine clearance"));
        }
        // A suspended database holds no idle seat, so its clearance ends here and its Resume seats the writer.
        Ok(Told::Cleared { suspended })
    }

    /// Carries out one act of the clearance of the incident that `clearance` read. An error says nothing of whether a write
    /// landed.
    async fn clear_act(
        &self, db: Db, tenancy: &Tenancy, seal: &[u8], clearance: &Clearance, act: Act,
    ) -> Result<Told<Anomaly>> {
        let Clearance { evidence, current } = clearance;
        let verified = |through| current.step(StandingEvent::VerifyQuarantine { verified_through: through })
            .map_err(|refusal| refusal.into_anomaly());
        Ok(match act {
            Act::Bound { .. } => {
                let through = self.heads.verify_quarantine_bound(db, evidence, seal).await?;
                Told::Bounded { through, recorded: verified(through)? == *current }
            }
            Act::Verify { over, through } => {
                let op = SealOp::CommitStanding { expected_version: over, next_standing: verified(through)? };
                match self.heads.apply_seal(db, op).await? {
                    SealOutcome::Sealed { version, .. } => Told::Verified { version },
                    SealOutcome::Equivocated(_) => return Err(quarantined_during("quarantine verification")),
                }
            }
            Act::Install { over, .. } => {
                Told::Installed { version: self.heads.install_quarantine_successor(db, evidence, seal, over).await? }
            }
            Act::Confirm { through, .. } => {
                let (version, _, installed) = self.heads.read_standing(db).await?;
                Told::Read { version, same: installed == verified(through)? }
            }
            Act::Clear { over, through } => self.clear_quarantine_seal(db, tenancy, verified(through)?, over).await?,
            Act::Wake => {
                self.wake_cleared(db, tenancy).await?;
                Told::Woken
            }
        })
    }

    /// Seats the writer that an earlier clearance did not get to. Only a head whose own epoch is retired shows that: a Resume
    /// had seated the quarantined writer, and until another one is seated no epoch is in force that a caller could name.
    async fn seat_after_clearance(&self, db: Db, tenancy: &Tenancy, cleared: &Standing) -> Result<()> {
        let Standing::Live { service: Service::Serving { retired_through, .. }, .. } = cleared else { return Ok(()) };
        let Some(view) = self.heads.head_view(db).await? else { return Ok(()) };
        if terminal_step::seat_after_clearance_needed(true, view.standing == *cleared, view.writer_epoch, *retired_through) {
            self.wake_cleared(db, tenancy).await?;
        }
        Ok(())
    }

    /// Wakes a database whose quarantine is cleared. Its due is armed first, so the pool seats the writer if this wake fails or
    /// its caller leaves. A caller that only reads wakes nothing itself.
    async fn wake_cleared(&self, db: Db, tenancy: &Tenancy) -> Result<()> {
        self.due_reporter.arm_hold_takeover(db.0, db.0).await?;
        self.wake_locked(db, tenancy, &super::WakeBasis::Ordinary, SeatKind::Serving, None).await.map(drop)
    }

    /// Ends an unbound database or an expired unattached fork reservation (Pass C §3.3), including an abandoned
    /// admitted birth whose Logkeeper head was never created (fenced via `retire_unborn` before arming `DueKind::Dispose`).
    ///
    /// Never ends a database whose birth was published ([`super::bind_run`]) or whose pool name binds it, a fork reservation
    /// whose disposition has selected `Attaching` / `Attached`, or a declared-loss successor accepted by its lost
    /// predecessor's `Ended{Lost}`. It finishes the records of that loss instead ([`Self::finish_loss_into`]). A create whose
    /// caller chose the id is not ended while that caller can continue it: a born one gets its name here, and an unborn one
    /// keeps its id for a bounded time, while its pool takes births. An id under which nothing was ever recorded is not spent either.
    /// A birth that another pool reserved is left to the timer of that pool.
    pub async fn end_unbound(&self, db: Db) -> Result<UnboundEnd> {
        let ended = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            let ended = self.end_unbound_locked(db, &tenancy).await?;
            let reserved = if ended == UnboundEnd::Settled {
                self.records.import_reservation(&self.cell, db).await?.is_some()
            } else {
                false
            };
            if terminal_step::end_unbound_held_by_import(ended == UnboundEnd::Settled, reserved) {
                UnboundEnd::Held
            } else {
                ended
            }
        };
        // Only after the successor's turn is given back: the loss is finished under the lost database's own.
        if ended == UnboundEnd::Settled { self.finish_loss_into(db).await?; }
        Ok(ended)
    }

    async fn clear_empty_import_reservation(&self, db: Db) -> Result<bool> {
        let Some(held) = self.records.import_reservation(&self.cell, db).await? else { return Ok(true) };
        // An import writes its birth record after its storage, so this record is of another birth. The import lost the id to
        // it and stopped before it gave the route up. Nothing else here is the import's.
        if self.records.named(&self.cell, db).await?.is_some() {
            self.records.release_reserved(&self.cell, db, &held).await?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn read_live_import_stands(&self, db: Db, view: &super::HeadView) -> Result<Stands> {
        if matches!(view.standing, Standing::Ended(_)) {
            return Ok(Stands::Ended);
        }
        if self.records.named(&self.cell, db).await?.is_none() {
            return Ok(Stands::Unrecorded);
        }
        // Read last: an import that publishes meanwhile is not told as unfinished.
        if self.records.birth_reserved(&self.cell, db).await? {
            return Ok(Stands::Unpublished);
        }
        Ok(Stands::Published)
    }

    async fn read_import_stands(&self, db: Db) -> Result<Stands> {
        match self.heads.head_view(db).await {
            Ok(Some(view)) => self.read_live_import_stands(db, &view).await,
            Ok(None) => Ok(Stands::Unborn),
            Err(error) if error.is_gone() => Ok(Stands::Unborn),
            Err(error) => Err(error),
        }
    }

    fn import_watch_tag(w: Watch) -> terminal_step::ImportWatchTag {
        match w {
            Watch::Wait => terminal_step::ImportWatchTag::Wait,
            Watch::Over => terminal_step::ImportWatchTag::Over,
            Watch::Tell => terminal_step::ImportWatchTag::Tell,
            Watch::Fence => terminal_step::ImportWatchTag::Fence,
        }
    }

    async fn retire_unborn_import(&self, db: Db) -> Result<ImportEnd> {
        let retired = matches!(self.heads.retire_abandoned_unborn(db).await?, super::AbandonedUnborn::Retired);
        if terminal_step::import_unborn_retired(retired) {
            self.heads.arm_unborn_disposal(db).await?;
            return Ok(ImportEnd::Unborn);
        }
        // A create won the slot since the head was read. The next review judges what it bore.
        Ok(ImportEnd::Open)
    }

    /// Settles an import from a lost region that recorded its birth, once the images of its family have certainly ended. From
    /// then on every attempt is refused at the keepers' clock, so without a head the database is never born. The head slot
    /// decides that against a create that is still on its way. Its disposal then gives up its place in the family, which
    /// would keep the family's lineage key for good.
    ///
    /// Without `images` the import wrote nothing in storage, and the caller knows that they ended. Only a reservation of the route
    /// can be left then, which would keep the pool for good.
    pub async fn end_unborn_import(&self, db: Db, images: Option<rtdb_reclaim::ImportWindow>) -> Result<ImportEnd> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        if images.is_none() && self.clear_empty_import_reservation(db).await? {
            return Ok(ImportEnd::Settled);
        }
        let now = self.heads.fork_time(rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT).await?;
        let ended = images.is_none_or(|images| images.has_ended(Timestamp(now.lo_micros()), Timestamp(now.hi_micros())));
        let stands = self.read_import_stands(db).await?;
        match terminal_step::import_end_outcome(Self::import_watch_tag(watch(stands, ended)), stands == Stands::Unrecorded) {
            terminal_step::ImportEndOutcome::Open => Ok(ImportEnd::Open),
            terminal_step::ImportEndOutcome::Settled => Ok(ImportEnd::Settled),
            terminal_step::ImportEndOutcome::Unrecorded => Ok(ImportEnd::Unrecorded),
            terminal_step::ImportEndOutcome::Unpublished => Ok(ImportEnd::Unpublished),
            terminal_step::ImportEndOutcome::RetireUnborn => self.retire_unborn_import(db).await,
        }
    }

    /// The fork timer is armed before Named exists. Serialize expiry with Attach and
    /// Discard in the reservation pool even if preparation stopped before writing Named.
    /// An attach that holds its name no longer expires. Every control process finishes one that its client left, from what
    /// the claim records (`ControlPlane::recover_attaches`), so this timer has nothing more to wait for.
    /// It answers whether it ended the fork ([`expire_run`]).
    pub async fn expire_fork(&self, db: Db) -> Result<bool> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.expiry_act(db, act).await.unwrap_or_else(expire_run::Told::Failed))
        };
        let Ok(end) = drive(expire_run::begin(), port).await;
        end.map_err(|why| match why {
            expire_run::Unfinished::Failed(error) => error,
            expire_run::Unfinished::Unsettled => terminal_unsettled(db),
        })
    }

    async fn expiry_act(
        &self, db: Db, act: expire_run::Act<Tagged<ForkDisposition>, (ForkDiscard, ForkDiscardTarget)>,
    ) -> Result<expire_run::Told<Tagged<ForkDisposition>, (ForkDiscard, ForkDiscardTarget), Anomaly>> {
        use expire_run::{Act, Found, Told};
        Ok(match act {
            Act::Take => self.write_expiry(db, None).await?,
            Act::TakeFrom(claim) => self.write_expiry(db, Some(&claim)).await?,
            Act::Look => Told::Found(self.records.fork_disposition(&self.pool, db).await?.map_or(Found::Missing, Self::found_disposition)),
            Act::End => {
                let end = self.end_unbound(db).await?;
                Self::told_timer(db, end == UnboundEnd::Ended, end == UnboundEnd::Held)?
            }
            Act::EndUnplaced => {
                let tenancy = self.residency.tenancy(db);
                let _turn = tenancy.lock_turn().await;
                Self::told_timer(db, self.end_unplaceable_fork_locked(db, &tenancy).await?, false)?
            }
            Act::Discard((order, target)) => {
                self.discard_fork(db, order, target).await?;
                Told::Ended
            }
        })
    }

    fn found_disposition(
        prior: Tagged<ForkDisposition>,
    ) -> expire_run::Found<Tagged<ForkDisposition>, (ForkDiscard, ForkDiscardTarget)> {
        use expire_run::Found;
        match &prior.value {
            ForkDisposition::Claimed { .. } => Found::Claimed(prior),
            ForkDisposition::Attaching { .. } => Found::Attaching,
            ForkDisposition::Expired => Found::Expired,
            ForkDisposition::Discarding { order, target } => Found::Discarding((*order, target.clone())),
            ForkDisposition::Attached { .. } | ForkDisposition::Ended { .. } | ForkDisposition::Discarded { .. } => Found::Over,
        }
    }

    /// What the timer of the fork `db` tells of its try to end it. Where an import holds the id, the timer stays, and ends the
    /// record of the fork once the import gave way.
    fn told_timer(
        db: Db, ended: bool, held: bool,
    ) -> Result<expire_run::Told<Tagged<ForkDisposition>, (ForkDiscard, ForkDiscardTarget), Anomaly>> {
        use terminal_w29_step::TimerEnd;
        match terminal_w29_step::timer_end(ended, held) {
            TimerEnd::Ended => Ok(expire_run::Told::Ended),
            TimerEnd::Stays => Err(Anomaly::from_code(
                rtdb_cell_registers::errors::LIFECYCLE_CONFLICT, format!("An import from a lost region holds {db}; retry"),
            )),
            TimerEnd::Left => Ok(expire_run::Told::Left),
        }
    }

    async fn write_expiry(
        &self, db: Db, over: Option<&Tagged<ForkDisposition>>,
    ) -> Result<expire_run::Told<Tagged<ForkDisposition>, (ForkDiscard, ForkDiscardTarget), Anomaly>> {
        Ok(match self.records.put_fork_disposition(&self.pool, db, over, &ForkDisposition::Expired).await? {
            CasOutcome::Applied(_) => expire_run::Told::Taken,
            CasOutcome::Conflict => expire_run::Told::Moved,
        })
    }

    async fn is_unplaceable_quarantined_fork(&self, db: Db, standing: &Standing) -> Result<bool> {
        let quarantined = standing.is_quarantined();
        let placed_elsewhere = quarantined
            && self.records.birth_pool(&self.cell, db).await?.is_some_and(|placed| placed != self.pool);
        let routed = placed_elsewhere && self.records.read_route(&self.cell, db).await?.is_some();
        Ok(crate::lifecycle::succession::ends_unplaced(quarantined, placed_elsewhere, routed))
    }

    /// Ends a quarantined fork whose attach chose another pool before the fork left this one, and answers whether it has
    /// ended. No Move takes a marked head and no route names the fork, so its attach can never publish it and no
    /// operator can reach its mark. Its owner forks again: the parent holds everything the fork held. The equivocation
    /// evidence stays, under the id of the fork.
    pub(super) async fn end_unplaceable_fork_locked(&self, db: Db, tenancy: &Tenancy) -> Result<bool> {
        let view = match self.heads.head_view(db).await {
            Ok(Some(view)) => view,
            Ok(None) => return Ok(false),
            Err(error) if left_this_pool(&error) => return Ok(false),
            Err(error) => return Err(error),
        };
        if let Standing::Ended(decision) = &view.standing {
            self.finish_unbound_drop_locked(db, &view, decision).await?;
            return Ok(true);
        }
        if !self.is_unplaceable_quarantined_fork(db, &view.standing).await? {
            return Ok(false);
        }
        // The evidence record outlives the fork, but no name leads to it once the fork has ended.
        if let Standing::Live { quarantine: Some(mark), .. } = &view.standing {
            tracing::error!(target: "rtdb::incident", %db, evidence = %rtdb_value::ordered_hex::hex_bytes(&mark.evidence_digest),
                "A fork that a writer equivocation marked before its publication ends by itself; its evidence stays under this digest");
        }
        self.drop_unbound_locked(db, tenancy, view).await?;
        Ok(true)
    }

    fn map_unbound_end(
        db: Db, end: std::result::Result<unbound_run::End<AwaitingCaller>, unbound_run::Unfinished<Anomaly>>,
    ) -> Result<UnboundEnd> {
        use unbound_run::{End, Unfinished};
        match end {
            Ok(End::Ended) => Ok(UnboundEnd::Ended),
            Ok(End::Settled) => Ok(UnboundEnd::Settled),
            Ok(End::Kept(caller)) => Ok(UnboundEnd::Awaited { asked_micros: caller.asked_micros }),
            Err(Unfinished::LossPending) => Err(loss_seal_pending(db)),
            Err(Unfinished::Gone(error) | Unfinished::Failed(error)) => Err(error),
            Err(Unfinished::Moving) => Err(Anomaly::from_code(
                rtdb_log::errors::LOG_BUSY,
                format!("{db}'s head moved between unborn retirement and unbound inspection; retry"),
            )),
            Err(Unfinished::Unsettled) => Err(terminal_unsettled(db)),
        }
    }

    /// Judges the id by [`unbound_run`] and carries out what follows. The caller holds the turn of `db`.
    async fn end_unbound_locked(&self, db: Db, tenancy: &Tenancy) -> Result<UnboundEnd> {
        let port = |act| async move {
            match self.unbound_act(db, tenancy, act).await {
                Ok(told) => Ok::<_, Infallible>(told),
                Err(error) => Ok(unbound_run::Told::Failed(error)),
            }
        };
        let Ok(end) = drive(unbound_run::begin(), port).await;
        Self::map_unbound_end(db, end)
    }

    async fn unbound_act(
        &self, db: Db, tenancy: &Tenancy, act: unbound_run::Act<NamedRecord, (ForkDiscard, ForkDiscardTarget), AwaitingCaller, super::HeadView>,
    ) -> Result<unbound_run::Told<NamedRecord, (ForkDiscard, ForkDiscardTarget), AwaitingCaller, super::HeadView, Anomaly>> {
        use unbound_run::{Act, Found, Told};
        Ok(match act {
            Act::Record => Told::Recorded(self.unbound_owner(db).await?),
            // The attempt can have stopped between the name and the publication, or before it gave the name back.
            Act::Publish(named) => {
                self.publish_standing(db, named.name.as_deref()).await?;
                Told::Published
            }
            Act::Discard((order, target)) => {
                self.discard_under_turn(db, order, &target).await?;
                Told::Discarded
            }
            Act::Arm => {
                self.heads.arm_unborn_disposal(db).await?;
                Told::Armed
            }
            Act::Loss(named) => {
                let loss = self.loss_onto(db, named.as_ref()).await?;
                Told::Loss(named, loss)
            }
            Act::Caller(named) => Told::Caller(self.awaiting_caller(db, &named).await?),
            Act::Head => Told::Head(match self.heads.head_view(db).await {
                Ok(None) => Found::Unborn,
                Ok(Some(view)) if matches!(view.standing, Standing::Ended(_)) => Found::Ended(view),
                Ok(Some(view)) if view.standing.is_unbound() => Found::Unpublished(view),
                Ok(Some(_)) => Found::Published,
                Err(error) if error.is_gone() => Found::Gone(error),
                Err(error) => return Err(error),
            }),
            Act::Time => Told::Time(if self.births_open().await? {
                Some(self.heads.fork_time(rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT).await?.lo_micros())
            } else {
                None
            }),
            // The expiry of a fork is itself a record, and its caller waits for a final answer.
            Act::Began => Told::Began(
                self.records.fork_disposition(&self.pool, db).await?.is_some() || self.heads.birth_began(db).await?,
            ),
            Act::Fence => match self.fence_unborn(db, &NamedRecord::of_fence()).await? {
                super::AbandonedUnborn::Retired => Told::Fenced,
                super::AbandonedUnborn::Occupied => Told::Occupied,
            },
            Act::Finish(view) => {
                if let Standing::Ended(decision) = &view.standing {
                    self.finish_unbound_drop_locked(db, &view, decision).await?;
                }
                Told::Finished
            }
            Act::Name(caller, view) => {
                if self.finish_birth_locked(db, &caller.name, &view).await? { Told::Named } else { Told::Unnamed(view) }
            }
            Act::End(view) => {
                self.drop_unbound_locked(db, tenancy, view).await?;
                Told::Ended
            }
        })
    }

    fn owner_from_fork_disposition(
        state: Option<ForkDisposition>, named: NamedRecord,
    ) -> unbound_run::Owner<NamedRecord, (ForkDiscard, ForkDiscardTarget)> {
        use unbound_run::Owner;
        match state {
            // Without a disposition only the timer of the fork may claim its expiry.
            None | Some(
                ForkDisposition::Claimed { .. } | ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. }
                | ForkDisposition::Ended { .. },
            ) => Owner::Fork,
            Some(ForkDisposition::Discarded { fence, .. }) =>
                Owner::Discarded { unborn: matches!(fence, rtdb_cell_registers::records::ForkDiscardFence::Unborn(_)) },
            Some(ForkDisposition::Discarding { order, target }) => Owner::Discarding((order, target)),
            Some(ForkDisposition::Expired) => Owner::Nobody(Some(named)),
        }
    }

    /// Who has the id of `db`, by its birth record, the name of that record and the disposition of a reserved fork.
    async fn unbound_owner(&self, db: Db) -> Result<unbound_run::Owner<NamedRecord, (ForkDiscard, ForkDiscardTarget)>> {
        use terminal_w31_step::Reserved;
        use unbound_run::Owner;
        // The record first: an import that reserves the route after the second read finds it, and gives way.
        let named = self.records.named(&self.cell, db).await?.map(|observed| observed.value);
        if self.records.import_reservation(&self.cell, db).await?.is_some() { return Ok(Owner::Elsewhere); }
        let Some(named) = named else { return Ok(Owner::Nobody(None)) };
        if let Some(name) = named.name.as_deref()
            && self.records.name(&self.pool, name).await?.and_then(|observed| observed.value.serving()) == Some(db)
        {
            return Ok(Owner::Named(named));
        }
        match terminal_w31_step::reserved(named.fork_reservation_pool.as_ref().map(|pool| *pool == self.pool)) {
            Reserved::Nowhere => return Ok(Owner::Nobody(Some(named))),
            Reserved::Elsewhere => return Ok(Owner::Elsewhere),
            Reserved::Here => {}
        }
        let state = self.records.fork_disposition(&self.pool, db).await?.map(|state| state.value);
        Ok(Self::owner_from_fork_disposition(state, named))
    }

    /// Whether a declared loss made `db` the successor of another database, or still can.
    async fn loss_onto(&self, db: Db, named: Option<&NamedRecord>) -> Result<unbound_run::Loss> {
        let lost = match named.and_then(|record| record.succeeds) {
            Some(lost) => lost,
            None => match self.heads.loss_predecessor(db).await? {
                Some(lost) => lost,
                None => return Ok(unbound_run::Loss::Free),
            },
        };
        let seals_at = named.and_then(|record| record.succeeds_at);
        Ok(match self.heads.loss_successor_status(lost, db, seals_at).await? {
            super::LossSuccessorStatus::Accepted => unbound_run::Loss::Accepted,
            super::LossSuccessorStatus::SealPending => {
                tracing::warn!(%db, %lost, "The successor of a declared loss waits, because the loss of the first database can still be sealed");
                unbound_run::Loss::Pending
            }
            super::LossSuccessorStatus::Superseded => unbound_run::Loss::Free,
        })
    }

    /// Who may ask for a create under this id again, because its caller chose the id or genesis declared it, and until when the
    /// unborn id is kept for it. An id that ends is spent for good. The deployment has no other id to begin again with, so its
    /// declared one is kept as long as its pool takes a birth.
    async fn awaiting_caller(&self, db: Db, named: &NamedRecord) -> Result<unbound_run::Caller<AwaitingCaller>> {
        use unbound_run::Caller;
        let until = match &named.provisioned {
            Some(birth) if birth.pool == self.pool => birth.held_until_micros,
            // An order stopped here between its timer and its record, and its retry reserved the birth in another pool. The timer
            // of that pool judges it. A fence of the id here could refuse that birth.
            Some(_) => return Ok(Caller::Elsewhere),
            None => match GenesisDatabase::awaited_in(&self.records, &self.cell, db, named).await? {
                Some(pool) if pool == self.pool => Some(i64::MAX),
                Some(_) => return Ok(Caller::Elsewhere),
                None => None,
            },
        };
        Ok(match (&named.name, until) {
            (Some(name), Some(until)) => Caller::Waits {
                name: AwaitingCaller {
                    name: name.clone(), asked_micros: named.provisioned.as_ref().and_then(|birth| birth.asked_at_micros()),
                },
                until,
            },
            _ => Caller::Nobody,
        })
    }

    /// Completes the records of an End that [`Self::drop_unbound_locked`] sealed, where a crash came between.
    async fn finish_unbound_drop_locked(&self, db: Db, view: &super::HeadView, decision: &TerminalDecision) -> Result<()> {
        let is_dropped = matches!(decision, TerminalDecision::Dropped { .. });
        if !is_dropped {
            return Ok(());
        }
        let evidence = self.heads.selected_drop(db, view.version).await?;
        if terminal_step::drop_finished_is_unbound_drop(is_dropped, matches!(evidence, DropEvidence::Unbound { .. })) {
            let dropped = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
            self.write_post_seal_records(db, super::drop_projections(db, evidence)).await?;
            self.due_reporter.report(db.0, rtdb_history::attachment::due::ReportPosition::sealed(view.version, view.position), &dropped).await?;
            self.heads.run_hygiene(db).await?;
        }
        Ok(())
    }

    /// Seals the Drop of a database no tenant can name, at the head `view` showed. A quarantined one ends the same way.
    async fn drop_unbound_locked(&self, db: Db, tenancy: &Tenancy, view: super::HeadView) -> Result<()> {
        view.standing.require_not_resuming()?;
        self.retain_completed_resume(db, &view.standing).await?;
        let lo = self.heads.fork_time(rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT).await?.lo_micros();
        let drop_record = DropRecord::stamp(lo, self.legal_erasure_bound,
            rtdb_cell_registers::records::DropOrigin::default(), rtdb_cell_registers::records::DropBasis::Unbound)?;
        let standing_set = self.heads.derive(db, self.standing_disposition(db)).await?;
        let dropped_set = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
        let plan = SealPlan::for_drop(
            &standing_set,
            dropped_set,
            SealOp::Drop {
                expected_version: view.version,
                standing: view.standing,
                evidence: DropEvidence::Unbound { record: drop_record },
            },
            view.version + 1,
        );
        match self.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await? {
            SealOutcome::Sealed { .. } => Ok(()),
            SealOutcome::Equivocated(_) => Err(quarantined_during("unbound cleanup")),
        }
    }
}
