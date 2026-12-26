//! Admits a declared loss under the retry key that its operator supplies.

#[path = "loss_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod loss_step;

use rtdb_cell_records::records::{LossHolds, LossPlan, LossStated, ReceiptRecord};
use rtdb_cell_records::standing::ReceiptKey;

use super::admission::ReceiptClaim;
use super::*;
use crate::decide::check_loss_evidence;
use crate::lifecycle::succession::{LossCall, LossRecord, LostHead, loss_call};
use rtdb_cell_records::standing::{Standing, TerminalDecision};

/// Owns the retry record of every declared loss of the Cell. Operators share it, so a second operator who repeats a
/// declaration finds the first one's record. An operator's own principal starts with `operator.`.
const LOSS_PRINCIPAL: &str = "declare-loss";

/// What an operator states when a database is lost. The retry key belongs to this statement alone. It says nothing of the
/// database id, the pool or the successor, because the first call decides those and records them ([`LossPlan`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LossDeclaration {
    pub name: DatabaseName,
    pub evidence: LossEvidence,
    /// What the operator found about legal holds. It is recorded, and nothing here judges it.
    pub holds: LossHolds,
    pub custody_edep: Option<u64>,
}

impl LossDeclaration {
    pub(super) fn digest(&self) -> [u8; 32] {
        fn framed(h: &mut Sha256, bytes: &[u8]) {
            h.update(loss_step::frame_length(bytes.len()).to_be_bytes());
            h.update(bytes);
        }
        let Self { name, evidence: LossEvidence { keepers, replaced, terminated, statement, confirmed }, holds, custody_edep } = self;
        let mut h = Sha256::new_with_prefix(b"rtdb/declare-loss/v3\0");
        framed(&mut h, name.as_str().as_bytes());
        for named in [keepers, replaced] {
            h.update(loss_step::frame_length(named.len()).to_be_bytes());
            for keeper in named {
                let (high, low) = loss_step::keeper_words(*keeper);
                h.update(high.to_be_bytes());
                h.update(low.to_be_bytes());
            }
        }
        h.update(loss_step::frame_length(terminated.len()).to_be_bytes());
        for instance in terminated {
            framed(&mut h, instance.as_bytes());
        }
        framed(&mut h, statement.as_bytes());
        let accepted = match holds { LossHolds::NoneKnown => false, LossHolds::LossAccepted => true };
        let (flags, custody) = loss_step::trailer(*confirmed, accepted, *custody_edep);
        h.update(flags);
        h.update(custody.to_be_bytes());
        h.finalize().into()
    }
}

/// The retry record's key. The first eight bytes of `retry_key` are the time the operator made it, in Unix milliseconds,
/// big-endian and after 1970, and at most `max_future_skew_millis` ahead of this process. The other 24 are random. A key
/// of another form, such as a digest, is refused here by its own code, before anything is read or recorded. Nothing about
/// the age of a key is refused: no loss record is ever removed, so no key of a loss expires.
fn loss_receipt(retry_key: &[u8; 32], now_millis: i64, max_future_skew_millis: i64) -> Result<ReceiptKey> {
    let [a, b, c, d, e, f, g, h, ..] = *retry_key;
    let issued_at_millis = i64::from_be_bytes([a, b, c, d, e, f, g, h]);
    if issued_at_millis <= 0 || issued_at_millis > now_millis.saturating_add(max_future_skew_millis) {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::LOSS_RETRY_KEY, format!(
            "The retry key of a declared loss has the wrong form, and this call declared nothing. Its first 8 bytes are the time it \
             was made, in Unix milliseconds and big-endian, and the other 24 are random, so a digest is no such key. This key \
             gives {issued_at_millis}, and this process reads {now_millis}",
        )));
    }
    Ok(ReceiptKey {
        issued_at_millis, principal: LOSS_PRINCIPAL.to_owned(), key: rtdb_value::ordered_hex::hex_bytes(retry_key),
    })
}

/// The plan that a call for the statement `fingerprint` digests acts with, as [`loss_call`] decides it from the retry
/// key's `record`. `None` when the call has to record one first.
fn recorded_plan(record: Option<ReceiptRecord>, fingerprint: [u8; 32]) -> Result<Option<LossPlan>> {
    let held = match &record {
        None => LossRecord::Absent,
        Some(record) if record.request_fingerprint != fingerprint => LossRecord::Other,
        Some(record) => record.loss_plan.as_ref().map_or(LossRecord::Unplanned, |plan| LossRecord::Planned {
            successor: plan.successor.0.as_u128(), version: plan.expected_version,
        }),
    };
    match (loss_call(held, LostHead::Unread), record.and_then(|record| record.loss_plan)) {
        (LossCall::Record, _) => Ok(None),
        (LossCall::Dispatch { successor, version }, Some(plan)) => {
            Ok(Some(LossPlan { successor: Db(uuid::Uuid::from_u128(successor)), expected_version: version, ..plan }))
        }
        (LossCall::Conflict, _) => {
            Err(Anomaly::from_code(rtdb_cell_records::errors::RETRY_CONFLICT, "This retry key declares another loss statement"))
        }
        _ => Err(plan_unavailable()),
    }
}

fn plan_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "The recorded loss plan is unavailable")
}

impl LifecycleDesk {
    /// Declares a loss under `retry_key`. `locate` answers the pool and database that the declaration's name binds, and runs
    /// only when the key has no record yet: after the seal the name leads to the successor. `None` when it binds nothing.
    ///
    /// The record fixes the successor and the head version that the seal replaces, create-only and before any act. Every
    /// call under the key dispatches the recorded plan, so two calls never make two successors. The record lies under the
    /// control scope, whose receipts no sweep removes: neither the name's route nor the pool's retirement moves it.
    pub(crate) async fn declare_loss(
        &self, caller: &CallerScope, retry_key: &[u8; 32], now_millis: i64, declaration: LossDeclaration,
        locate: impl Future<Output = Result<Option<(Pool, Db)>>> + Send, budget: &DispatchBudget,
    ) -> Result<Option<LifecycleOutcome>> {
        if caller.as_control(None) != CallerStep::Held {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "Caller is not authorized to declare a loss"));
        }
        let receipt = &loss_receipt(retry_key, now_millis, self.max_future_skew_millis)?;
        check_loss_evidence(&declaration.evidence)?;
        let fingerprint = declaration.digest();
        let scope = Pool::new(rtdb_identity::CONTROL_POOL);
        let key = &self.records.receipt_key(&scope, receipt)?;
        let held = self.records.receipts().read(key).await?.map(|record| record.value);
        let plan = match recorded_plan(held, fingerprint)? {
            Some(plan) => plan,
            None => {
                let Some((pool, database)) = locate.await? else { return Ok(None) };
                self.plan_loss(caller, pool, database, declaration.holds, now_millis, budget).await?
            }
        };
        self.with_receipt(&scope, receipt, now_millis, fingerprint, ReceiptHome::Pool, ReceiptClaim::Loss(plan), move |_, _| async move {
            // Another call can have recorded its plan first. The recorded one is the only one that acts.
            let held = self.records.receipts().read(key).await?.map(|record| record.value);
            let LossPlan { database, pool, successor, expected_version, window, stated } =
                recorded_plan(held, fingerprint)?.ok_or_else(plan_unavailable)?;
            let LossDeclaration { name, evidence, holds: _, custody_edep } = declaration;
            self.dispatch(&pool, LifecycleAct::DeclareLost {
                custody_edep, successor: (name.clone(), successor), name, db: database, expected_version, window, evidence, stated,
            }, budget).await
        }).await.map(Some).map_err(Anomaly::from)
    }

    /// Plans the loss of `database` over the head that stands now, to a successor with a fresh id. A pending restore hides
    /// that head, and the act ends the restore before it judges the loss.
    ///
    /// A name that still leads to a database whose loss is sealed means that a call stopped between the seal and its
    /// records. This plan names the sealed successor and version, so the act finishes that loss. It answers it to a
    /// declaration with the same statement and refuses any other.
    async fn plan_loss(
        &self, caller: &CallerScope, pool: Pool, database: Db, holds: LossHolds, now_millis: i64, budget: &DispatchBudget,
    ) -> Result<LossPlan> {
        // A ledger is never re-created from an earlier cut: refused before any record or act.
        self.records.refuse_ledger_rebuild(&self.cell, database).await?;
        let LifecycleReadAnswer::Head(head) = self.dispatcher.read(&pool, LifecycleRead::Basis { db: database }, budget).await? else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "The pool did not answer the head of the lost database"));
        };
        let ended = || Anomaly::from_code(rtdb_cell_records::errors::LOSS_NOT_HOT, format!(
            "{database} has ended or was never born, so there is no loss to declare",
        ));
        let (successor, expected_version) = match head {
            Some(HeadView { version, standing: Standing::Ended(TerminalDecision::Lost { successor, .. }), .. }) => {
                (Db(successor), version.checked_sub(1).ok_or_else(ended)?)
            }
            Some(HeadView { version, standing: Standing::Live { .. }, .. }) => (Db(crate::fresh_uuid(self.entropy())?), version),
            Some(HeadView { standing: Standing::Ended(_), .. }) | None => return Err(ended()),
        };
        let stated = LossStated { holds, stated_by: caller.principal().to_owned(), stated_at_millis: now_millis };
        Ok(LossPlan { database, pool, successor, expected_version, window: self.policy.resolve(None)?, stated })
    }
}
