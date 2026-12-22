//! Admits a declared loss under the retry key that its operator supplies.

use rtdb_cell_records::records::{LossPlan, ReceiptRecord};
use rtdb_cell_records::standing::ReceiptKey;

use super::admission::ReceiptClaim;
use super::*;
use crate::decide::check_loss_evidence;

/// Owns the retry record of every declared loss of the Cell. Operators share it, so a second operator who repeats a
/// declaration finds the first one's record. An operator's own principal starts with `operator.`.
const LOSS_PRINCIPAL: &str = "declare-loss";

/// What an operator states when a database is lost. The retry key belongs to this statement alone. It says nothing of the
/// database id, the pool or the successor, because the first call decides those and records them ([`LossPlan`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LossDeclaration {
    pub name: DatabaseName,
    pub evidence: LossEvidence,
    pub custody_edep: Option<u64>,
}

impl LossDeclaration {
    pub(super) fn digest(&self) -> [u8; 32] {
        fn framed(h: &mut Sha256, bytes: &[u8]) {
            h.update((bytes.len() as u64).to_be_bytes());
            h.update(bytes);
        }
        let Self { name, evidence: LossEvidence { keepers, terminated, statement, confirmed }, custody_edep } = self;
        let mut h = Sha256::new_with_prefix(b"rtdb/declare-loss/v1\0");
        framed(&mut h, name.as_str().as_bytes());
        h.update((keepers.len() as u64).to_be_bytes());
        for keeper in keepers {
            h.update(keeper.to_be_bytes());
        }
        h.update((terminated.len() as u64).to_be_bytes());
        for instance in terminated {
            framed(&mut h, instance.as_bytes());
        }
        framed(&mut h, statement.as_bytes());
        h.update([u8::from(*confirmed), u8::from(custody_edep.is_some())]);
        h.update(custody_edep.unwrap_or_default().to_be_bytes());
        h.finalize().into()
    }
}

/// The retry record's key. The first eight bytes of `retry_key` are the time the operator made it, in Unix milliseconds,
/// big-endian and after 1970, and at most `max_future_skew_millis` ahead of this process. The other 24 are random. A key
/// of another form, such as a digest, is refused here by its own code, before anything is read or recorded. Nothing about
/// the age of a key is refused: no loss record is ever removed, so no key of a loss expires.
fn loss_receipt(retry_key: &[u8; 32], now_millis: i64, max_future_skew_millis: i64) -> Result<ReceiptKey> {
    let (issued, _) = retry_key.split_first_chunk::<8>().expect("a 32-byte key has an 8-byte prefix");
    let issued_at_millis = i64::from_be_bytes(*issued);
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

/// The plan that `record` fixes for the statement `fingerprint` digests.
fn recorded_plan(record: ReceiptRecord, fingerprint: [u8; 32]) -> Result<LossPlan> {
    if record.request_fingerprint != fingerprint {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::RETRY_CONFLICT, "This retry key declares another loss statement"));
    }
    record.loss_plan.ok_or_else(|| Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "The recorded loss plan is unavailable"))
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
        if !matches!(caller, CallerScope::Control { .. })
            || !self.authorizer.admits(caller.principal(), LifecycleTarget::Name(&declaration.name), LifecycleVerb::DeclareLost).await?
        {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "Caller is not authorized to declare a loss"));
        }
        let receipt = &loss_receipt(retry_key, now_millis, self.max_future_skew_millis)?;
        check_loss_evidence(&declaration.evidence)?;
        let fingerprint = declaration.digest();
        let scope = Pool::new(rtdb_identity::CONTROL_POOL);
        let key = &self.records.receipt_key(&scope, receipt)?;
        let plan = match self.records.receipts().read(key).await? {
            Some(record) => recorded_plan(record.value, fingerprint)?,
            None => {
                let Some((pool, database)) = locate.await? else { return Ok(None) };
                self.plan_loss(pool, database, budget).await?
            }
        };
        self.with_receipt(&scope, receipt, now_millis, fingerprint, ReceiptClaim::Loss(plan), move |_, _, _| async move {
            // Another call can have recorded its plan first. The recorded one is the only one that acts.
            let record = self.records.receipts().read(key).await?
                .ok_or_else(|| Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "The recorded loss plan is unavailable"))?;
            let LossPlan { database, pool, successor, expected_version, window } = recorded_plan(record.value, fingerprint)?;
            let LossDeclaration { name, evidence, custody_edep } = declaration;
            self.dispatch(&pool, LifecycleAct::DeclareLost {
                custody_edep, successor: (name.clone(), successor), name, db: database, expected_version, window, evidence,
            }, budget).await
        }).await.map(Some)
    }

    /// Plans the loss of `database` over the head that stands now, to a successor with a fresh id.
    async fn plan_loss(&self, pool: Pool, database: Db, budget: &DispatchBudget) -> Result<LossPlan> {
        // A ledger is never re-created from an earlier cut: refused before any record or act.
        self.records.refuse_ledger_rebuild(&self.cell, database).await?;
        let LifecycleReadAnswer::Head(head) = self.dispatcher.read(&pool, LifecycleRead::Head { db: database }, budget).await? else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "The pool did not answer the head of the lost database"));
        };
        let Some(head) = head.filter(|head| !head.standing.is_ended()) else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::LOSS_NOT_HOT, format!(
                "{database} has ended or was never born, so there is no loss to declare. If a declaration of its loss is unfinished, repeat it under its own retry key",
            )));
        };
        Ok(LossPlan {
            database, pool,
            successor: Db(crate::fresh_uuid(self.entropy())?),
            expected_version: head.version,
            window: self.policy.resolve(None)?,
        })
    }
}
