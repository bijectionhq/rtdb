//! The reply to a write that its writer answered. `submitted_step` decides which outcome it has.

use bytes::Bytes;
use tonic::Status;

use super::{data, submitted_step::{Answer, Refusal, Told, refusal_answer, refusal_parts, told}};
use rtdb_adapter_api::v1::receipt::Outcome;
use crate::protocol::{SubmitResult, fields, proto, status::{internal_status, open_effect, unrecorded_refusal}};

fn answer(result: &SubmitResult) -> Answer {
    match result {
        SubmitResult::Applied(_) => Answer::Applied,
        SubmitResult::Validated(_) => Answer::Validated,
        SubmitResult::AnswerErased(_) => Answer::AnswerErased,
        SubmitResult::ErasedLate(_) => Answer::ErasedLate,
        SubmitResult::Refused { recorded_at, .. } => refusal_answer(recorded_at),
    }
}

/// The reply to a Submit of the database whose id is `database`. The caller marks an error as one of an unsettled write.
pub(crate) fn submit_reply(database: Bytes, result: SubmitResult) -> Result<rtdb_adapter_api::v1::Receipt, Status> {
    let verdict = told(answer(&result));
    let (outcome, refusal_evidence) = match result {
        SubmitResult::Refused { recorded_at, reason, effect, evidence, appended_nothing } => {
            let (source, (reason, evidence)) = refusal_parts(
                verdict, recorded_at, (effect, appended_nothing), (reason, evidence),
            ).ok_or_else(inconsistent)?;
            (refusal_outcome(source, reason, &database)?, evidence)
        }
        success => (checked_outcome(verdict, success, &database)?, None),
    };
    Ok(rtdb_adapter_api::v1::Receipt { database_id: database, outcome: Some(outcome), refusal_evidence, ..Default::default() })
}

fn inconsistent() -> Status {
    internal_status("The writer gave an answer that contradicts itself", open_effect())
}

fn checked_outcome(verdict: Told, result: SubmitResult, database: &[u8]) -> Result<Outcome, Status> {
    match (verdict, result) {
        (Told::Applied, SubmitResult::Applied(a)) => data::applied(&a, database).map(|()| Outcome::Applied(a)),
        (Told::Validated, SubmitResult::Validated(v)) => fields::outcome_cut(v.cut.as_ref(), database).map(|()| Outcome::Validated(v)),
        (Told::AnswerErased, SubmitResult::AnswerErased(a)) => data::answer_erased(&a, database).map(|()| Outcome::AnswerErased(a)),
        (Told::ErasedLate, SubmitResult::ErasedLate(l)) => data::erased_late(&l, database).map(|()| Outcome::ErasedLate(l)),
        _ => Err(inconsistent()),
    }
}

fn refusal_outcome(
    source: Refusal<proto::Cut, (crate::protocol::RefusalEffect, bool)>, reason: proto::Reason, database: &[u8],
) -> Result<Outcome, Status> {
    Ok(Outcome::Refusal(match source {
        Refusal::Recorded(cut) => {
            data::recorded_refusal(&cut, database)?;
            proto::Refusal::recorded(cut, reason)
        }
        Refusal::Unrecorded((effect, appended_nothing)) => unrecorded_refusal(reason, effect, appended_nothing),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{RefusalEffect, proto::{Reason, refusal::{Effect}}};

    #[test]
    fn a_refusal_reply_has_evidence_only_for_a_recorded_cut() {
        let database = Bytes::from_static(&[5; 16]);
        let cut = proto::Cut { database_id: database.clone(), position: Some(12), time_micros: Some(70) };
        let reason = Reason::Unavailable(proto::Empty {});
        let result = |recorded_at: Option<proto::Cut>| SubmitResult::Refused {
            evidence: recorded_at.as_ref().map(|_| proto::RecordedRefusalEvidence::default()),
            recorded_at, reason: reason.clone(), effect: RefusalEffect::MayHaveApplied, appended_nothing: true,
        };
        for at in [None, Some(cut.clone())] {
            let reply = submit_reply(database.clone(), result(at.clone())).unwrap();
            assert_eq!(reply.refusal_evidence.is_some(), at.is_some());
            let Some(Outcome::Refusal(refused)) = reply.outcome else { panic!("expected a refusal") };
            assert_eq!(refused.reason().as_ref(), Some(&reason));
            assert_eq!(refused.recorded_cut, at);
            assert_eq!(refused.appended_nothing, at.is_none());
            assert_eq!(refused.effect(), if at.is_some() { Effect::NotApplied } else { Effect::MayHaveApplied });
        }
        assert!(submit_reply(Bytes::from_static(&[6; 16]), result(Some(cut.clone()))).is_err());
    }
}
