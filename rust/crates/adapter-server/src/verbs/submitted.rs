//! The reply to a write that its writer answered. `submitted_step` decides which outcome it has.

use bytes::Bytes;
use tonic::Status;

use super::{data, submitted_step::{Answer, Told, told}};
use crate::protocol::{SubmitResult, fields, proto::{self, submit_reply::Outcome}, status::{internal_status, open_effect, unrecorded_refusal}};

pub(crate) use super::submitted_step::Ordered;

fn answer(result: &SubmitResult) -> Answer {
    match result {
        SubmitResult::Applied(_) => Answer::Applied,
        SubmitResult::FenceNoop(_) => Answer::FenceNoop,
        SubmitResult::Validated(_) => Answer::Validated,
        SubmitResult::AnswerErased(_) => Answer::AnswerErased,
        SubmitResult::ErasedLate(_) => Answer::ErasedLate,
        SubmitResult::Refused { recorded_at: Some(_), .. } => Answer::RefusedAtCut,
        SubmitResult::Refused { recorded_at: None, .. } => Answer::Refused,
    }
}

/// The reply to `ordered` of the database whose id is `database`. The caller marks an error as one of an unsettled write.
pub(crate) fn submit_reply(ordered: Ordered, database: Bytes, result: SubmitResult) -> Result<proto::SubmitReply, Status> {
    let (mut refusal_site, mut refusal_evidence) = (None, None);
    let outcome = match (told(ordered, answer(&result)), result) {
        (Told::Applied, SubmitResult::Applied(applied)) => {
            data::applied(&applied, &database)?;
            Outcome::Applied(applied)
        }
        (Told::Fences, SubmitResult::FenceNoop(applied)) => {
            data::fence_noop(&applied, &database)?;
            Outcome::Applied(applied)
        }
        (Told::Validated, SubmitResult::Validated(validated)) => {
            fields::outcome_cut(validated.cut.as_ref(), &database)?;
            Outcome::Validated(validated)
        }
        (Told::AnswerErased, SubmitResult::AnswerErased(answer)) => {
            data::answer_erased(&answer, &database)?;
            Outcome::AnswerErased(answer)
        }
        (Told::ErasedLate, SubmitResult::ErasedLate(late)) => {
            data::erased_late(&late, &database)?;
            Outcome::ErasedLate(late)
        }
        (Told::RecordedRefusal | Told::Refusal, SubmitResult::Refused { recorded_at, reason, site, effect, evidence, appended_nothing }) => {
            refusal_site = site.map(|site| site as i32);
            refusal_evidence = evidence;
            Outcome::Refusal(match recorded_at {
                Some(cut) => {
                    data::recorded_refusal(&cut, &database)?;
                    proto::Refusal::recorded(cut, reason)
                }
                None => unrecorded_refusal(reason, effect, appended_nothing),
            })
        }
        _ => return Err(internal_status("The writer answered what this order cannot have", open_effect())),
    };
    Ok(proto::SubmitReply { database_id: database, outcome: Some(outcome), refusal_site, refusal_evidence })
}
