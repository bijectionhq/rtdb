//! The reply to a write that its writer answered. `submitted_step` decides which outcome it has.

use bytes::Bytes;
use tonic::Status;

use super::{data, submitted_step::{Answer, Refusal, Told, refusal_answer, refusal_parts, told}};
use crate::protocol::{SubmitResult, fields, proto::{self, submit_reply::Outcome}, status::{internal_status, open_effect, unrecorded_refusal}};

pub(crate) use super::submitted_step::Ordered;

fn answer(result: &SubmitResult) -> Answer {
    match result {
        SubmitResult::Applied(_) => Answer::Applied,
        SubmitResult::FenceNoop(_) => Answer::FenceNoop,
        SubmitResult::Validated(_) => Answer::Validated,
        SubmitResult::AnswerErased(_) => Answer::AnswerErased,
        SubmitResult::ErasedLate(_) => Answer::ErasedLate,
        SubmitResult::Refused { recorded_at, .. } => refusal_answer(recorded_at),
    }
}

/// The reply to `ordered` of the database whose id is `database`. The caller marks an error as one of an unsettled write.
pub(crate) fn submit_reply(ordered: Ordered, database: Bytes, result: SubmitResult) -> Result<proto::SubmitReply, Status> {
    let (mut refusal_site, mut refusal_evidence) = (None, None);
    let inconsistent = || internal_status("The writer answered what this order cannot have", open_effect());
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
        (verdict, SubmitResult::Refused { recorded_at, reason, site, effect, evidence, appended_nothing }) => {
            let (source, (reason, site, evidence)) = refusal_parts(
                verdict, recorded_at, (effect, appended_nothing), (reason, site, evidence),
            ).ok_or_else(inconsistent)?;
            refusal_site = site.map(|site| site as i32);
            refusal_evidence = evidence;
            Outcome::Refusal(match source {
                Refusal::Recorded(cut) => {
                    data::recorded_refusal(&cut, &database)?;
                    proto::Refusal::recorded(cut, reason)
                }
                Refusal::Unrecorded((effect, appended_nothing)) => unrecorded_refusal(reason, effect, appended_nothing),
            })
        }
        _ => return Err(inconsistent()),
    };
    Ok(proto::SubmitReply { database_id: database, outcome: Some(outcome), refusal_site, refusal_evidence })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{RefusalEffect, proto::refusal::{Effect, Reason}};

    #[test]
    fn submit_and_publication_keep_the_refusal_site_and_only_the_chosen_evidence() {
        let database = Bytes::from_static(&[5; 16]);
        let cut = proto::Cut { database_id: database.clone(), position: Some(12), time_micros: Some(70) };
        let reason = Reason::Unavailable(proto::Empty {});
        let site = proto::SubmitSite::Alternative;
        let result = |recorded_at: Option<proto::Cut>| SubmitResult::Refused {
            evidence: recorded_at.as_ref().map(|_| proto::RecordedRefusalEvidence::default()),
            recorded_at, reason: reason.clone(), site: Some(site), effect: RefusalEffect::MayHaveApplied, appended_nothing: true,
        };
        for order in [Ordered::Submit, Ordered::Publication] {
            for at in [None, Some(cut.clone())] {
                let reply = submit_reply(order, database.clone(), result(at.clone())).unwrap();
                assert_eq!(reply.refusal_site, Some(site as i32));
                assert_eq!(reply.refusal_evidence.is_some(), at.is_some());
                let Some(Outcome::Refusal(refused)) = reply.outcome else { panic!("expected a refusal") };
                assert_eq!(refused.reason.as_ref(), Some(&reason));
                assert_eq!(refused.recorded_cut, at);
                assert_eq!(refused.appended_nothing, at.is_none());
                assert_eq!(refused.effect(), if at.is_some() { Effect::NotApplied } else { Effect::MayHaveApplied });
            }
            assert!(submit_reply(order, Bytes::from_static(&[6; 16]), result(Some(cut.clone()))).is_err());
        }
    }
}
