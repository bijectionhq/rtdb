//! Status details shared by the adapter codec and request admission.
//!
//! A client that needs no more than what became of its request reads [`storage::outcome_class`].
//! The tables below are for one that also reads the fact beside a refusal.
//!
//! # Refusals that the caller can cure
//!
//! An `InvalidRequest` without a `Remedy` is never repeated. With one, `Remedy.repeat` says what is safe:
//!
//! - `AS_IT_IS`: the same request can succeed later, and to send it again does no harm.
//! - `WITH_OTHER_VALUES`: the same request is refused each time, so change what the cause names.
//!
//! `rtdb.error.v1.Error` of the native service carries the same remedy. A node of an earlier build sends none.
//!
//! | Code | Reason and cause | Repeat | What to do |
//! |---|---|---|---|
//! | `rtdb/pin-expiry` | `InvalidRequest`, `PIN_END_TOO_EARLY` | with other values | Ask for an end later than `earliest_until_micros` by more than a call can take. |
//! | `rtdb/pin-expiry` | `InvalidRequest`, `PIN_SETTLED` | as it is | Repeat: the hold was settled, and the repeat places a new one. |
//! | `rtdb/pin-out-of-window` | `OutOfWindow` | with other values | Ask for an end from `earliest_until_micros` to `latest_until_micros`, as far as they are set. |
//! | `rtdb.multi/floor-past-head` | `InvalidRequest`, `CUT_PAST_HEAD` | as it is | Wait until the head reaches the position, or raise to `greatest_position` at most. |
//! | an acknowledgement of a change cursor above the head | `InvalidRequest`, `CUT_PAST_HEAD` | as it is | Acknowledge only a cut that the feed has sent. No position is told. |
//! | `rtdb.multi/restore-target` | `InvalidRequest`, `RESTORE_PAST_HEAD` | with other values | Restore to `greatest_position` at most, under a new retry key: under a suspension the refused order is given up. |
//! | `rtdb.multi/restore-cut` | `InvalidRequest` without a remedy | never | The cut names a time that is not its own. Read the cut again. |
//! | `rtdb/head-moved` from a resume or a terminal seal at another cut | `HeadMoved` | with other values | Go on from `head`, if the move is one the caller accepts, under a new retry key. |
//! | `rtdb/head-moved` from another seal that won | `Busy` with this code | as it is | The order did nothing. Send it again under the same retry key. |
//! | `rtdb/head-moved` from an operator's restore | `InvalidRequest`, `HOLD_DECISION_OUTDATED` | with other values | Look at the legal holds again, and restore with that decision. |
//! | `rtdb/basis-ahead` | `Busy` with this code | as it is | A read or a fork names a cut past the head. Wait until the head reaches it. A restore or a fork as of a time can also meet it where that time is not settled yet: ask again in a second. |
//! | a read that goes on from an earlier page, whose cut, erase state or index is no longer the one of that page | `RankedContinuationStale` | with other values | Begin the read again, without the cursor. The cause is not told, and only the log of the server has it. |
//! | `rtdb/page-token-expired` | native service only, `PAGE_TOKEN_EXPIRED` | with other values | Start the walk again, without the token. |
//! | `rtdb/snapshot-before-floor` | sessions only, `CUT_BEFORE_FLOOR` | with other values | Read at `least_position` or after it. |
//! | `rtdb.multi/receipt-skew` | `InvalidRequest`, `KEY_FROM_FUTURE` | as it is | Correct the clock that dates the retry keys. Then wait until the time of the key. Use a new key only after `EFFECT_NOT_APPLIED`: another node can have taken an earlier attempt. |
//! | `rtdb.adapter/subscription-cursor`, and a route feed cursor ahead of the journal | `InvalidRequest`, `CURSOR_UNUSABLE` | with other values | Subscribe without the cursor, or take a new route snapshot and go on from its position. A request without a starting cut or with a malformed id has no remedy. |
//! | `rtdb.cell/drop-restore` | `InvalidRequest`, `HOLDS_OVER_RESTORE` | with other values | Decide about the legal holds as the restore `restore_id` leaves them, and send that id in `hidden_restore_id` under a new retry key. Without an id no restore hides the head any more: look at the holds again and name none. |
//! | `rtdb.multi/terminal-retention` | `InvalidRequest`, `RETENTION_TOO_LONG` | with other values | Ask for at most `greatest_retain_seconds`, under a new retry key. |
//! | `rtdb.adapter/row-deadline-edit` from a firing whose writer committed meanwhile | `InvalidRequest`, `PREDECESSOR_MOVED` | as it is | Send it again. |
//! | `rtdb.adapter/nothing-lost` | `NothingLost` | with other values | Nothing of the range is lost. Read its changes, and send the firing without `lost`. |
//! | an erase in an ancestor of the fork during a feed's read | `ReadOvertaken` | as it is | Open the feed again at the same cursor. Read the rows that you keep again first. |
//! | an erase id from before the birth of a fork, of a successor or of a replacement, for which nothing kept speaks here | `ErasureIssuedByAncestor` | with other values | Ask the database that is named, if it lives. An erase of the same units that is ordered here has its own receipt. |
//! | a reaction cursor above the head | `InvalidRequest`, `CUT_PAST_HEAD` | as it is | Wait until the head reaches it. No position is told. |
//! | `rtdb/stale-work-bound-lowered` | native service only, `BOUND_LOWERED` | with other values | Read the bound, and name one that is not below it under a new retry key. |
//! | `rtdb.adapter/database-end-not-current`, `rtdb.adapter/regional-head-not-current` | never on the wire: [`crate::evidence`] returns them to its caller | with other values | Ask for the statement again, with a new challenge. |
//! | `rtdb.adapter/unread-answer` | never sent: a client answers it for a reply with a field that it does not have | as it is | Ask what became of a write under its retry key, with a client that has the field. |
//!
//! # Refusals that are never repeated, on purpose
//!
//! | Code | Why no remedy is told |
//! |---|---|
//! | `rtdb.multi/loss-refuted` | Nothing was lost, and the database stands. Go on with it. |
//! | `rtdb.adapter/clock-refused` | The time of the batch was outside the window that the request named, or the clock was at its end. The refusal is recorded under the retry key, and a repeat answers it again. |
//! | `rtdb/fence-rebuild-conflict` | The rebuild or the member is bound to other coordinates for good. Another value could take over the work of someone else, so look at the census first. |
//! | `rtdb/fenced` | Another holder has the fence. Only a new claim can go on, and the holder decides that. |
//! | `rtdb.multi/standing-state` | The database has ended, or is not in the state that the order needs. A resume whose epoch has retired is refused the same way until the head moves. |
//! | an invalid page, continuation or witness token | A token names the generation of its key in the clear, so a forger can name any. A token whose key is gone is therefore refused like a forged one. |

mod anomaly;
mod received;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_step;

pub use anomaly::{absent_reason, anomaly_refusal, busy_refusal, reason_for_anomaly};
pub use received::{anomaly_of_reason, refused};

pub mod admission;
pub mod storage;
pub mod verdict;

use prost::Message;
use rtdb_value::error::Anomaly;
use tonic::{Code, Status};

use crate::data::v1::{Refusal, RefusalEffect, refusal::{self, Reason}};
use crate::evidence::retired_wire;

pub fn invalid_request_status(message: impl Into<String>) -> Status {
    let refusal = Refusal::new(Reason::InvalidRequest(Default::default()), RefusalEffect::NotApplied);
    Status::with_details(Code::InvalidArgument, message, refusal.encode_to_vec().into())
}

/// Refuses a request for a field that it leaves out or that cannot be read, and names the field.
pub fn field_refused(refused: rtdb_wire::told::field::Refused) -> Status { invalid_request_status(refused.to_string()) }

/// Refuses a request that carries a field which this build does not read, and names the field. `message` is the full name of
/// the message that carries it.
///
/// The effect is that of a request that nobody has read. A write under a retry key says beside it that its key stays unsettled.
pub fn unread_field_status(message: &str, number: u32) -> Status {
    let refusal = Refusal::new(Reason::InvalidRequest(refusal::InvalidRequest {
        unread: Some(refusal::UnreadField { message: message.to_owned(), number }), ..Default::default()
    }), RefusalEffect::NotApplied);
    Status::with_details(Code::InvalidArgument, format!("Field {number} of {message} is not one that this build reads"),
        refusal.encode_to_vec().into())
}

/// Refuses a capability chain of more than `limit` bytes, before anything reads it. The bytes are those of the header.
pub fn chain_too_long_status(limit: usize) -> Status {
    let refusal = Refusal::new(Reason::LimitExceeded(refusal::LimitExceeded {
        kind: refusal::LimitKind::CapabilityChainBytes.into(), limit: Some(limit as u64), feed_item: None,
    }), RefusalEffect::NotApplied);
    Status::with_details(Code::InvalidArgument, format!("The capability chain is too long: its header has more than {limit} bytes"),
        refusal.encode_to_vec().into())
}

/// Decodes and admits a status's refusal details before exposing them to a client.
pub fn decode_refusal(status: &Status) -> Result<Option<Refusal>, Status> {
    if status.details().is_empty() {
        return Ok(None);
    }
    let refusal = retired_wire::decode_refusal(status.details())?;
    refusal.admitted_edep().map_err(edep_refusal)?;
    let effect = crate::message_step::status_effect(refusal.reason.is_some(), refusal.effect);
    Ok(effect.map(|_| refusal))
}

pub(crate) fn edep_refusal(error: Anomaly) -> Status {
    let reason = match refusal_step::evidence_feature(&error.kind, error.code.name) {
        Some(feature) => Reason::Unsupported(refusal::Unsupported { feature: feature.to_owned() }),
        None => Reason::InvalidRequest(Default::default()),
    };
    let status = rtdb_wire::grpc::anomaly(error);
    let refusal = Refusal::new(reason, RefusalEffect::MayHaveApplied);
    Status::with_details_and_metadata(
        status.code(), status.message(), refusal.encode_to_vec().into(), status.metadata().clone(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evidence_errors_preserve_the_feature_and_leave_the_effect_open() {
        use rtdb_value::error::{Kind, IncorrectKind, UnsupportedKind};
        for kind in [Kind::Unsupported(UnsupportedKind::BehindSchema), Kind::Incorrect(IncorrectKind::Invalid)] {
            let code = kind.code();
            let name = code.name;
            let status = edep_refusal(Anomaly::from_code(code, "evidence"));
            let refusal = Refusal::decode(status.details()).unwrap();
            assert_eq!(refusal.effect(), refusal::Effect::MayHaveApplied);
            match kind {
                Kind::Unsupported(_) => assert!(matches!(refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == name)),
                _ => assert!(matches!(refusal.reason, Some(Reason::InvalidRequest(_)))),
            }
        }
    }

    #[test]
    fn status_details_preserve_both_effects_and_require_a_known_tag_and_reason() {
        let decode = |refusal: &Refusal| {
            decode_refusal(&Status::with_details(Code::InvalidArgument, "refused", refusal.encode_to_vec().into())).unwrap()
        };
        for effect in [RefusalEffect::NotApplied, RefusalEffect::MayHaveApplied] {
            let mut value = Refusal::new(Reason::InvalidRequest(Default::default()), effect);
            assert_eq!(value.effect(), refusal::Effect::from(effect));
            assert_eq!(decode(&value).as_ref(), Some(&value));
            value.reason = None;
            assert!(decode(&value).is_none());
        }
        for effect in [i32::MIN, 0, 3, i32::MAX] {
            let value = Refusal { effect, reason: Some(Reason::InvalidRequest(Default::default())), ..Default::default() };
            assert!(decode(&value).is_none());
        }
    }
}
