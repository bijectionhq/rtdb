use prost::Message as _;
use rtdb_wire::{error::v1::{Error, ErrorDiagnostics, ErrorKind, KeyState, OutcomeEffect}, error_codec::ERROR_HEADER};
use tonic::{Code, Status, metadata::MetadataValue};

use crate::v1::tables::{Empty, Refusal, Reason, RetryUnverifiable, refusal::{Effect}};
use super::{Decision, Exchange, Operation, admit};

fn status(error: Option<KeyState>, reason: Reason) -> Status {
    let reply = Refusal {
        appended_nothing: true,
        ..Refusal::from_reason(reason, Effect::MayHaveApplied.into())
    };
    let mut status = Status::with_details(Code::Unknown, "refused", reply.encode_to_vec().into());
    if let Some(state) = error {
        let metadata = Error {
            kind: if state == KeyState::Unspecified { ErrorKind::Conflict } else { ErrorKind::UnknownOutcome }.into(),
            key_state: state.into(),
            fork_id_spent: state == KeyState::Unspecified,
            diagnostics: Some(ErrorDiagnostics { effect: OutcomeEffect::MayHaveApplied.into(), ..Default::default() }),
            ..Default::default()
        };
        status.metadata_mut().insert_bin(ERROR_HEADER, MetadataValue::from_bytes(&metadata.encode_to_vec()));
    }
    status
}

#[test]
fn incomplete_status_cannot_settle_an_exchange_or_a_fork() {
    let mut malformed = status(None, Reason::Unauthorized(Default::default()));
    malformed.metadata_mut().insert_bin(ERROR_HEADER, MetadataValue::from_bytes(&[0x80]));
    let mut repeated = status(Some(KeyState::Unspecified), Reason::ForkIdSpent(Empty {}));
    let second = repeated.metadata().get_bin(ERROR_HEADER).unwrap().clone();
    repeated.metadata_mut().append_bin(ERROR_HEADER, second);
    let mut unread = Status::with_details(Code::Unknown, "refused", vec![0x80].into());
    *unread.metadata_mut() = status(Some(KeyState::Unspecified), Reason::ForkIdSpent(Empty {})).metadata().clone();
    for invalid in [malformed, repeated, unread] {
        for operation in [Operation::Read, Operation::MayHaveApplied] {
            let evidence = admit(&invalid, operation);
            for exchange in [Exchange::Create, Exchange::OnlySend, Exchange::GrantedFeed] {
                assert!(evidence.projection(exchange).is_none());
            }
            assert!(matches!(evidence.decision(), Decision::Unanswered));
        }
    }
}

#[test]
fn a_closed_key_blocks_resend_even_in_a_malformed_status() {
    let mut expired = status(Some(KeyState::Expired), Reason::Unauthorized(Default::default()));
    expired.metadata_mut().append_bin(ERROR_HEADER, MetadataValue::from_bytes(&[0x80]));
    let evidence = admit(&expired, Operation::MayHaveApplied);
    assert!(evidence.projection(Exchange::OnlySend).is_none());
    assert!(evidence.projection(Exchange::Create).is_none());
    assert!(matches!(evidence.decision(), Decision::KeyExpired));
    let mut moved = status(None, Reason::RetryAnotherPlace(Empty {}));
    moved.metadata_mut().insert_bin(ERROR_HEADER, MetadataValue::from_bytes(&[0x80]));
    assert!(matches!(admit(&moved, Operation::Read).decision(), Decision::RetryAnotherPlace));
}

#[test]
fn an_unread_detail_preserves_expiry_without_supplying_a_hint() {
    let expired = status(Some(KeyState::Expired), Reason::Unauthorized(Default::default()));
    let mut unread = Status::with_details(Code::Unknown, "refused", vec![0x80].into());
    *unread.metadata_mut() = expired.metadata().clone();
    for operation in [Operation::Read, Operation::MayHaveApplied] {
        assert!(admit(&unread, operation).into_hint().is_none());
        assert!(matches!(admit(&unread, operation).decision(), Decision::KeyExpired));
    }
}

#[test]
fn metadata_retains_custody_of_an_unverifiable_position() {
    assert_eq!(super::step::receipt_position(Some(Some(0)), Some(u64::MAX)), Some(0));
    assert_eq!(super::step::receipt_position(Some(None), Some(0)), None);
    assert_eq!(super::step::receipt_position(None, Some(0)), Some(0));
    assert!(!super::step::whole_status(2, true, true, true));
    let reason = Reason::RetryUnverifiable(RetryUnverifiable { position: 11 });
    let body = status(None, reason.clone());
    assert!(matches!(admit(&body, Operation::MayHaveApplied).decision(), Decision::RetryUnverifiable(Some(11))));
    let both = status(Some(KeyState::Unverifiable), reason);
    assert!(matches!(admit(&both, Operation::MayHaveApplied).decision(), Decision::RetryUnverifiable(None)));
}

#[test]
fn only_complete_evidence_can_explain_the_exchange() {
    let refused = status(None, Reason::Unauthorized(Default::default()));
    let write = admit(&refused, Operation::MayHaveApplied);
    assert!(write.projection(Exchange::OnlySend).is_some());
    assert!(write.projection(Exchange::Create).is_some());
    assert!(write.projection(Exchange::GrantedFeed).is_none());
    assert!(admit(&refused, Operation::Read).projection(Exchange::OnlySend).is_none());
    assert!(matches!(write.decision(), Decision::UnsettledDetail(_)));
    assert!(admit(&refused, Operation::Read).projection(Exchange::GrantedFeed).is_some());
    let deadline = Status::deadline_exceeded("expired");
    assert!(admit(&deadline, Operation::MayHaveApplied).projection(Exchange::OnlySend).is_none());
    assert!(admit(&deadline, Operation::Read).projection(Exchange::GrantedFeed).is_none());
    let fork = status(Some(KeyState::Unspecified), Reason::ForkIdSpent(Empty {}));
    assert!(matches!(admit(&fork, Operation::MayHaveApplied).decision(), Decision::Body(_)));
}

#[test]
fn definitive_effect_cannot_settle_an_unknown_reason_or_supply_an_unasked_root() {
    use super::step::{Route, body_root};
    for kind in [ErrorKind::Unspecified, ErrorKind::UnknownOutcome] {
        let metadata = Error {
            kind: kind as i32,
            diagnostics: Some(ErrorDiagnostics { effect: OutcomeEffect::NotApplied.into(), ..Default::default() }),
            ..Default::default()
        };
        assert!(matches!(super::admit_metadata(metadata), Decision::UnsettledMetadata(_)));
    }
    assert_eq!(body_root(Route::Body, Some(0)), None);
    assert_eq!(body_root(Route::BodyOrRoot, Some(0)), Some(0));
    assert_eq!(body_root(Route::BodyOrRoot, None::<u64>), None);
}

#[test]
fn status_routes_admit_the_effect_before_the_reason() {
    use super::step::{ErrorView, ReplyView, Route, status_route};

    let error = ErrorView {
        decides_fork: false,
        retry_unverifiable: false, not_applied: false, may_have_applied: true, unavailable: true, key_missing: false,
        cut_undone: false, cut_retired: false, metadata_only: false, names_root_version: false,
    };
    let reply = ReplyView { decides_fork: false, retry_unverifiable: false, not_applied: true, unavailable: true, key_missing: false, undone: false, cut_retired: false };
    let fork = ReplyView { decides_fork: true, not_applied: false, ..reply };
    assert_eq!(super::step::inspected_route(0, true, None, Some(fork), false), Route::Body);
    assert_eq!(super::step::inspected_route(1, true, None, Some(fork), false), Route::Unanswered);
    assert_eq!(super::step::inspected_route(1, true, Some(error), Some(fork), false), Route::PreExchange);
    assert_eq!(super::step::inspected_route(2, true, Some(ErrorView { decides_fork: true, ..error }), Some(fork), false), Route::Unanswered);
    let settled = ErrorView { not_applied: true, may_have_applied: false, unavailable: false, ..error };
    assert_eq!(status_route(Some(ErrorView { retry_unverifiable: true, ..error }), Some(reply), true), Route::RetryUnverifiable);
    assert_eq!(status_route(Some(error), None, true), Route::Unavailable);
    assert_eq!(status_route(Some(error), Some(reply), true), Route::Body);
    assert_eq!(status_route(Some(error), Some(reply), false), Route::PreExchange);
    assert_eq!(status_route(None, Some(ReplyView { not_applied: false, ..reply }), true), Route::ReplyEffect);
    assert_eq!(status_route(Some(ErrorView { cut_undone: true, ..settled }), Some(reply), true), Route::UndoneDetailMissing);
    assert_eq!(status_route(Some(ErrorView { cut_retired: true, ..settled }), Some(reply), true), Route::PreExchange);
    let retired = ReplyView { cut_retired: true, ..reply };
    let floor = ErrorView { cut_retired: true, ..settled };
    assert_eq!(status_route(Some(floor), Some(retired), true), Route::Body);
    assert_eq!(status_route(Some(ErrorView { metadata_only: true, ..floor }), Some(retired), true), Route::PreExchange);
    assert_eq!(status_route(Some(ErrorView { names_root_version: true, ..settled }), Some(reply), true), Route::BodyOrRoot);
    assert_eq!(status_route(Some(settled), None, true), Route::PreExchange);
    assert_eq!(status_route(None, None, true), Route::Unanswered);
}
