use rtdb_value::error::{Anomaly, BusyKind, Kind};
use rtdb_wire::{error::v1::Error, error_codec::decode_error_bytes, fields};
use rtdb_adapter_api::v1::tables::{self as wire, Reason, refusal::LimitKind};
use super::arrow_w39_step;

pub use rtdb_wire::error_codec::ERROR_HEADER;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_step;

pub(super) const ERASED_SINCE_BASIS: &str = {
    let code = rtdb_value::error::ERASED_SINCE_BASIS;
    let name = code.name;
    std::mem::forget(code);
    name
};

const _: () = assert!(
    wire::refusal::Effect::NotApplied as i32 == refusal_step::NOT_APPLIED
        && LimitKind::PageBytes as i32 == refusal_step::PAGE_BYTES
        && LimitKind::MessageSize as i32 == refusal_step::MESSAGE_SIZE
);

pub use refusal_step::{ReadError, ReadStatus};
use refusal_step::Cause;

fn limit_cause(error: wire::refusal::LimitExceeded) -> Cause {
    refusal_step::read_limit(error.admitted_bound().map(|bound| {
        bound.ordinary_step().map(|(kind, limit)| (kind as i32, limit))
    }))
}

fn selection_cause(reason: Reason) -> Cause {
    match reason {
        Reason::Gone(gone) => refusal_step::gone_step(gone.current_scope.as_ref()),
        Reason::LimitExceeded(error) => limit_cause(error),
        Reason::Busy(error) => Cause::Busy(error.code),
        other => request_cause(other),
    }
}

/// What a reason says of the request itself.
fn request_cause(reason: Reason) -> Cause {
    match reason {
        Reason::InvalidPredicate(error) => Cause::InvalidPredicate(error.code, error.detail),
        Reason::Unsupported(error) => Cause::Unsupported(error.feature),
        other => refusal_step::read_cause_step(other.cause_tag()),
    }
}

impl From<wire::Refusal> for ReadError {
    fn from(refusal: wire::Refusal) -> Self {
        let cause = refusal_step::admit_refusal_step(
            refusal.effect, refusal.recorded_cut.as_ref(), &refusal.work, &refusal,
        ).map(|admitted| admitted.reason().map(selection_cause));
        refusal_step::diagnose_step(cause, ERASED_SINCE_BASIS.as_bytes())
    }
}

impl ReadStatus {
    /// Forward a storage work refusal across a Flight SQL proxy.
    pub fn encode_row_page_unbounded() -> Vec<u8> {
        let detail = Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, "Row storage work exhausted");
        rtdb_wire::error_codec::encode_error_bytes(&detail)
    }

    /// Carry a read refusal through a Flight SQL proxy without changing its diagnostic name.
    pub fn encode_busy(name: &str, message: &str) -> Vec<u8> {
        let detail = Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), message)
            .with_busy_code(name.to_owned());
        rtdb_wire::error_codec::encode_error_bytes(&detail)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ReadError> {
        let detail = fields::check::<Error>(bytes).map(|()| decode_error_bytes(bytes));
        let error = refusal_step::status_detail_step(detail)?;
        let mut error = crate::answers::logical(error);
        let message = error.message.take();
        Ok(refusal_step::read_status_step(
            &error.kind, error.code.detail, error.busy_code(), ERASED_SINCE_BASIS.as_bytes(), message,
        ))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_a_byte_bound_from_an_admitted_envelope_can_shrink_a_page() {
        use super::*;
        let reason = Reason::LimitExceeded(wire::refusal::LimitExceeded {
            kind: LimitKind::MessageSize as i32, limit: Some(13), feed_item: None,
        });
        let refusal = wire::Refusal::new(reason, wire::RefusalEffect::NotApplied);
        let admitted = ReadError::from(refusal.clone());
        assert!(admitted.page_size_exceeded());
        assert!(matches!(admitted.page_step(), arrow_w39_step::Told::TooLarge));
        let mut recorded = refusal.clone();
        recorded.recorded_cut = Some(Default::default());
        let mut reported = refusal;
        reported.work.push(Default::default());
        for error in [ReadError::from(recorded), ReadError::from(reported)] {
            assert_eq!(error, ReadError::Protocol("invalid Data.Read refusal envelope"));
            assert!(matches!(error.page_step(), arrow_w39_step::Told::Malformed));
            assert!(!error.page_size_exceeded());
        }
    }

    #[test]
    fn contradictory_page_evidence_cannot_be_retried_as_a_bare_refusal() {
        use super::*;
        use rtdb_wire::error::v1::ErrorKind;
        use wire::refusal::{Effect, LimitExceeded};

        let mut reply = wire::Refusal::new(Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::PageBytes as i32, limit: Some(0), feed_item: None,
        }), wire::RefusalEffect::NotApplied);
        let malformed = ReadError::Protocol("missing Data.Read refusal reason");
        reply.error.as_mut().unwrap().kind = ErrorKind::Unavailable as i32;
        assert_eq!(ReadError::from(reply.clone()), malformed);
        reply.evidence = None;
        assert_eq!(ReadError::from(reply.clone()), ReadError::Transient("unavailable"));
        reply.error.as_mut().unwrap().diagnostics.as_mut().unwrap().effect = Effect::MayHaveApplied as i32;
        assert_eq!(ReadError::from(reply), malformed);
    }

    #[test]
    fn primary_rows_distinguishes_ordinary_delivery_and_malformed_limits() {
        use super::*;
        use wire::refusal::{FeedItemPosition, LimitExceeded, feed_item_position::{Cell, Position}};

        let read = |bound| refusal_step::diagnose_step(
            Ok(Some(selection_cause(Reason::LimitExceeded(bound)))), ERASED_SINCE_BASIS.as_bytes(),
        );
        let kind = LimitKind::PageBytes as i32;
        for limit in [None, Some(0), Some(u64::MAX)] {
            let error = read(LimitExceeded { kind, limit, feed_item: None });
            assert_eq!(error, ReadError::LimitExceeded { kind, limit });
            assert!(error.page_size_exceeded());
        }
        let cell = Position::Cell(Cell {
            database_id: vec![1; 16].into(), head_version: 2, source_id: 3, source_sequence: 4,
        });
        let feed_item = Some(FeedItemPosition { position: Some(cell) });
        let delivery = read(LimitExceeded { kind, limit: Some(31), feed_item: feed_item.clone() });
        let malformed = read(LimitExceeded { kind, limit: None, feed_item });
        assert_eq!(delivery, ReadError::Protocol("feed item bound on a PrimaryRows read"));
        assert_eq!(malformed, ReadError::Protocol("invalid Data.Read limit"));
        assert!(!delivery.page_size_exceeded());
        assert!(!malformed.page_size_exceeded());
    }

    #[test]
    fn primary_rows_classifies_the_local_reason_before_wire_projection() {
        use super::*;
        let read = |reason: Reason| refusal_step::diagnose_step(Ok(Some(selection_cause(reason))), ERASED_SINCE_BASIS.as_bytes());
        let mut gone = wire::refusal::Gone::default();
        assert_eq!(read(Reason::Gone(gone.clone())), ReadError::SelectionUnavailable);
        gone.current_scope = Some(Default::default());
        assert_eq!(read(Reason::Gone(gone)), ReadError::Transient("unavailable"));
        assert_eq!(read(Reason::NotSeat(Default::default())), ReadError::Transient("unavailable"));
        assert_eq!(read(Reason::Suspended(Default::default())), ReadError::Transient("unavailable"));
        assert_eq!(read(Reason::SpanBusy(Default::default())), ReadError::Transient("overloaded"));
        assert_eq!(read(Reason::ReadOvertaken(Default::default())), ReadError::ErasedSinceBasis);
        assert_eq!(read(Reason::CutRetired(Default::default())), ReadError::SelectionUnavailable);
        assert_eq!(read(Reason::Internal(Default::default())), ReadError::Other);
        assert!(matches!(read(Reason::SpanBusy(Default::default())).page_step(), arrow_w39_step::Told::Refused));
    }
}
