use rtdb_value::error::{Anomaly, BusyKind, Kind};
use rtdb_wire::{error::v1::Error, error_codec::decode_error_bytes, fields};
use rtdb_adapter_api::{data::v1::{self as wire, refusal::{LimitKind, Reason}}, evidence::limit::Bound};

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

pub use refusal_step::ReadError;
use refusal_step::Cause;

fn limit_cause(error: wire::refusal::LimitExceeded) -> Cause {
    refusal_step::read_limit(error.admitted_bound().map(|bound| match bound {
        Bound::Ordinary { kind, limit } => Some((kind as i32, limit)),
        Bound::Delivery { .. } => None,
    }))
}

fn selection_cause(reason: Reason) -> Cause {
    match reason {
        Reason::BasisRetired(_) => Cause::BasisRetired,
        Reason::HistoryTruncated(_) => Cause::HistoryTruncated,
        Reason::IncompleteHistory(_) => Cause::IncompleteHistory,
        Reason::Gone(gone) if gone.current_scope.is_some() => Cause::Unavailable,
        Reason::Gone(_) => Cause::Gone,
        Reason::CutRetired(_) => Cause::CutRetired,
        Reason::CutUnsealable(_) => Cause::CutUnsealable,
        Reason::Undone(_) => Cause::Undone,
        other => request_cause(other),
    }
}

fn request_cause(reason: Reason) -> Cause {
    match reason {
        Reason::UnknownTable(_) => Cause::UnknownTable,
        Reason::Unauthorized(_) => Cause::Unauthorized,
        Reason::Forbidden(_) => Cause::Forbidden,
        Reason::InvalidPredicate(error) => Cause::InvalidPredicate(error.code, error.detail),
        Reason::RowPageUnbounded(_) => Cause::RowPageUnbounded,
        Reason::Unsupported(error) => Cause::Unsupported(error.feature),
        Reason::LimitExceeded(error) => limit_cause(error),
        other => route_cause(other),
    }
}

fn route_cause(reason: Reason) -> Cause {
    match reason {
        Reason::Unavailable(_) | Reason::Fenced(_) | Reason::WriterEpochStale(_) | Reason::NotSeat(_) => Cause::Unavailable,
        Reason::Busy(error) if error.code == rtdb_value::error::public::PARK_UNSETTLED.name() => Cause::Unavailable,
        Reason::Overloaded(_) => Cause::Overloaded,
        Reason::NotWriter(_) => Cause::NotWriter,
        Reason::Redirect(_) => Cause::Redirect,
        Reason::SealUnavailable(_) => Cause::SealUnavailable,
        Reason::Suspended(_) => Cause::Suspended,
        Reason::NotResident(_) => Cause::NotResident,
        other => placement_cause(other),
    }
}

fn placement_cause(reason: Reason) -> Cause {
    match reason {
        Reason::Moved(_) => Cause::Moved,
        Reason::SpanBusy(_) => Cause::SpanBusy,
        Reason::ReadOvertaken(_) => Cause::ReadOvertaken,
        Reason::Busy(error) => Cause::Busy(error.code),
        _ => Cause::Other,
    }
}

impl From<wire::Refusal> for ReadError {
    fn from(refusal: wire::Refusal) -> Self {
        // PrimaryRows sends no order and requests no work report.
        if !refusal_step::read_envelope(refusal.effect, refusal.recorded_cut.is_some(), refusal.work.len()) {
            return Self::Protocol("invalid Data.Read refusal envelope");
        }
        // A refusal may precede the read.
        let Some(reason) = refusal.reason else { return Self::Protocol("missing Data.Read refusal reason") };
        let cause = selection_cause(reason);
        refusal_step::diagnose(cause, ERASED_SINCE_BASIS.as_bytes())
    }
}

/// Read-specific meaning of RTDB's binary status detail, on either Flight SQL or Data.Read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadStatus {
    RowPageUnbounded,
    MessageSize,
    SelectionUnavailable,
    ErasedSinceBasis { message: Option<String> },
    Other { message: Option<String>, busy_code: Option<String> },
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
        fields::check::<Error>(bytes).map_err(|_| ReadError::Protocol("unread RTDB error detail"))?;
        let error = decode_error_bytes(bytes).map_err(|_| ReadError::Protocol("invalid RTDB error detail"))?;
        let error = crate::answers::logical(error);
        let busy_code = error.busy_code();
        match refusal_step::status(&error.kind, error.code.detail, busy_code.map(str::as_bytes), ERASED_SINCE_BASIS.as_bytes()) {
            refusal_step::Status::Unavailable => Ok(Self::SelectionUnavailable),
            refusal_step::Status::RowPageUnbounded => Ok(Self::RowPageUnbounded),
            refusal_step::Status::MessageSize => Ok(Self::MessageSize),
            refusal_step::Status::Erased => Ok(Self::ErasedSinceBasis { message: error.message }),
            refusal_step::Status::Other => {
                let busy_code = busy_code.map(str::to_owned);
                Ok(Self::Other { message: error.message, busy_code })
            }
        }
    }
}
