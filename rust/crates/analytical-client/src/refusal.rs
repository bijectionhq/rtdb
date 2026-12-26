use rtdb_value::{
    custody_observation::observed,
    error::{Anomaly, BusyKind, ERASED_SINCE_BASIS, IncorrectKind, Kind, NotFoundKind},
};
use rtdb_wire::{error::v1::Error, error_codec::decode_error_bytes, fields};

use crate::data::v1::{self as wire, custody::sent, refusal::{LimitKind, Reason}};

pub use rtdb_wire::error_codec::ERROR_HEADER;

/// A typed refusal from Data.Read, or a reply that cannot be used as an answer to the request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadError {
    Protocol(&'static str),
    SelectionUnavailable,
    ErasedSinceBasis,
    Unauthorized(&'static str),
    InvalidPredicate { code: String, detail: String },
    Unsupported(String),
    LimitExceeded { kind: i32, limit: Option<u64> },
    Transient(&'static str),
    Busy(String),
    Other,
}

impl ReadError {
    /// Only these bounds can be addressed by making the same page smaller.
    pub fn page_size_exceeded(&self) -> bool {
        matches!(self, Self::LimitExceeded { kind, .. }
            if matches!(LimitKind::try_from(*kind), Ok(LimitKind::PageBytes | LimitKind::MessageSize)))
    }
}

impl From<wire::Refusal> for ReadError {
    fn from(refusal: wire::Refusal) -> Self {
        // PrimaryRows sends no order and requests no work report.
        if refusal.effect != wire::refusal::Effect::NotApplied as i32
            || refusal.recorded_cut.is_some() || !refusal.work.is_empty()
        {
            return Self::Protocol("invalid Data.Read refusal envelope");
        }
        // A refusal may precede the read. Placed owner evidence has no single-log opening.
        if (refusal.edep_evidence.is_some() && observed(sent(refusal.edep_evidence.as_ref()), 0).is_err())
            || refusal.registry_owners.iter().any(|owner| owner.owner.is_none() || owner.edep_evidence.is_some())
        {
            return Self::Protocol("invalid custody evidence on a refusal");
        }
        let Some(reason) = refusal.reason else { return Self::Protocol("missing Data.Read refusal reason") };
        match reason {
            Reason::BasisRetired(_) | Reason::HistoryTruncated(_) | Reason::IncompleteHistory(_)
            | Reason::Gone(_) | Reason::UnknownTable(_) | Reason::CutRetired(_) | Reason::CutUnsealable(_)
            | Reason::Undone(_) => Self::SelectionUnavailable,
            Reason::Unauthorized(_) => Self::Unauthorized("unauthorized"),
            Reason::Forbidden(_) => Self::Unauthorized("forbidden"),
            Reason::InvalidPredicate(error) => Self::InvalidPredicate { code: error.code, detail: error.detail },
            Reason::Unsupported(error) => Self::Unsupported(error.feature),
            Reason::LimitExceeded(error) => match error.admitted_bound() {
                Ok(crate::limit::Bound::Ordinary { kind, limit }) => Self::LimitExceeded { kind: kind as i32, limit },
                Ok(crate::limit::Bound::Delivery { .. }) => Self::Protocol("feed item bound on a PrimaryRows read"),
                Err(_) => Self::Protocol("invalid Data.Read limit"),
            },
            Reason::Unavailable(_) => Self::Transient("unavailable"),
            Reason::Overloaded(_) => Self::Transient("overloaded"),
            Reason::NotWriter(_) => Self::Transient("not_writer"),
            Reason::Redirect(_) => Self::Transient("redirect"),
            Reason::SealUnavailable(_) => Self::Transient("seal_unavailable"),
            Reason::Suspended(_) => Self::Transient("suspended"),
            Reason::NotResident(_) => Self::Transient("not_resident"),
            Reason::Moved(_) => Self::Transient("moved"),
            Reason::SpanBusy(_) => Self::Transient("span_busy"),
            Reason::ReadOvertaken(_) => Self::ErasedSinceBasis,
            Reason::Busy(error) if error.code == ERASED_SINCE_BASIS.name => Self::ErasedSinceBasis,
            Reason::Busy(error) => Self::Busy(error.code),
            _ => Self::Other,
        }
    }
}

/// Read-specific meaning of RTDB's binary status detail, on either Flight SQL or Data.Read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadStatus {
    SelectionUnavailable,
    ErasedSinceBasis { message: Option<String> },
    Other { message: Option<String>, busy_code: Option<String> },
}

impl ReadStatus {
    /// Carry a read refusal through a Flight SQL proxy without changing its diagnostic name.
    pub fn encode_busy(name: &str, message: &str) -> Vec<u8> {
        let detail = Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), message)
            .with_busy_code(name.to_owned());
        rtdb_wire::error_codec::encode_error_bytes(&detail)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ReadError> {
        fields::check::<Error>(bytes).map_err(|_| ReadError::Protocol("unread RTDB error detail"))?;
        let error = decode_error_bytes(bytes).map_err(|_| ReadError::Protocol("invalid RTDB error detail"))?;
        if matches!(error.kind, Kind::Incorrect(IncorrectKind::UnknownBasis)
            | Kind::NotFound(NotFoundKind::NotFound | NotFoundKind::Database | NotFoundKind::Table
                | NotFoundKind::CutRetired | NotFoundKind::CutUnsealable | NotFoundKind::IncompleteHistory))
        {
            return Ok(Self::SelectionUnavailable);
        }
        let busy_code = error.busy_code().map(str::to_owned);
        if busy_code.as_deref() == Some(ERASED_SINCE_BASIS.name) {
            return Ok(Self::ErasedSinceBasis { message: error.message });
        }
        Ok(Self::Other { message: error.message, busy_code })
    }
}
