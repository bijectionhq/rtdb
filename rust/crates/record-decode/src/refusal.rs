use std::fmt;

use rtdb_source_state::{ApplyStatus, Position, RefusalCode, RefusalSummary, RtdbCheck};
use rtdb_value::error::Anomaly;

/// Typed value-admission refusal naming its code (`rtdb/source` family), upstream position,
/// field path, upstream type, and Amendment 9 [`ApplyStatus`] (Pass F §3.3, M16, Amendment 9).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: RefusalCode,
    pub position: Option<Position>,
    pub field_path: Vec<String>,
    pub upstream_type: Option<String>,
    pub apply_status: ApplyStatus,
    pub detail: String,
}

impl Refusal {
    /// Decode and admission refusals happen before write application, so they are always
    /// `ApplyStatus::NotApplied` (binding Amendment 9).
    pub fn new(code: RefusalCode, detail: impl Into<String>) -> Self {
        Self {
            code,
            position: None,
            field_path: Vec::new(),
            upstream_type: None,
            apply_status: ApplyStatus::NotApplied,
            detail: detail.into(),
        }
    }

    pub fn with_field(mut self, segment: impl Into<String>) -> Self {
        self.field_path.insert(0, segment.into());
        self
    }

    pub fn with_position(mut self, position: Position) -> Self {
        self.position = Some(position);
        self
    }

    pub fn with_upstream_type(mut self, ty: impl Into<String>) -> Self {
        self.upstream_type = Some(ty.into());
        self
    }

    pub fn with_apply_status(mut self, status: ApplyStatus) -> Self {
        self.apply_status = status;
        self
    }

    /// Payload-free persisted summary suitable for folding into `Halted(Refused(..))`.
    pub fn to_summary(&self) -> RefusalSummary {
        RefusalSummary {
            code: self.code,
            position: self.position.clone(),
            field_path: self.field_path.clone(),
            upstream_type: self.upstream_type.clone(),
            apply_status: self.apply_status,
        }
    }

    pub fn into_anomaly(self) -> Anomaly {
        let mut anomaly = Anomaly::from_code(self.code.anomaly_code(), self.detail);
        anomaly = anomaly.with_context(
            "apply_status",
            match self.apply_status {
                ApplyStatus::NotApplied => "NOT_APPLIED",
                ApplyStatus::MayHaveApplied => "MAY_HAVE_APPLIED",
            }
            .into(),
        );
        if !self.field_path.is_empty() {
            anomaly = anomaly.with_context("field_path", self.field_path.join(".").into());
        }
        if let Some(ty) = self.upstream_type {
            anomaly = anomaly.with_context("upstream_type", ty.into());
        }
        anomaly
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.code.as_code())?;
        if !self.field_path.is_empty() {
            write!(f, " at {}", self.field_path.join("."))?;
        }
        write!(f, ": {}", self.detail)
    }
}

impl std::error::Error for Refusal {}

/// Sealed error returned by pure [`Decoder`](crate::Decoder) implementations.
/// Value-admission refusals route through `RefusalPolicy` (`Halt | Quarantine`);
/// protocol faults (such as tuple/relation width mismatch, I10-19) always fault as `Protocol`
/// and are never quarantined.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodeError {
    Refusal(Refusal),
    Protocol {
        check: RtdbCheck,
        detail: String,
    },
}

impl DecodeError {
    pub fn protocol(check: RtdbCheck, detail: impl Into<String>) -> Self {
        Self::Protocol {
            check,
            detail: detail.into(),
        }
    }

    pub fn with_position(self, position: Position) -> Self {
        match self {
            Self::Refusal(r) => Self::Refusal(r.with_position(position)),
            other => other,
        }
    }

    pub fn with_field(self, segment: impl Into<String>) -> Self {
        match self {
            Self::Refusal(r) => Self::Refusal(r.with_field(segment)),
            other => other,
        }
    }
}

impl From<Refusal> for DecodeError {
    fn from(value: Refusal) -> Self {
        Self::Refusal(value)
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refusal(r) => fmt::Display::fmt(r, f),
            Self::Protocol { check, detail } => write!(f, "rtdb/source-protocol ({check:?}): {detail}"),
        }
    }
}

impl std::error::Error for DecodeError {}
