use crate::error::{Anomaly, IncorrectKind, Kind};

pub trait TokenPayload {
    const PURPOSE: &'static str;
    const MAX_BYTES: usize;

    fn invalid() -> Anomaly;
}

/// Distinct envelope purpose for typed derived-index read evidence.
pub struct DerivedReadToken;

impl TokenPayload for DerivedReadToken {
    const PURPOSE: &'static str = "rtdb.read/derived-witness/v1";
    const MAX_BYTES: usize = 16 * 1024;

    fn invalid() -> Anomaly {
        let kind = Kind::Incorrect(IncorrectKind::InvalidReadWitness);
        Anomaly::from_code(kind.code(), "The derived read witness is invalid or expired")
    }
}

/// An opaque work position for a typed section scan.
pub struct SectionCursorToken;

impl TokenPayload for SectionCursorToken {
    const PURPOSE: &'static str = "rtdb.read/section-cursor/v1";
    const MAX_BYTES: usize = 32 * 1024 * 1024;

    fn invalid() -> Anomaly {
        let kind = Kind::Incorrect(IncorrectKind::InvalidPredicate);
        Anomaly::from_code(kind.code(), "The section cursor does not match the retained read")
    }
}
