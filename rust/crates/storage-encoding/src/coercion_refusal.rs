//! Numeric and calendar coercions report the same refusal at every admission point.

use {crate::coercion::Refusal, rtdb_value::{
    error::{Anomaly, Code},
    errors::{INVALID_DATE, OVERFLOW_ERROR, UNSIGNED_RANGE},
}};
use crate::errors_step;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
impl Refusal {
    pub open spec fn declared_code(self) -> Code {
        match self {
            Self::Overflow => OVERFLOW_ERROR,
            Self::AboveSigned => UNSIGNED_RANGE,
            Self::OutsideCalendar => INVALID_DATE,
        }
    }
}

impl vstd::std_specs::convert::FromSpecImpl<Refusal> for Anomaly {
    open spec fn obeys_from_spec() -> bool { false }
    closed spec fn from_spec(v: Refusal) -> Self { arbitrary() }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Refusal {
    /// The one code of a refusal, whichever door gives it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.declared_code()))]
    pub fn code(self) -> Code {
        errors_step::by_refusal(self, OVERFLOW_ERROR, UNSIGNED_RANGE, INVALID_DATE)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Overflow => "data exception - overflow error"@,
        Self::AboveSigned => "The value is above the largest signed integer of its width"@,
        Self::OutsideCalendar => "Date is outside the ISO proleptic Gregorian calendar"@,
    }))]
    fn message(self) -> &'static str {
        errors_step::by_refusal(
            self,
            "data exception - overflow error",
            "The value is above the largest signed integer of its width",
            "Date is outside the ISO proleptic Gregorian calendar",
        )
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.raised_by(self.declared_code()), out.message is Some,
    ))]
    fn anomaly(self) -> Anomaly {
        Anomaly::from_code(self.code(), self.message())
    }
}

impl From<crate::coercion::Refusal> for rtdb_value::error::Anomaly {
    fn from(refusal: crate::coercion::Refusal) -> Self { refusal.anomaly() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coercion_refusals_keep_their_distinct_codes_and_messages() {
        for (refusal, code, message) in [
            (Refusal::Overflow, OVERFLOW_ERROR, "data exception - overflow error"),
            (Refusal::AboveSigned, UNSIGNED_RANGE, "The value is above the largest signed integer of its width"),
            (Refusal::OutsideCalendar, INVALID_DATE, "Date is outside the ISO proleptic Gregorian calendar"),
        ] {
            let failure = Anomaly::from(refusal);
            assert_eq!(failure.code, code);
            assert_eq!(failure.kind, code.kind);
            assert_eq!(failure.message.as_deref(), Some(message));
        }
    }
}
