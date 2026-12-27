//! The history holds reported by a retention floor clamp.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pin_step;
use pin_step::HoldingProblem;
use rtdb_history::history_pin::HoldingPins;
use rtdb_value::timestamp::Timestamp;
use rtdb_wire::status::Status;
use crate::{
    v1::tables::HoldingPins as WireHoldingPins,
    status::{field_refused, invalid_request_status},
    told::field::{Lack, Refused},
};

impl From<HoldingPins> for WireHoldingPins {
    fn from(holding: HoldingPins) -> Self {
        let (pins, time_micros, expires_micros) = pin_step::write_holding(holding.pins, holding.time.0, holding.expires.0);
        Self { name: holding.name, time_micros, expires_micros, pins }
    }
}

impl TryFrom<&WireHoldingPins> for HoldingPins {
    type Error = Status;

    fn try_from(holding: &WireHoldingPins) -> Result<Self, Self::Error> {
        let missing = |field| field_refused(Refused { field, lack: Lack::Missing });
        let (pins, time, expiry) = pin_step::read_holding(
            holding.name.len(), (holding.pins, holding.time_micros, holding.expires_micros),
        ).map_err(|problem| match problem {
            HoldingProblem::MissingCount => missing("holding_pins.pins"),
            HoldingProblem::EmptyHolding => invalid_request_status("holding pins name one of at least one"),
            HoldingProblem::MissingTime => missing("holding_pins.time_micros"),
            HoldingProblem::MissingExpiry => missing("holding_pins.expires_micros"),
        })?;
        Ok(Self { name: holding.name.clone(), time: Timestamp(time), expires: Timestamp(expiry), pins })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn holding_fields_refuse_in_wire_order_and_preserve_signed_times() {
        let mut wire = WireHoldingPins::default();
        assert_eq!(HoldingPins::try_from(&wire).unwrap_err().message(), "holding_pins.pins is missing");
        wire.pins = Some(1);
        assert_eq!(HoldingPins::try_from(&wire).unwrap_err().message(), "holding pins name one of at least one");
        wire.name = "feed".into();
        assert_eq!(HoldingPins::try_from(&wire).unwrap_err().message(), "holding_pins.time_micros is missing");
        wire.time_micros = Some(i64::MIN);
        assert_eq!(HoldingPins::try_from(&wire).unwrap_err().message(), "holding_pins.expires_micros is missing");
        wire.expires_micros = Some(0);
        let holding = HoldingPins::try_from(&wire).unwrap();
        assert_eq!((holding.time, holding.expires), (Timestamp(i64::MIN), Timestamp(0)));
        assert_eq!(WireHoldingPins::from(holding), wire);
    }
}
