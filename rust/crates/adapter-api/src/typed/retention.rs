//! The typed data-plane codec for a feed history pin and the pin register it is counted in.

use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinLimits, PinOccupancy, PinRegister, SettlesOn};
use rtdb_value::{coord::{DatabaseId, Version}, timestamp::Timestamp};
use tonic::Status;

use crate::{data::v1::{PinFeedRequest, PinRegister as WirePinRegister, PinRegisterClass}, status::invalid_request_status};

impl TryFrom<&PinFeedRequest> for FeedPinRequest {
    type Error = Status;

    fn try_from(request: &PinFeedRequest) -> Result<Self, Self::Error> {
        let database = DatabaseId::from_slice(&request.database_id)
            .ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))?;
        let until = request
            .until_micros
            .ok_or_else(|| invalid_request_status("missing adapter feed pin expiry"))?;
        let class = PinClass::from_number(request.pin_class)
            .map_err(|_| invalid_request_status("adapter feed pin must name its register class"))?;
        let admit_before = request
            .admit_before_micros
            .ok_or_else(|| invalid_request_status("adapter feed pin must name its admission window"))?;
        Ok(Self {
            database,
            client_id: request.pin_id,
            after: Version(request.after),
            until: Timestamp(until),
            class,
            admit_before: Timestamp(admit_before),
        })
    }
}

/// A feed pin's settling submission, before scoping its retry identity to the authenticated principal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FeedPinSettlement {
    pub retry_key: rtdb_value::retry_identity::RetryIdentity,
    pub on: SettlesOn,
    /// The instant by which the submission is ordered or never ([`rtdb_history::history_pin::PinSettling::fence`]).
    pub fence: Timestamp,
}

/// A feed pin's quota account, before scoping it to the authenticated principal: the holder's name for it and its quota.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FeedPinAccount {
    pub holder: Vec<u8>,
    pub quota: u32,
}

/// What a pin request arms: the submission whose receipt settles it and the quota account it is charged to.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FeedPinTerms {
    pub settlement: Option<FeedPinSettlement>,
    pub account: Option<FeedPinAccount>,
}

/// The terms a pin request arms. A settlement names a retry identity and which receipt frees the pin; an account names
/// a nonempty holder.
pub fn feed_pin_terms(request: &PinFeedRequest) -> Result<FeedPinTerms, Status> {
    let settlement = match &request.settlement {
        None => None,
        Some(settlement) => {
            let retry_key = super::submit::retry_key_from_wire(settlement.retry_key.as_ref())?;
            let on = SettlesOn::from_number(settlement.settles_on)
                .map_err(|_| invalid_request_status("adapter feed pin settlement must name the receipt that frees it"))?;
            let fence = settlement.fence_micros
                .ok_or_else(|| invalid_request_status("adapter feed pin settlement must name its submission's fence"))?;
            Some(FeedPinSettlement { retry_key, on, fence: Timestamp(fence) })
        }
    };
    let account = match &request.account {
        None => None,
        Some(account) if account.holder.is_empty() => return Err(invalid_request_status("adapter feed pin account must name its holder")),
        Some(account) => Some(FeedPinAccount { holder: account.holder.to_vec(), quota: account.quota }),
    };
    Ok(FeedPinTerms { settlement, account })
}

const CLASSES: [PinClass; 3] = [PinClass::Read, PinClass::Durable, PinClass::System];

impl From<PinRegister> for WirePinRegister {
    fn from(register: PinRegister) -> Self {
        let count = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
        Self {
            classes: CLASSES.into_iter().map(|class| PinRegisterClass {
                pin_class: class.number(),
                budget: count(register.limits.of(class)),
                live: count(register.occupancy.of_class(class)),
            }).collect(),
        }
    }
}

impl TryFrom<&WirePinRegister> for PinRegister {
    type Error = Status;

    /// Exactly one entry per class, in class order, never more live keys than its budget.
    fn try_from(register: &WirePinRegister) -> Result<Self, Self::Error> {
        let malformed = || invalid_request_status("a pin register names each class once, within its budget");
        let [read, durable, system] = register.classes.as_slice() else { return Err(malformed()) };
        for (entry, class) in [read, durable, system].into_iter().zip(CLASSES) {
            if PinClass::from_number(entry.pin_class).ok() != Some(class) || entry.live > entry.budget {
                return Err(malformed());
            }
        }
        let size = |n: u32| n as usize;
        Ok(Self {
            limits: PinLimits { read: size(read.budget), durable: size(durable.budget), system: size(system.budget) },
            occupancy: PinOccupancy { read: size(read.live), durable: size(durable.live), system: size(system.live) },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adapter_feed_pin_requires_a_database_id_and_deadline() {
        let mut request = PinFeedRequest::default();
        assert_eq!(
            FeedPinRequest::try_from(&request)
                .unwrap_err()
                .message(),
            "adapter database id must be 16 bytes"
        );
        request.database_id = bytes::Bytes::from_static(&[5; 16]);
        assert_eq!(
            FeedPinRequest::try_from(&request)
                .unwrap_err()
                .message(),
            "missing adapter feed pin expiry"
        );
        request.until_micros = Some(-1);
        assert_eq!(
            FeedPinRequest::try_from(&request)
                .unwrap_err()
                .message(),
            "adapter feed pin must name its register class"
        );
        request.pin_class = PinClass::Durable.number();
        assert_eq!(
            FeedPinRequest::try_from(&request)
                .unwrap_err()
                .message(),
            "adapter feed pin must name its admission window"
        );
        request.admit_before_micros = Some(-2);
        let decoded = FeedPinRequest::try_from(&request).unwrap();
        assert_eq!((decoded.until, decoded.class, decoded.admit_before), (Timestamp(-1), PinClass::Durable, Timestamp(-2)));
    }

    #[test]
    fn the_pin_register_round_trips_and_refuses_a_malformed_class_list() {
        let register = PinRegister {
            limits: rtdb_history::history_pin::DEFAULT_PIN_LIMITS,
            occupancy: PinOccupancy { read: 3, durable: 192, system: 1 },
        };
        let wire = WirePinRegister::from(register);
        assert_eq!(PinRegister::try_from(&wire).unwrap(), register);
        let mut swapped = wire.clone();
        swapped.classes.reverse();
        assert!(PinRegister::try_from(&swapped).is_err());
        let mut over = wire.clone();
        over.classes[0].live = over.classes[0].budget + 1;
        assert!(PinRegister::try_from(&over).is_err());
        assert!(PinRegister::try_from(&WirePinRegister::default()).is_err());
    }
}
