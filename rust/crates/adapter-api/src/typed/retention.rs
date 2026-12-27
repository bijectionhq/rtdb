//! The typed data-plane codec for a feed history pin and the pin register it is counted in.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pin_step;
use pin_step::{HoldingProblem, SettlementProblem, count, size};

use rtdb_history::history_pin::{FeedPinRequest, HoldingPins, PinAccountOccupancy, PinClass, PinLimits, PinOccupancy, PinRegister, SettlesOn};
use rtdb_value::{coord::{DatabaseId, Version}, timestamp::Timestamp};
use rtdb_wire::status::Status;

use crate::{
    carried::{self, PinForm},
    data::v1::{
        HoldingPins as WireHoldingPins, PinAccount as WirePinAccount, PinFeedRequest, PinRegister as WirePinRegister, PinRegisterAccount, PinRegisterClass,
        ReadPinRegisterRequest,
    },
    status::{field_refused, invalid_request_status},
    told::field::{Lack, Refused, present},
};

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
        let PinForm { pin_id, after } = carried::pin(request);
        Ok(Self {
            database,
            client_id: present("pin_feed.pin_id", pin_id).map_err(field_refused)?,
            after: Version(present("pin_feed.after", after).map_err(field_refused)?),
            until: Timestamp(until),
            class,
        })
    }
}

/// A feed pin's settling submission, before scoping its retry identity to the authenticated principal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FeedPinSettlement {
    pub retry_key: rtdb_domain::retry_identity::RetryIdentity,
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
            let (on, fence) = pin_step::settlement(
                SettlesOn::from_number(settlement.settles_on).ok(), settlement.fence_micros,
            ).map_err(|problem| match problem {
                SettlementProblem::Receipt => invalid_request_status("adapter feed pin settlement must name the receipt that frees it"),
                SettlementProblem::Fence => invalid_request_status("adapter feed pin settlement must name its submission's fence"),
            })?;
            Some(FeedPinSettlement { retry_key, on, fence: Timestamp(fence) })
        }
    };
    let account = request.account.as_ref().map(feed_pin_account).transpose()?;
    Ok(FeedPinTerms { settlement, account })
}

/// A quota account as a pin or a register read names it: a nonempty holder and its quota.
pub fn feed_pin_account(account: &WirePinAccount) -> Result<FeedPinAccount, Status> {
    if !pin_step::named(account.holder.len()) {
        return Err(invalid_request_status("adapter feed pin account must name its holder"));
    }
    let quota = present("pin_account.quota", account.quota).map_err(field_refused)?;
    Ok(FeedPinAccount { holder: account.holder.to_vec(), quota })
}

/// The quota accounts a register read names (`ReadPinRegister`), in request order, before scoping each to the
/// authenticated principal as a pin's account is.
pub fn pin_register_accounts(request: &ReadPinRegisterRequest) -> Result<Vec<FeedPinAccount>, Status> {
    request.accounts.iter().map(feed_pin_account).collect()
}

const CLASSES: [PinClass; 3] = [PinClass::Read, PinClass::Durable, PinClass::System];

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

impl From<PinRegister> for WirePinRegister {
    fn from(register: PinRegister) -> Self {
        Self {
            classes: CLASSES.into_iter().map(|class| {
                let (pin_class, budget, live) = pin_step::write_class(
                    class.number(), register.limits.of(class), register.occupancy.of_class(class),
                );
                PinRegisterClass { pin_class, budget, live }
            }).collect(),
            accounts: register.accounts.into_iter().map(|account| PinRegisterAccount {
                holder: account.holder.into(),
                quota: account.quota,
                live: count(account.live),
            }).collect(),
            holding: register.holding.map(WireHoldingPins::from),
        }
    }
}

impl TryFrom<&WirePinRegister> for PinRegister {
    type Error = Status;

    /// Exactly one entry per class, in class order, and the accounts as answered. A class's or an account's live keys
    /// may exceed its budget while a handover is unsettled (`PinRegisterBudget`), so they are not bounded here.
    fn try_from(register: &WirePinRegister) -> Result<Self, Self::Error> {
        let malformed = || invalid_request_status("a pin register names each class once, in class order");
        let (read, durable, system) = pin_step::class_rows(&register.classes).ok_or_else(malformed)?;
        let counts = |class: &PinRegisterClass| (class.pin_class, class.budget, class.live);
        let (limits, live) = pin_step::read_classes(
            counts(read), counts(durable), counts(system),
            (PinClass::Read.number(), PinClass::Durable.number(), PinClass::System.number()),
        ).ok_or_else(malformed)?;
        Ok(Self {
            limits: PinLimits { read: limits.0, durable: limits.1, system: limits.2 },
            occupancy: PinOccupancy { read: live.0, durable: live.1, system: live.2 },
            accounts: register.accounts.iter().map(|account| PinAccountOccupancy {
                holder: account.holder.to_vec(),
                quota: account.quota,
                live: size(account.live),
            }).collect(),
            holding: register.holding.as_ref().map(HoldingPins::try_from).transpose()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_counts_saturate_and_holdings_require_a_name_and_a_pin() {
        let limit = u32::MAX as usize;
        for n in [0, 1, limit - 1, limit, usize::MAX] {
            assert_eq!(size(count(n)), n.min(limit));
        }
        assert!(!pin_step::holding(0, 1));
        assert!(!pin_step::holding(1, 0));
        assert!(pin_step::holding(1, 1));
    }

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

    #[test]
    fn settlement_receipt_precedes_fence_and_zero_is_explicit() {
        let key = rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap();
        let mut request = PinFeedRequest {
            settlement: Some(crate::data::v1::PinSettlement {
                retry_key: Some(super::super::retry_key_to_wire(&key)), ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(feed_pin_terms(&request).unwrap_err().message(), "adapter feed pin settlement must name the receipt that frees it");
        request.settlement.as_mut().unwrap().settles_on = SettlesOn::Refusal.number();
        assert_eq!(feed_pin_terms(&request).unwrap_err().message(), "adapter feed pin settlement must name its submission's fence");
        request.settlement.as_mut().unwrap().fence_micros = Some(0);
        assert_eq!(feed_pin_terms(&request).unwrap().settlement, Some(FeedPinSettlement {
            retry_key: key, on: SettlesOn::Refusal, fence: Timestamp(0),
        }));
    }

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
        assert_eq!(FeedPinRequest::try_from(&request).unwrap_err().message(), "pin_feed.pin_id is missing");
        request.pin_id = Some(0);
        assert_eq!(FeedPinRequest::try_from(&request).unwrap_err().message(), "pin_feed.after is missing");
        request.after = Some(0);
        let decoded = FeedPinRequest::try_from(&request).unwrap();
        assert_eq!((decoded.client_id, decoded.after), (0, Version(0)));
        assert_eq!((decoded.until, decoded.class), (Timestamp(-1), PinClass::Durable));
    }

    #[test]
    fn the_pin_register_round_trips_and_refuses_a_malformed_class_list() {
        let register = PinRegister {
            limits: rtdb_history::history_pin::DEFAULT_PIN_LIMITS,
            occupancy: PinOccupancy { read: 3, durable: 192, system: 1 },
            accounts: vec![PinAccountOccupancy { holder: b"orders".to_vec(), quota: 4, live: 2 }],
            holding: Some(HoldingPins { name: "feed".into(), time: Timestamp(-5), expires: Timestamp(9), pins: 196 }),
        };
        let wire = WirePinRegister::from(register.clone());
        assert_eq!(PinRegister::try_from(&wire).unwrap(), register);
        for change in [
            (|pins| pins.pins = None) as fn(&mut WireHoldingPins), |pins| pins.pins = Some(0), |pins| pins.time_micros = None,
            |pins| pins.expires_micros = None, |pins| pins.name.clear(),
        ] {
            let mut wire = wire.clone();
            change(wire.holding.as_mut().unwrap());
            assert!(PinRegister::try_from(&wire).is_err());
        }
        let mut duplicate = wire.clone();
        duplicate.classes[2].pin_class = PinClass::Durable.number();
        assert!(PinRegister::try_from(&duplicate).is_err());
        let mut swapped = wire.clone();
        swapped.classes.reverse();
        assert!(PinRegister::try_from(&swapped).is_err());
        let mut extra = wire.clone();
        extra.classes.push(wire.classes[0].clone());
        assert!(PinRegister::try_from(&extra).is_err());
        assert!(PinRegister::try_from(&WirePinRegister::default()).is_err());
    }

    /// `PinRegisterBudget`: during an unsettled handover a full class holds its budget plus one live key, and the
    /// register an operator reads says so.
    #[test]
    fn a_register_holding_an_unsettled_handover_decodes() {
        let mut wire = WirePinRegister::from(PinRegister {
            limits: rtdb_history::history_pin::DEFAULT_PIN_LIMITS,
            occupancy: PinOccupancy { read: 0, durable: 192, system: 0 },
            accounts: vec![PinAccountOccupancy { holder: b"orders".to_vec(), quota: 1, live: 2 }],
            holding: None,
        });
        wire.classes[1].live = wire.classes[1].budget + 1;
        let register = PinRegister::try_from(&wire).unwrap();
        assert_eq!(register.occupancy.durable, 193);
        assert_eq!(register.accounts[0].live, 2);
    }

    #[test]
    fn a_register_read_names_each_account_by_a_nonempty_holder() {
        let account = |holder: &'static [u8]| WirePinAccount { holder: bytes::Bytes::from_static(holder), quota: Some(3) };
        let request = ReadPinRegisterRequest { accounts: vec![account(b"orders"), account(b"invoices")], ..Default::default() };
        let accounts = pin_register_accounts(&request).unwrap();
        assert_eq!(accounts.iter().map(|account| account.holder.as_slice()).collect::<Vec<_>>(), [&b"orders"[..], b"invoices"]);
        let empty = ReadPinRegisterRequest { accounts: vec![account(b"")], ..Default::default() };
        assert!(pin_register_accounts(&empty).is_err());
        let silent = WirePinAccount { quota: None, ..account(b"orders") };
        assert_eq!(feed_pin_account(&silent).unwrap_err().message(), "pin_account.quota is missing");
    }
}
