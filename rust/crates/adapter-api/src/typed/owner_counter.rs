use bytes::Bytes;
use rtdb_typed::owner_counter::{Add, Address, Key, Outcome, Settlement};
use rtdb_value::coord::Version;
use tonic::Status;

use crate::{status::field_refused, told::field::{Lack, Refused, present}};
use super::{invalid_request_status, proto};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod identity;

pub fn add_to_wire(add: &Add) -> proto::OwnerCounterAdd {
    proto::OwnerCounterAdd {
        window_end_micros: add.key.window_end_micros,
        scope: Bytes::copy_from_slice(&add.key.scope),
        close_at_micros: add.close_at_micros,
        amount: add.amount,
    }
}

pub fn add_from_wire(wire: &proto::OwnerCounterAdd) -> Result<Add, Status> {
    let add = Add {
        key: Key {
            window_end_micros: wire.window_end_micros,
            scope: wire.scope.to_vec(),
        },
        close_at_micros: wire.close_at_micros,
        amount: wire.amount,
    };
    if !add.valid() {
        return Err(invalid_request_status("Invalid owner counter add"));
    }
    Ok(add)
}

pub fn address_to_wire(address: &Address) -> proto::OwnerCounterAddress {
    let (database, owner, epoch, actor) = identity::write_identity(address.tenure, address.actor);
    proto::OwnerCounterAddress {
        database_id: Bytes::copy_from_slice(&database),
        owner,
        epoch,
        window_end_micros: address.key.window_end_micros,
        scope: Bytes::copy_from_slice(&address.key.scope),
        actor: Bytes::copy_from_slice(&actor),
    }
}

pub fn address_from_wire(wire: &proto::OwnerCounterAddress) -> Result<Address, Status> {
    let database = wire.database_id
        .as_ref()
        .try_into()
        .map_err(|_| invalid_request_status("Invalid counter database"))?;
    let actor = wire
        .actor
        .as_ref()
        .try_into()
        .map_err(|_| invalid_request_status("Invalid counter actor"))?;
    let key = Key {
        window_end_micros: wire.window_end_micros,
        scope: wire.scope.to_vec(),
    };
    let fields = (database, wire.owner, wire.epoch, actor);
    let (tenure, actor) = identity::read_identity(fields, key.valid()).map_err(|problem| match problem {
        identity::Problem::InvalidAddress => invalid_request_status("Invalid owner counter address"),
        identity::Problem::MissingOwner => field_refused(Refused { field: "owner_counter.owner", lack: Lack::Missing }),
    })?;
    Ok(Address { tenure, actor, key })
}

pub fn settlement_to_wire(settlement: &Settlement) -> proto::OwnerCounterSettlement {
    use proto::owner_counter_settlement::{Outcome as Wire, Retry};
    let outcome = match &settlement.outcome {
        Outcome::Retire => Wire::Retire(proto::Empty {}),
        Outcome::Retry {
            delay_micros,
            attempt,
        } => Wire::Retry(Retry {
            delay_micros: *delay_micros,
            attempt: *attempt,
        }),
        Outcome::Park { cause } => Wire::Park(cause.clone()),
    };
    proto::OwnerCounterSettlement {
        address: Some(address_to_wire(&settlement.address)),
        revision: settlement.revision.0,
        serving_owner: Some(settlement.serving_owner),
        outcome: Some(outcome),
    }
}

pub fn settlement_from_wire(wire: &proto::OwnerCounterSettlement) -> Result<Settlement, Status> {
    use proto::owner_counter_settlement::Outcome as Wire;
    let address = address_from_wire(
        wire.address
            .as_ref()
            .ok_or_else(|| invalid_request_status("Missing counter address"))?,
    )?;
    let outcome = match &wire.outcome {
        Some(Wire::Retire(_)) => Outcome::Retire,
        Some(Wire::Retry(retry)) => Outcome::Retry {
            delay_micros: retry.delay_micros,
            attempt: retry.attempt,
        },
        Some(Wire::Park(cause)) => Outcome::Park {
            cause: cause.clone(),
        },
        None => return Err(invalid_request_status("Missing counter settlement outcome")),
    };
    let settlement = Settlement {
        address,
        revision: Version(wire.revision),
        serving_owner: present("owner_counter.serving_owner", wire.serving_owner).map_err(field_refused)?,
        outcome,
    };
    if !settlement.valid() {
        return Err(invalid_request_status("Invalid counter settlement"));
    }
    if !settlement.waits_within_bound() {
        return Err(invalid_request_status("An owner counter is tried again within one hour"));
    }
    Ok(settlement)
}
