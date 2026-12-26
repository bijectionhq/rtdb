use bytes::Bytes;
use rtdb_typed::owner_counter::{Add, Address, Key, Outcome, Settlement};
use rtdb_value::coord::Version;
use tonic::Status;

use crate::{status::field_refused, told::field::{Lack, Refused, present}};
use super::{invalid_request_status, proto};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod identity;

#[path = "owner_counter_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owner_counter_step;
use owner_counter_step as step;

pub fn add_to_wire(add: &Add) -> proto::OwnerCounterAdd {
    let (window_end_micros, close_at_micros, amount) =
        step::add_fields(add.key.window_end_micros, add.close_at_micros, add.amount);
    proto::OwnerCounterAdd {
        window_end_micros,
        scope: Bytes::copy_from_slice(&add.key.scope),
        close_at_micros,
        amount,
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
    step::checked_addition(add.valid(), add).map_err(|()| invalid_request_status("Invalid owner counter add"))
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
        Outcome::Retry { delay_micros, attempt } => {
            let (delay_micros, attempt) = step::retry_fields(*delay_micros, *attempt);
            Wire::Retry(Retry { delay_micros, attempt })
        }
        Outcome::Park { cause } => Wire::Park(cause.clone()),
    };
    let (revision, serving_owner) = step::header(settlement.revision.0, settlement.serving_owner);
    let (address, outcome) = step::envelope(address_to_wire(&settlement.address), outcome);
    proto::OwnerCounterSettlement { address, revision, serving_owner, outcome }
}

pub fn settlement_from_wire(wire: &proto::OwnerCounterSettlement) -> Result<Settlement, Status> {
    use proto::owner_counter_settlement::Outcome as Wire;
    let address = step::required(wire.address.as_ref()).map_err(|()| invalid_request_status("Missing counter address"))?;
    let address = address_from_wire(address)?;
    let outcome = step::required(wire.outcome.as_ref())
        .map_err(|()| invalid_request_status("Missing counter settlement outcome"))?;
    let outcome = match outcome {
        Wire::Retire(_) => Outcome::Retire,
        Wire::Retry(retry) => Outcome::Retry { delay_micros: retry.delay_micros, attempt: retry.attempt },
        Wire::Park(cause) => Outcome::Park { cause: cause.clone() },
    };
    let settlement = Settlement {
        address,
        revision: Version(wire.revision),
        serving_owner: present("owner_counter.serving_owner", wire.serving_owner).map_err(field_refused)?,
        outcome,
    };
    step::settle(settlement.valid(), settlement.waits_within_bound()).map_err(|problem| match problem {
        step::Problem::Invalid => invalid_request_status("Invalid counter settlement"),
        step::Problem::TooLate => invalid_request_status("An owner counter is tried again within one hour"),
    })?;
    Ok(settlement)
}
