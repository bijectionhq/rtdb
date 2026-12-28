use prost::Message;
use rtdb_typed_model::{fence::FenceActor, owner_counter::Key};
use rtdb_storage_encoding::{coord::DatabaseId, schema::SchemaId};

use super::*;
use super::step::Action;
use crate::{history::snapshots::{malformed, SNAPSHOT}, proto, schemas::*};

pub fn encode_owner_counter_add(add: &Add) -> rtdb_tx_contract::fold::OwnerCounterAdd {
    rtdb_tx_contract::fold::OwnerCounterAdd {
        window_end_micros: add.key.window_end_micros,
        scope: add.key.scope.clone(),
        close_at_micros: add.close_at_micros,
        amount: add.amount,
    }
}

pub fn decode_owner_counter_add(wire: rtdb_tx_contract::fold::OwnerCounterAdd) -> Result<Add> {
    let add = Add {
        key: Key {
            window_end_micros: wire.window_end_micros,
            scope: wire.scope,
        },
        close_at_micros: wire.close_at_micros,
        amount: wire.amount,
    };
    if !add.valid() {
        return Err(invalid("Invalid owner counter add"));
    }
    Ok(add)
}

fn encode_tenure(tenure: Tenure) -> rtdb_tx_contract::fold::CounterTenure {
    let (database, owner, epoch) = step::write_tenure(tenure.database.0, tenure.owner, tenure.epoch);
    rtdb_tx_contract::fold::CounterTenure { database, owner, epoch }
}

fn decode_tenure(wire: Option<rtdb_tx_contract::fold::CounterTenure>) -> Result<Tenure> {
    let fields = wire.map(|wire| (wire.database, wire.owner, wire.epoch));
    let (database, owner, epoch) = step::read_tenure(fields).map_err(|fault| match fault {
        step::TenureFault::Missing => invalid("Missing owner counter tenure"),
        step::TenureFault::Database => invalid("Invalid owner counter database"),
    })?;
    Ok(Tenure {
        database: DatabaseId(database),
        owner: SNAPSHOT.required(owner, "the owner of a counter's tenure")?,
        epoch,
    })
}

fn encode_address(address: &Address) -> rtdb_tx_contract::fold::CounterAddress {
    rtdb_tx_contract::fold::CounterAddress {
        tenure: Some(encode_tenure(address.tenure)),
        window_end_micros: address.key.window_end_micros,
        scope: address.key.scope.clone(),
        actor: address.actor.digest().to_vec(),
    }
}

fn decode_actor(wire: Vec<u8>) -> Result<FenceActor> {
    let digest = wire
        .try_into()
        .map_err(|_| invalid("An owner counter names its actor"))?;
    Ok(FenceActor::new(digest))
}

fn decode_address(wire: Option<rtdb_tx_contract::fold::CounterAddress>) -> Result<Address> {
    let wire = wire.ok_or_else(|| invalid("Missing owner counter address"))?;
    let key = Key {
        window_end_micros: wire.window_end_micros,
        scope: wire.scope,
    };
    if !key.valid() {
        return Err(invalid("Invalid owner counter key"));
    }
    Ok(Address {
        tenure: decode_tenure(wire.tenure)?,
        actor: decode_actor(wire.actor)?,
        key,
    })
}

pub fn encode_owner_counter_settlement(settlement: &Settlement) -> rtdb_tx_contract::fold::OwnerCounterSettlement {
    use rtdb_tx_contract::fold::owner_counter_settlement::{Outcome as Wire, Retry};
    let action = match &settlement.outcome {
        Outcome::Retire => Action::Retire(()),
        Outcome::Retry { delay_micros, attempt } => Action::Retry { delay_micros: *delay_micros, attempt: *attempt },
        Outcome::Park { cause } => Action::Park(cause.clone()),
    };
    let outcome = match step::write_action(action) {
        Action::Retire(mark) => Wire::Retire(mark),
        Action::Retry { delay_micros, attempt } => Wire::Retry(Retry { delay_micros, attempt }),
        Action::Park(cause) => Wire::Park(cause),
    };
    rtdb_tx_contract::fold::OwnerCounterSettlement {
        address: Some(encode_address(&settlement.address)),
        revision: settlement.revision.0,
        serving_owner: Some(settlement.serving_owner),
        outcome: Some(outcome),
    }
}

pub fn decode_owner_counter_settlement(wire: rtdb_tx_contract::fold::OwnerCounterSettlement) -> Result<Settlement> {
    use rtdb_tx_contract::fold::owner_counter_settlement::Outcome as Wire;
    let field = wire.outcome.map(|field| match field {
        Wire::Retire(mark) => Action::Retire(mark),
        Wire::Retry(retry) => Action::Retry { delay_micros: retry.delay_micros, attempt: retry.attempt },
        Wire::Park(cause) => Action::Park(cause),
    });
    let outcome = match step::read_action(field).ok_or_else(|| invalid("Missing owner counter settlement outcome"))? {
        Action::Retire(()) => Outcome::Retire,
        Action::Retry { delay_micros, attempt } => Outcome::Retry { delay_micros, attempt },
        Action::Park(cause) => Outcome::Park { cause },
    };
    let settlement = Settlement {
        address: decode_address(wire.address)?,
        revision: Version(wire.revision),
        outcome,
        serving_owner: SNAPSHOT.required(wire.serving_owner, "the owner that serves a counter")?,
    };
    if !settlement.valid() {
        return Err(invalid("Invalid owner counter settlement"));
    }
    Ok(settlement)
}

impl Schema for OwnerCounterEdit {
    const NAME: &'static str = OWNER_COUNTER_EDIT_NAME;
    const ID: SchemaId = OWNER_COUNTER_EDIT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let edit = match &self.decision {
            CounterDecision::Add { actor, adds } => step::Edit::Add(
                actor.digest().to_vec(),
                adds.iter().map(encode_owner_counter_add).collect(),
            ),
            CounterDecision::Settle { settlement, witnessed_lo } => {
                step::Edit::Settle(encode_owner_counter_settlement(settlement), witnessed_lo.0)
            }
        };
        let (actor, adds, settlement, witnessed_lo_micros) = step::write_edit(edit);
        Ok(proto::OwnerCounterEdit {
            tenure: Some(encode_tenure(self.tenure)),
            adds,
            settlement,
            witnessed_lo_micros,
            actor,
        }
        .encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::OwnerCounterEdit::decode(bytes).map_err(malformed)?;
        let tenure = decode_tenure(wire.tenure)?;
        let decision = match step::edit(
            wire.actor,
            wire.adds,
            wire.settlement,
            wire.witnessed_lo_micros,
        ) {
            Some(step::Edit::Add(actor, adds)) => CounterDecision::Add {
                actor: decode_actor(actor)?,
                adds: adds
                    .into_iter()
                    .map(decode_owner_counter_add)
                    .collect::<Result<_>>()?,
            },
            Some(step::Edit::Settle(settlement, lo)) => CounterDecision::Settle {
                settlement: decode_owner_counter_settlement(settlement)?,
                witnessed_lo: Timestamp(lo),
            },
            None => return Err(invalid("Invalid owner counter edit")),
        };
        Ok(Self { tenure, decision })
    }
}

fn decode_image(wire: proto::owner_counter_snapshot::Image, close_at_micros: i64) -> Result<Image> {
    use proto::owner_counter_snapshot::image::State;
    let state = match wire.state {
        Some(State::Pending(pending)) => {
            let attempt = SNAPSHOT.required(pending.attempt, "the attempt of a pending counter")?;
            Some(step::Stored::Pending(pending.due_micros, attempt))
        }
        Some(State::Parked(cause)) => Some(step::Stored::Parked(cause)),
        Some(State::Retired(mark)) => Some(step::Stored::Retired(mark)),
        None => None,
    };
    let image = step::read_image(&wire.amount, state, close_at_micros, rtdb_typed_model::model::MAX_KEY_BYTES)
        .map_err(|fault| match fault {
            step::ImageFault::State => invalid("Invalid owner counter snapshot state"),
            step::ImageFault::Total => invalid("Invalid owner counter total"),
        })?;
    Ok(image)
}

fn decode_images(entries: Vec<proto::owner_counter_snapshot::Image>, close_at_micros: i64) -> Result<ValueLine<Image>> {
    let mut images: ValueLine<Image> = ValueLine::new();
    for wire in entries {
        let previous = images.last().map(|(version, image)| (version.0, matches!(image, Image::Pending { .. })));
        if !step::follows(previous, wire.version) {
            return Err(invalid("Invalid owner counter snapshot revision"));
        }
        let version = Version(wire.version);
        images.enter(version, decode_image(wire, close_at_micros)?);
    }
    Ok(images)
}

impl Schema for OwnerCounterSnapshot {
    const NAME: &'static str = OWNER_COUNTER_SNAPSHOT_NAME;
    const ID: SchemaId = OWNER_COUNTER_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        use proto::owner_counter_snapshot::{Counter, Image as Wire, Pending, image::State};
        Ok(proto::OwnerCounterSnapshot {
            counters: self
                .0
                .histories
                .iter()
                .map(|(address, history)| Counter {
                    address: Some(encode_address(address)),
                    close_at_micros: history.close_at_micros,
                    images: history
                        .images
                        .entries()
                        .iter()
                        .map(|(version, image)| {
                            let (amount, stored) = step::write_image(image);
                            let state = match stored {
                                step::Stored::Pending(due_micros, attempt) => State::Pending(Pending {
                                    due_micros,
                                    attempt: Some(attempt),
                                }),
                                step::Stored::Parked(cause) => State::Parked(cause),
                                step::Stored::Retired(mark) => State::Retired(mark),
                            };
                            Wire {
                                version: version.0,
                                amount,
                                state: Some(state),
                            }
                        })
                        .collect(),
                })
                .collect(),
        }
        .encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::OwnerCounterSnapshot::decode(bytes).map_err(malformed)?;
        let mut counters: BTreeMap<Address, History> = BTreeMap::new();
        for counter in wire.counters {
            let address = decode_address(counter.address)?;
            let close_at_micros = counter.close_at_micros;
            let previous = counters.last_key_value().map(|(key, _)| key.cmp(&address));
            step::snapshot_address(previous, address.key.window_end_micros, close_at_micros, counter.images.len())
                .map_err(|fault| match fault {
                    step::HistoryFault::Address => invalid("Invalid owner counter snapshot address"),
                    step::HistoryFault::Empty => invalid("Empty owner counter snapshot history"),
                })?;
            let images = decode_images(counter.images, close_at_micros)?;
            counters.insert(
                address,
                History {
                    close_at_micros,
                    images,
                },
            );
        }
        Ok(Self(Arc::new(Counters::from_histories(counters))))
    }
}
