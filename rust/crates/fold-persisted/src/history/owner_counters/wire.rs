use prost::Message;
use rtdb_typed::{fence::FenceActor, owner_counter::Key};
use rtdb_value::{coord::DatabaseId, schema::SchemaId};

use super::*;
use crate::{history::snapshots::{malformed, SNAPSHOT}, proto, schemas::*};

pub fn encode_owner_counter_add(add: &Add) -> proto::OwnerCounterAdd {
    proto::OwnerCounterAdd {
        window_end_micros: add.key.window_end_micros,
        scope: add.key.scope.clone(),
        close_at_micros: add.close_at_micros,
        amount: add.amount,
    }
}

pub fn decode_owner_counter_add(wire: proto::OwnerCounterAdd) -> Result<Add> {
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

fn encode_tenure(tenure: Tenure) -> proto::CounterTenure {
    proto::CounterTenure {
        database: tenure.database.0.to_vec(),
        owner: Some(tenure.owner),
        epoch: tenure.epoch,
    }
}

fn decode_tenure(wire: Option<proto::CounterTenure>) -> Result<Tenure> {
    let wire = wire
        .filter(|wire| wire.epoch > 0)
        .ok_or_else(|| invalid("Missing owner counter tenure"))?;
    let database = DatabaseId(
        wire.database
            .try_into()
            .map_err(|_| invalid("Invalid owner counter database"))?,
    );
    Ok(Tenure {
        database,
        owner: SNAPSHOT.required(wire.owner, "the owner of a counter's tenure")?,
        epoch: wire.epoch,
    })
}

fn encode_address(address: &Address) -> proto::CounterAddress {
    proto::CounterAddress {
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

fn decode_address(wire: Option<proto::CounterAddress>) -> Result<Address> {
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

pub fn encode_owner_counter_settlement(settlement: &Settlement) -> proto::OwnerCounterSettlement {
    use proto::owner_counter_settlement::{Outcome as Wire, Retry};
    let outcome = match &settlement.outcome {
        Outcome::Retire => Wire::Retire(true),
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
        address: Some(encode_address(&settlement.address)),
        revision: settlement.revision.0,
        serving_owner: Some(settlement.serving_owner),
        outcome: Some(outcome),
    }
}

pub fn decode_owner_counter_settlement(wire: proto::OwnerCounterSettlement) -> Result<Settlement> {
    use proto::owner_counter_settlement::Outcome as Wire;
    let outcome = match wire.outcome {
        Some(Wire::Retire(true)) => Outcome::Retire,
        Some(Wire::Retry(retry)) => Outcome::Retry {
            delay_micros: retry.delay_micros,
            attempt: retry.attempt,
        },
        Some(Wire::Park(cause)) => Outcome::Park { cause },
        Some(Wire::Retire(false)) | None => {
            return Err(invalid("Missing owner counter settlement outcome"));
        }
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
        let (actor, adds, settlement, witnessed_lo_micros) = match &self.decision {
            CounterDecision::Add { actor, adds } => (
                Some(actor.digest().to_vec()),
                adds.iter().map(encode_owner_counter_add).collect(),
                None,
                None,
            ),
            CounterDecision::Settle {
                settlement,
                witnessed_lo,
            } => (
                None,
                Vec::new(),
                Some(encode_owner_counter_settlement(settlement)),
                Some(witnessed_lo.0),
            ),
        };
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
            wire.adds.is_empty(),
            wire.settlement,
            wire.witnessed_lo_micros,
        ) {
            Some(step::Edit::Add(actor)) => CounterDecision::Add {
                actor: decode_actor(actor)?,
                adds: wire
                    .adds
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
                            let (amount, state) = match image {
                                Image::Pending {
                                    amount,
                                    due_micros,
                                    attempt,
                                } => (
                                    amount.to_be_bytes().to_vec(),
                                    State::Pending(Pending {
                                        due_micros: *due_micros,
                                        attempt: Some(*attempt),
                                    }),
                                ),
                                Image::Parked { amount, cause } => {
                                    (amount.to_be_bytes().to_vec(), State::Parked(cause.clone()))
                                }
                                Image::Retired => (Vec::new(), State::Retired(true)),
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
        use proto::owner_counter_snapshot::image::State;
        let wire = proto::OwnerCounterSnapshot::decode(bytes).map_err(malformed)?;
        let mut counters = BTreeMap::new();
        for counter in wire.counters {
            let address = decode_address(counter.address)?;
            let close_at_micros = counter.close_at_micros;
            if close_at_micros <= address.key.window_end_micros
                || counters
                    .last_key_value()
                    .is_some_and(|(previous, _)| previous >= &address)
            {
                return Err(invalid("Invalid owner counter snapshot address"));
            }
            let mut images: ValueLine<Image> = ValueLine::new();
            for wire in counter.images {
                if wire.version == 0
                    || images.last().is_some_and(|(previous, image)| {
                        previous.0 >= wire.version
                            || matches!(image, Image::Retired | Image::Parked { .. })
                    })
                {
                    return Err(invalid("Invalid owner counter snapshot revision"));
                }
                let amount = || -> Result<u128> {
                    let bytes = wire
                        .amount
                        .as_slice()
                        .try_into()
                        .map_err(|_| invalid("Invalid owner counter total"))?;
                    let total = u128::from_be_bytes(bytes);
                    if total == 0 {
                        return Err(invalid("Invalid owner counter total"));
                    }
                    Ok(total)
                };
                let image = match wire.state {
                    Some(State::Pending(pending)) => {
                        let attempt = SNAPSHOT.required(pending.attempt, "the attempt of a pending counter")?;
                        if pending.due_micros <= 0 || (attempt == 0 && pending.due_micros != close_at_micros) {
                            return Err(invalid("Invalid owner counter snapshot state"));
                        }
                        Image::Pending {
                            amount: amount()?,
                            attempt,
                            due_micros: pending.due_micros,
                        }
                    }
                    Some(State::Parked(cause))
                        if !cause.is_empty() && cause.len() <= rtdb_typed::model::MAX_KEY_BYTES =>
                    {
                        Image::Parked {
                            amount: amount()?,
                            cause,
                        }
                    }
                    Some(State::Retired(true)) if wire.amount.is_empty() => Image::Retired,
                    _ => return Err(invalid("Invalid owner counter snapshot state")),
                };
                images.enter(Version(wire.version), image);
            }
            if images.is_empty() {
                return Err(invalid("Empty owner counter snapshot history"));
            }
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
