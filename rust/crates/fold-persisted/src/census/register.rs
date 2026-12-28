//! The host census register owns persisted census pages. The index head owns the live rows.

use std::collections::BTreeMap;

use prost::Message;
use rtdb_history::{Register, Section, SectionFamily};
use rtdb_storage_encoding::schema::{Framed, Schema, SchemaId};
use rtdb_storage_encoding::id::Iid;
use rtdb_value::error::{Anomaly, Result};

use super::{Aggregate, Totals, census_step};
use crate::{
    history::IndexHead,
    proto,
    schemas::{CENSUS_FOLD_SNAPSHOT_ID, CENSUS_FOLD_SNAPSHOT_NAME},
    sections::{CensusSnapshot, PersistedCensus, persisted_from_proto, persisted_to_proto},
};

#[path = "register_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod register_step;

use register_step::{EntryStart, StoredTotals};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CensusHostRegister {
    pub(crate) persisted: Vec<PersistedCensus>,
}

impl CensusHostRegister {
    /// The persisted census pages that hold the rows, one per shard.
    pub fn persisted(&self) -> &[PersistedCensus] { &self.persisted }
}

impl Register<IndexHead> for CensusHostRegister {
    const FAMILIES: &'static [&'static str] = &[CensusSnapshot::NAME];
    const SNAPSHOT: &'static str = CENSUS_FOLD_SNAPSHOT_NAME;

    fn fold(&self, section: &Section, _: &IndexHead) -> Result<Self> {
        match SectionFamily::of(section.family()) {
            Some(SectionFamily::CensusSnapshot) => {
                Ok(Self { persisted: section.decode::<CensusSnapshot>()?.entries })
            }
            _ => Err(Anomaly::from_code(
                crate::errors::INVALID_FOLD, format!("The census register does not claim {}", section.family()),
            )),
        }
    }

    fn snapshot(&self, _: &IndexHead) -> Result<Section> { Ok(Framed::encode(self)?) }

    fn restore(snapshot: &Section, _: &IndexHead) -> Result<Self> { snapshot.decode() }
}

impl Schema for CensusHostRegister {
    const NAME: &'static str = CENSUS_FOLD_SNAPSHOT_NAME;
    const ID: SchemaId = CENSUS_FOLD_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::CensusFoldSnapshot {
            persisted: persisted_to_proto(&self.persisted)?,
        }.encode_to_vec())
    }

    /// Refuses any absent field.
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::CensusFoldSnapshot::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        Ok(Self {
            persisted: persisted_from_proto(snapshot.persisted)?,
        })
    }
}

pub(super) fn aggregate_to_proto(aggregate: &Aggregate) -> proto::CensusAggregate {
    proto::CensusAggregate {
        tables: aggregate.tables.iter().map(|(id, totals)| proto::CensusTableTotals {
            table_id: Some(id.0.to_vec()),
            live_keys: Some(totals.live_keys),
            logical_key_bytes: Some(totals.logical_key_bytes),
            logical_value_bytes: Some(totals.logical_value_bytes),
            index_bytes: Some(totals.index_bytes),
        }).collect(),
    }
}

/// The aggregate a protobuf message carries, refusing an absent field, a table without a live row and one stated twice.
pub(super) fn aggregate_from_proto(aggregate: proto::CensusAggregate) -> Result<Aggregate> {
    let mut tables = BTreeMap::new();
    for entry in aggregate.tables {
        let id = entry.table_id.as_deref().and_then(rtdb_value::record_field::fixed::<16>)
            .ok_or_else(|| invalid("A census entry requires the 16-byte id of its table"))?;
        let totals = match register_step::stored_totals(
            entry.live_keys, entry.logical_key_bytes, entry.logical_value_bytes, entry.index_bytes,
        ) {
            StoredTotals::Whole { live_keys, key_bytes, value_bytes, index_bytes } => Totals {
                live_keys, logical_key_bytes: key_bytes, logical_value_bytes: value_bytes, index_bytes,
            },
            StoredTotals::NoLiveKeys => return Err(invalid("A census entry requires its live keys")),
            StoredTotals::NoKeyBytes => return Err(invalid("A census entry requires its key bytes")),
            StoredTotals::NoValueBytes => return Err(invalid("A census entry requires its value bytes")),
            StoredTotals::NoIndexBytes => return Err(invalid("A census entry requires its index bytes")),
        };
        if !census_step::holds_rows(totals.live_keys) { return Err(invalid("A census entry requires a live row")); }
        if tables.insert(Iid(id), totals).is_some() { return Err(invalid("A census states a table more than once")); }
    }
    Ok(Aggregate { tables })
}

pub(super) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SNAPSHOT, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::HOME_OWNER;

    fn one_row() -> Aggregate {
        let totals = Totals { live_keys: 1, logical_key_bytes: 2, logical_value_bytes: 3, index_bytes: 4 };
        Aggregate { tables: BTreeMap::from([(Iid([1; 16]), totals)]) }
    }

    #[test]
    fn a_census_register_round_trips_its_persisted_pages() {
        let register = CensusHostRegister { persisted: vec![PersistedCensus { shard: HOME_OWNER, digest: [9; 32] }] };
        assert_eq!(CensusHostRegister::try_decode(&register.encode().unwrap()).unwrap(), register);
    }

    #[test]
    fn a_stored_aggregate_that_states_a_table_twice_or_without_a_row_or_leaves_out_a_field_is_refused() {
        let whole = aggregate_to_proto(&one_row());
        let changed = |change: fn(&mut proto::CensusTableTotals)| {
            let mut refused = whole.clone();
            change(&mut refused.tables[0]);
            refused
        };
        let mut twice = whole.clone();
        twice.tables.push(whole.tables[0].clone());
        for refused in [
            twice,
            changed(|entry| entry.live_keys = Some(0)),
            changed(|entry| entry.table_id = None),
            changed(|entry| entry.live_keys = None),
            changed(|entry| entry.logical_key_bytes = None),
            changed(|entry| entry.logical_value_bytes = None),
            changed(|entry| entry.index_bytes = None),
        ] {
            assert!(aggregate_from_proto(refused).is_err());
        }
    }
}
