//! The census register a database head composes in its host registers (Pass B §3.4, TB-37; DEVIATIONS 1 and 2): a
//! filtered fork's birth census and the persisted census pages that hold the rows. The totals are the entry's index fold's:
//! the [`crate::history::IndexHead`] owns the live rows ([`super::LiveRows`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use prost::Message;
use rtdb_history::{Register, Section, SectionFamily};
use rtdb_value::schema::{Framed, Schema, SchemaId};
use rtdb_value::{error::{Anomaly, Result}, id::Iid, timestamp::Timestamp};

use super::{Aggregate, FilteredBirthCensus, Totals, census_step};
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
    pub(crate) filtered_birth: Option<Arc<FilteredBirthCensus>>,
    pub(crate) persisted: Vec<PersistedCensus>,
}

impl CensusHostRegister {
    pub fn filtered_birth(&self) -> Option<&FilteredBirthCensus> { self.filtered_birth.as_deref() }

    /// The persisted census pages that hold the rows, one per shard.
    pub fn persisted(&self) -> &[PersistedCensus] { &self.persisted }

    /// This register with a filtered fork's birth census.
    pub fn with_filtered_birth(mut self, census: FilteredBirthCensus) -> Self {
        self.filtered_birth = Some(Arc::new(census));
        self
    }

    /// Drops the totals of a filtered birth below `floor`, which no read at or above it needs.
    /// The birth's position stays: the version line of the fork starts after it.
    pub(crate) fn forget_below(&mut self, floor: Timestamp) {
        if let Some(birth) = self.filtered_birth.as_mut().filter(|birth| birth.time < floor) {
            Arc::make_mut(birth).aggregate = Aggregate::default();
        }
    }
}

impl Register<IndexHead> for CensusHostRegister {
    const FAMILIES: &'static [&'static str] = &[CensusSnapshot::NAME];
    const SNAPSHOT: &'static str = CENSUS_FOLD_SNAPSHOT_NAME;

    fn fold(&self, section: &Section, _: &IndexHead) -> Result<Self> {
        match SectionFamily::of(section.family()) {
            Some(SectionFamily::CensusSnapshot) => {
                Ok(Self { filtered_birth: self.filtered_birth.clone(), persisted: section.decode::<CensusSnapshot>()?.entries })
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
            filtered_birth: self.filtered_birth.as_deref().map(|birth| proto::FilteredBirthCensusEntry {
                position: Some(birth.position),
                time: Some(birth.time.0),
                aggregate: Some(aggregate_to_proto(&birth.aggregate)),
            }),
            persisted: persisted_to_proto(&self.persisted)?,
        }.encode_to_vec())
    }

    /// Refuses any absent field.
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::CensusFoldSnapshot::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        Ok(Self {
            filtered_birth: snapshot.filtered_birth.map(birth_from_proto).transpose()?.map(Arc::new),
            persisted: persisted_from_proto(snapshot.persisted)?,
        })
    }
}

fn birth_from_proto(birth: proto::FilteredBirthCensusEntry) -> Result<FilteredBirthCensus> {
    let (position, time) = match register_step::entry_start(birth.position, birth.time) {
        EntryStart::At { position, time } => (position, Timestamp(time)),
        EntryStart::NoPosition => return Err(invalid("A birth census requires its position")),
        EntryStart::NoTime => return Err(invalid("A birth census requires its time")),
    };
    let aggregate = aggregate_from_proto(birth.aggregate.ok_or_else(|| invalid("A birth census requires its aggregate"))?)?;
    Ok(FilteredBirthCensus { position, time, aggregate })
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
    use rtdb_value::coord::HOME_OWNER;

    fn one_row() -> Aggregate {
        let totals = Totals { live_keys: 1, logical_key_bytes: 2, logical_value_bytes: 3, index_bytes: 4 };
        Aggregate { tables: BTreeMap::from([(Iid([1; 16]), totals)]) }
    }

    fn born() -> CensusHostRegister {
        CensusHostRegister::default().with_filtered_birth(FilteredBirthCensus { position: 3, time: Timestamp(50), aggregate: one_row() })
    }

    #[test]
    fn a_census_register_round_trips_its_protobuf_snapshot_with_birth_and_pages() {
        let register = CensusHostRegister { persisted: vec![PersistedCensus { shard: HOME_OWNER, digest: [9; 32] }], ..born() };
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

    #[test]
    fn a_birth_census_below_the_floor_keeps_its_position_and_loses_its_totals() {
        let mut register = born();
        register.forget_below(Timestamp(50));
        assert_eq!(register, born());
        register.forget_below(Timestamp(51));
        let birth = register.filtered_birth().unwrap();
        assert_eq!((birth.position, &birth.aggregate), (3, &Aggregate::default()));
    }
}
