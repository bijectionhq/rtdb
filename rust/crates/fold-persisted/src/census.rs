mod fold;
mod timeline;

pub use fold::CensusFold;
pub(crate) use fold::{CensusSummary, Row, RowId};
pub use timeline::RowTimeline;
use timeline::Contribution;

use rtdb_format::{
    CUSTODY_GROUP_COLUMN, SystemColumn, census::CensusRegister,
    protected_row::{CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN},
    transit::encode_msgpack, transit_cell::{document_to_transit, value_to_transit},
};
use rtdb_keys::lineage::LineageKeys;
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Iid, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Totals {
    pub live_keys: u64,
    pub logical_key_bytes: u64,
    pub logical_value_bytes: u64,
    pub index_bytes: u64,
}

impl Totals {
    pub fn values(self) -> [u64; 4] {
        [self.live_keys, self.logical_key_bytes, self.logical_value_bytes, self.index_bytes]
    }

    fn checked(self, other: Self, combine: fn(u64, u64) -> Option<u64>) -> Result<Self> {
        let apply = |left, right| combine(left, right).ok_or_else(|| {
            Anomaly::fault("rtdb.census/totals-out-of-range", "A census counter is outside the unsigned 64-bit range")
        });
        Ok(Self {
            live_keys: apply(self.live_keys, other.live_keys)?,
            logical_key_bytes: apply(self.logical_key_bytes, other.logical_key_bytes)?,
            logical_value_bytes: apply(self.logical_value_bytes, other.logical_value_bytes)?,
            index_bytes: apply(self.index_bytes, other.index_bytes)?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowSize {
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub index_bytes: u64,
}

impl From<RowSize> for Totals {
    fn from(row: RowSize) -> Self {
        Self { live_keys: 1, logical_key_bytes: row.key_bytes, logical_value_bytes: row.value_bytes, index_bytes: row.index_bytes }
    }
}

/// A first moment modulo 2^128, including negative contributions from erases and signed counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Moment([u8; 16]);

impl Moment {
    pub fn value(self) -> u128 { u128::from_be_bytes(self.0) }

    pub fn to_be_bytes(self) -> [u8; 16] { self.0 }

    fn add(self, delta: u128) -> Self {
        Self(self.value().wrapping_add(delta).to_be_bytes())
    }

    fn change(self, before: i128, after: i128, at: Timestamp) -> Self {
        self.add(((after - before) as u128).wrapping_mul(at.0 as u128))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupTotals {
    pub totals: Totals,
    pub moments: [Moment; 4],
}

impl GroupTotals {
    fn transition(&mut self, next: Totals, at: Timestamp) {
        let before = self.totals.values();
        let after = next.values();
        for (index, moment) in self.moments.iter_mut().enumerate() {
            *moment = moment.change(i128::from(before[index]), i128::from(after[index]), at);
        }
        self.totals = next;
    }

    fn merge(self, shard: Self) -> Result<Self> {
        Ok(Self {
            totals: self.totals.checked(shard.totals, u64::checked_add)?,
            moments: std::array::from_fn(|index| self.moments[index].add(shard.moments[index].value())),
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CounterTotal {
    pub value: i64,
    pub moment: Moment,
}

impl CounterTotal {
    fn transition(&mut self, next: i64, at: Timestamp) {
        self.moment = self.moment.change(i128::from(self.value), i128::from(next), at);
        self.value = next;
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "AggregateWire")]
pub struct Aggregate {
    register: CensusRegister,
    totals: Vec<GroupTotals>,
    counters: Vec<CounterTotal>,
}

#[derive(Deserialize)]
struct AggregateWire {
    register: CensusRegister,
    totals: Vec<GroupTotals>,
    counters: Vec<CounterTotal>,
}

impl TryFrom<AggregateWire> for Aggregate {
    type Error = Anomaly;

    fn try_from(wire: AggregateWire) -> Result<Self> {
        let AggregateWire { register, totals, counters } = wire;
        if totals.len() != register.groups().len() + 1 || counters.len() != register.counters().len() {
            return Err(register_mismatch());
        }
        Ok(Self { register, totals, counters })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilteredBirthCensus {
    pub position: u64,
    pub time: Timestamp,
    pub aggregate: Aggregate,
}

impl Aggregate {
    pub fn empty(register: CensusRegister) -> Self {
        let totals = vec![GroupTotals::default(); register.groups().len() + 1];
        let counters = vec![CounterTotal::default(); register.counters().len()];
        Self { register, totals, counters }
    }

    pub fn register(&self) -> &CensusRegister { &self.register }

    pub fn groups(&self) -> impl ExactSizeIterator<Item = (&str, Totals)> {
        self.group_moments().map(|(name, group)| (name, group.totals))
    }

    pub fn group_moments(&self) -> impl ExactSizeIterator<Item = (&str, GroupTotals)> {
        self.register.groups().iter().zip(&self.totals).map(|(group, total)| (group.name.as_str(), *total))
    }

    pub fn ungrouped(&self) -> Totals { self.ungrouped_moments().totals }

    pub fn ungrouped_moments(&self) -> GroupTotals { self.totals[self.register.groups().len()] }

    pub fn counters(&self) -> impl ExactSizeIterator<Item = (&str, CounterTotal)> {
        self.register.counters().iter().zip(&self.counters).map(|(counter, total)| (counter.name.as_str(), *total))
    }

    fn bucket(&self, key: &[u8]) -> usize {
        self.register.groups().iter().position(|group| key.starts_with(&group.prefix))
            .unwrap_or(self.register.groups().len())
    }

    /// Moves one row's measured size at `key`, as a test recount does, here and in the writer.
    #[doc(hidden)]
    pub fn replace(&mut self, key: &[u8], before: Option<RowSize>, after: Option<RowSize>) -> Result<()> {
        self.replace_in(self.bucket(key), &[], before.map(Contribution::measured), after.map(Contribution::measured), Timestamp(0))
    }

    fn replace_in(
        &mut self, bucket: usize, counter_slots: &[u8], before: Option<Contribution>, after: Option<Contribution>, at: Timestamp,
    ) -> Result<()> {
        let group = self.totals.get_mut(bucket).ok_or_else(register_mismatch)?;
        let mut next = group.totals;
        if let Some(before) = before { next = next.checked(before.size.into(), u64::checked_sub)?; }
        if let Some(after) = after { next = next.checked(after.size.into(), u64::checked_add)?; }

        let delta = i128::from(after.map_or(0, |row| row.counter)) - i128::from(before.map_or(0, |row| row.counter));
        let counters = counter_slots.iter().map(|&slot| {
            let previous = self.counters.get(usize::from(slot)).ok_or_else(register_mismatch)?.value;
            let next = i64::try_from(i128::from(previous) + delta).map_err(|_| register_mismatch())?;
            Ok((usize::from(slot), next))
        }).collect::<Result<Vec<_>>>()?;
        group.transition(next, at);
        for (slot, next) in counters {
            self.counters[slot].transition(next, at);
        }
        Ok(())
    }

    fn remove_value_only(&mut self, bucket: usize, counter_slots: &[u8], before: Option<Contribution>) -> Result<()> {
        let Some(before) = before else { return Ok(()); };
        let group = self.totals.get_mut(bucket).ok_or_else(register_mismatch)?;
        let next = group.totals.checked(before.size.into(), u64::checked_sub)?;
        let delta = -i128::from(before.counter);
        let counters = counter_slots.iter().map(|&slot| {
            let previous = self.counters.get(usize::from(slot)).ok_or_else(register_mismatch)?.value;
            let next = i64::try_from(i128::from(previous) + delta).map_err(|_| register_mismatch())?;
            Ok((usize::from(slot), next))
        }).collect::<Result<Vec<_>>>()?;
        group.totals = next;
        for (slot, next) in counters {
            self.counters[slot].value = next;
        }
        Ok(())
    }

    fn zero_moments(&mut self) {
        for group in &mut self.totals {
            group.moments = [Moment::default(); 4];
        }
        for counter in &mut self.counters {
            counter.moment = Moment::default();
        }
    }

    pub fn merge(&mut self, shard: &Self) -> Result<()> {
        if self.register != shard.register {
            return Err(register_mismatch());
        }
        let totals = self.totals.iter().zip(&shard.totals)
            .map(|(&left, &right)| left.merge(right))
            .collect::<Result<_>>()?;
        let counters = self.counters.iter().zip(&shard.counters).map(|(left, right)| {
            let value = left.value.checked_add(right.value).ok_or_else(register_mismatch)?;
            Ok(CounterTotal { value, moment: left.moment.add(right.moment.value()) })
        }).collect::<Result<_>>()?;
        self.totals = totals;
        self.counters = counters;
        Ok(())
    }

    fn same_values(&self, other: &Self) -> bool {
        self.register == other.register
            && self.totals.iter().zip(&other.totals).all(|(left, right)| left.totals == right.totals)
            && self.counters.iter().zip(&other.counters).all(|(left, right)| left.value == right.value)
    }

    fn reset_moments(&mut self, at: Timestamp) {
        let mut start = Self::empty(self.register.clone());
        start.transition_to(self, at);
        *self = start;
    }

    fn transition_to(&mut self, next: &Self, at: Timestamp) {
        for (group, next) in self.totals.iter_mut().zip(&next.totals) {
            group.transition(next.totals, at);
        }
        for (counter, next) in self.counters.iter_mut().zip(&next.counters) {
            counter.transition(next.value, at);
        }
    }
}

fn register_mismatch() -> Anomaly {
    Anomaly::fault("rtdb.census/register-mismatch", "The census counters do not match the register declaration")
}

pub fn includes(table: &TableRef) -> bool {
    table.schema != rtdb_fold_core::temporal::time_map::SCHEMA
        && !rtdb_format::transaction_metadata::stores_expiring_transaction_metadata(table)
        && *table != crate::meta::store_rows::store_keys_table()
        && *table != crate::store::sizes::store_sizes_table()
        && *table != crate::meta::group_counts_table()
}

pub fn table_id(keys: &LineageKeys, table: &TableRef) -> Iid {
    keys.table(table).of_handle(b'C', b"census")
}

pub fn index_bytes(
    table: &TableRef,
    definition: Option<&crate::meta::BranchTable>,
    cells: &StructFields<Value>,
    key_bytes: u64,
) -> Result<u64> {
    if *table == crate::meta::store_rows::store_table() {
        return Ok(key_bytes);
    }
    let Some(definition) = definition else { return Ok(0); };
    let invalid = || Anomaly::fault("rtdb.census/invalid-row", "A live census row has no measurable key or value");
    let add = |total: &mut u64, bytes: u64| -> Result<()> {
        *total = total.checked_add(bytes).ok_or_else(invalid)?;
        Ok(())
    };
    let present = |column: &str| cells.get(column).filter(|value| !matches!(value, Value::Null | Value::Undefined));
    let mut total = 0u64;
    for index in definition.indexes.values() {
        let mut entry = 0u64;
        let mut complete = true;
        for column in index.columns() {
            let Some(value) = present(column) else {
                complete = false;
                break;
            };
            add(&mut entry, encode_msgpack(&value_to_transit(value)?)?.len() as u64)?;
        }
        if complete {
            add(&mut entry, key_bytes)?;
            add(&mut total, entry)?;
        }
    }
    for ranked in definition.ranked_indexes.values() {
        let mut entry = 0u64;
        let mut any = false;
        for column in &ranked.definition.columns {
            if let Some(value) = present(column) {
                any = true;
                add(&mut entry, encode_msgpack(&value_to_transit(value)?)?.len() as u64)?;
            }
        }
        if any {
            add(&mut entry, key_bytes)?;
            add(&mut total, entry)?;
        }
    }
    Ok(total)
}

pub fn measure(
    table: &TableRef,
    definition: Option<&crate::meta::BranchTable>,
    mut cells: StructFields<Value>,
) -> Result<(Vec<u8>, RowSize)> {
    let invalid = || Anomaly::fault("rtdb.census/invalid-row", "A live census row has no measurable key or value");
    let id = match cells.get("_id").ok_or_else(invalid)? {
        Value::Binary(key) | Value::FixedSizeBinary(key) => EntityId::Binary(key.clone()),
        value => value.owned_entity_id()?,
    };
    let mut integer = [0; 8];
    let (_, key) = id.handle_parts(&mut integer);
    let store = *table == crate::meta::store_rows::store_table();
    let key_bytes = key.len() as u64 + u64::from(!store);
    let index_bytes = index_bytes(table, definition, &cells, key_bytes)?;
    cells.remove("_id");
    let value_bytes = if store {
        match cells.get("v") {
            Some(Value::Binary(value)) => value.len() as u64,
            _ => return Err(invalid()),
        }
    } else {
        let protected = match cells.remove(CUSTODY_PAYLOAD_COLUMN) {
            Some(Value::Binary(envelope) | Value::FixedSizeBinary(envelope)) =>
                rtdb_unit_store::crypt::custody_payload_bytes(&envelope)?,
            None | Some(Value::Undefined) => 0,
            _ => return Err(invalid()),
        };
        for column in [SystemColumn::WrittenBasis.name(), CUSTODY_GROUP_COLUMN, CUSTODY_BINDING_COLUMN] {
            cells.remove(column);
        }
        cells.retain(|_, value| !matches!(value, Value::Undefined));
        (encode_msgpack(&document_to_transit(&cells)?)?.len() as u64)
            .checked_add(protected as u64).ok_or_else(invalid)?
    };
    Ok((key.to_vec(), RowSize { key_bytes, value_bytes, index_bytes }))
}

#[cfg(test)]
mod tests;
