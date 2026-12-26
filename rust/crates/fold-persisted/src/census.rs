mod change;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod census_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counted;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counter_slots;
mod fold;
mod held;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hidden;
mod live;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod overwrite;
mod register;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restated;
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves every sum in range.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sums;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod summary;
mod timeline;

pub use change::{CountedChange, CountedPut, MeasuredImage};
pub use counted::{CensusEvent, NewestImage, Returned, census_counts, newest_image, predates_generation, returned};
pub use fold::CensusFold;
pub use hidden::{commit_version, hidden_by_drop};
#[cfg(verus_keep_ghost)]
pub use hidden::commit_of;
pub use live::LiveRows;
pub use register::CensusHostRegister;
pub(crate) use fold::{CensusSummary, Row, RowId};
pub use timeline::RowTimeline;
use timeline::Contribution;

use rtdb_format::SystemColumn;
use rtdb_value::census::CensusRegister;
use rtdb_value::canonical_size::{document_bytes, value_bytes};
use rtdb_keys::lineage::LineageKeys;
use rtdb_value::{
    error::{Anomaly, Result}, id::{EntityId, Iid, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value,
};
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

    fn four(self) -> sums::Four { self.values().into() }

    fn of(four: Option<sums::Four>) -> Result<Self> {
        let (live_keys, logical_key_bytes, logical_value_bytes, index_bytes) = four.ok_or_else(|| {
            Anomaly::from_code(crate::errors::TOTALS_OUT_OF_RANGE, "A census counter is outside the unsigned 64-bit range")
        })?;
        Ok(Self { live_keys, logical_key_bytes, logical_value_bytes, index_bytes })
    }

    fn plus(self, other: Self) -> Result<Self> { Self::of(sums::plus(self.four(), other.four())) }

    fn without(self, part: Self) -> Result<Self> { Self::of(sums::without(self.four(), part.four())) }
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
        Self(census_step::moments_together(self.value(), delta).to_be_bytes())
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
        for ((moment, before), after) in self.moments.iter_mut().zip(before).zip(next.values()) {
            *moment = moment.change(i128::from(before), i128::from(after), at);
        }
        self.totals = next;
    }

    fn merge(self, shard: Self) -> Result<Self> {
        let mut moments = self.moments;
        for (moment, shard) in moments.iter_mut().zip(shard.moments) { *moment = moment.add(shard.value()); }
        Ok(Self { totals: self.totals.plus(shard.totals)?, moments })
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
        if !census_step::fits_register(totals.len(), register.groups().len(), counters.len(), register.counters().len()) {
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

    #[allow(clippy::indexing_slicing, reason = "An aggregate holds one total past its groups; `AggregateWire` with another count is refused.")]
    pub fn ungrouped_moments(&self) -> GroupTotals { self.totals[self.register.groups().len()] }

    pub fn counters(&self) -> impl ExactSizeIterator<Item = (&str, CounterTotal)> {
        self.register.counters().iter().zip(&self.counters).map(|(counter, total)| (counter.name.as_str(), *total))
    }

    /// Moves one row's measured size, the row of `table` at storage key `key`, as a test recount does, here and in the
    /// writer.
    #[doc(hidden)]
    pub fn replace(&mut self, table: &TableRef, key: &[u8], before: Option<RowSize>, after: Option<RowSize>) -> Result<()> {
        let bucket = self.register.bucket(table, key);
        self.replace_in(bucket, &[], before.map(Contribution::measured), after.map(Contribution::measured), Timestamp(0))
    }

    fn replace_in(
        &mut self, bucket: usize, counter_slots: &[u8], before: Option<Contribution>, after: Option<Contribution>, at: Timestamp,
    ) -> Result<()> {
        let group = self.totals.get_mut(bucket).ok_or_else(register_mismatch)?;
        let mut next = group.totals;
        if let Some(before) = before { next = next.without(before.size.into())?; }
        if let Some(after) = after { next = next.plus(after.size.into())?; }

        let (left, comes) = (before.map(|row| row.counter), after.map(|row| row.counter));
        let counters = counter_slots.iter().map(|&slot| {
            let previous = self.counters.get(usize::from(slot)).ok_or_else(register_mismatch)?.value;
            let next = census_step::counter_after(previous, left, comes).ok_or_else(register_mismatch)?;
            Ok((usize::from(slot), next))
        }).collect::<Result<Vec<_>>>()?;
        group.transition(next, at);
        for (slot, next) in counters {
            self.counters.get_mut(slot).ok_or_else(register_mismatch)?.transition(next, at);
        }
        Ok(())
    }

    pub fn merge(&mut self, shard: &Self) -> Result<()> {
        if self.register != shard.register {
            return Err(register_mismatch());
        }
        let totals = self.totals.iter().zip(&shard.totals)
            .map(|(&left, &right)| left.merge(right))
            .collect::<Result<_>>()?;
        let counters = self.counters.iter().zip(&shard.counters).map(|(left, right)| {
            let value = census_step::counters_together(left.value, right.value).ok_or_else(register_mismatch)?;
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

    /// Whether both are equal but for the moments of the groups and counters of a table that `named` admits, and of the
    /// ungrouped rows, which can be of any table.
    fn same_but_for_moments_of(&self, other: &Self, named: impl Fn(&TableRef) -> bool) -> bool {
        let groups = self.register.groups().iter().map(|group| named(&group.table)).chain([true]);
        self.same_values(other)
            && self.totals.iter().zip(&other.totals).zip(groups).all(|((left, right), named)| census_step::agrees_or_excused(named, left == right))
            && self.register.counters().iter().zip(self.counters.iter().zip(&other.counters))
                .all(|(counter, (left, right))| census_step::agrees_or_excused(named(&counter.table), left == right))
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

pub(crate) fn register_mismatch() -> Anomaly {
    Anomaly::from_code(crate::errors::REGISTER_MISMATCH, "The census counters do not match the register declaration")
}

pub fn includes(table: &TableRef) -> bool {
    census_step::counts_table(
        table.schema == rtdb_fold_core::temporal::time_map::SCHEMA, *table == crate::history::group_counts_table(),
    )
}

pub fn table_id(keys: &LineageKeys, table: &TableRef) -> Iid {
    keys.table(table).of_handle(b'C', b"census")
}

fn unmeasurable() -> Anomaly {
    Anomaly::from_code(rtdb_catalog::errors::INVALID_ROW, "A live census row has no measurable key or value")
}

/// The weight of a row's cells in the columns of an index, and whether the index holds the row. An ordered index is read no
/// further than the first column without a value.
fn index_cells<'a>(columns: impl Iterator<Item = &'a str>, cells: &StructFields<Value>, ordered: bool) -> Result<(u64, bool)> {
    let (mut weight, mut present, mut asked) = (0, 0, 0);
    for column in columns {
        asked += 1;
        match cells.get(column).filter(|value| !matches!(value, Value::Null | Value::Undefined)) {
            Some(value) => {
                weight = census_step::weight_with(weight, value_bytes(value)?).ok_or_else(unmeasurable)?;
                present += 1;
            }
            None if ordered => break,
            None => {}
        }
    }
    Ok((weight, census_step::enters_index(ordered, present, asked)))
}

pub fn index_bytes(
    _table: &TableRef,
    definition: Option<&crate::meta::BranchTable>,
    cells: &StructFields<Value>,
    key_bytes: u64,
) -> Result<u64> {
    let Some(definition) = definition else { return Ok(0); };
    let with = |total: u64, (weight, entered): (u64, bool)|
        census_step::entries_with(total, weight, key_bytes, entered).ok_or_else(unmeasurable);
    let ordered = definition.indexes.values()
        .try_fold(0, |total, index| with(total, index_cells(index.columns(), cells, true)?))?;
    definition.side_indexes.values()
        .try_fold(ordered, |total, side| with(total, index_cells(side.columns.iter().map(String::as_str), cells, false)?))
}

/// The id of a live row. Its key is the binary value as it stands, or else what the value says of itself.
fn row_id(cells: &StructFields<Value>) -> Result<EntityId> {
    match cells.get("_id").ok_or_else(unmeasurable)? {
        Value::Binary(key) | Value::FixedSizeBinary(key) => Ok(EntityId::Binary(key.clone())),
        value => value.owned_entity_id(),
    }
}

pub fn measure(
    table: &TableRef,
    definition: Option<&crate::meta::BranchTable>,
    mut cells: StructFields<Value>,
) -> Result<(Vec<u8>, RowSize)> {
    let id = row_id(&cells)?;
    let mut integer = [0; 8];
    let (_, key) = id.handle_parts(&mut integer);
    let key_bytes = census_step::key_weight(key.len() as u64);
    let index_bytes = index_bytes(table, definition, &cells, key_bytes)?;
    cells.remove("_id");
    cells.remove(SystemColumn::WrittenBasis.name());
    // A stored document pads an omitted field as null, so the canonical document drops null as it drops an
    // omitted field, as the index measure does: the size is the same at authoring, reopen and every rewrite.
    cells.retain(|_, value| !matches!(value, Value::Undefined | Value::Null));
    let value_bytes = document_bytes(&cells)?;
    Ok((key.to_vec(), RowSize { key_bytes, value_bytes, index_bytes }))
}

#[cfg(test)]
mod tests;
