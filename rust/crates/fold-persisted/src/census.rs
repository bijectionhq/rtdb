mod change;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod census_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counted;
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
            Anomaly::from_code(crate::errors::TOTALS_OUT_OF_RANGE, "A census total is outside the unsigned 64-bit range")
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "AggregateWire")]
pub struct Aggregate {
    register: CensusRegister,
    totals: Vec<Totals>,
}

#[derive(Deserialize)]
struct AggregateWire {
    register: CensusRegister,
    totals: Vec<Totals>,
}

impl TryFrom<AggregateWire> for Aggregate {
    type Error = Anomaly;

    fn try_from(wire: AggregateWire) -> Result<Self> {
        let AggregateWire { register, totals } = wire;
        if !census_step::fits_register(totals.len(), register.groups().len()) {
            return Err(register_mismatch());
        }
        Ok(Self { register, totals })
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
        let totals = vec![Totals::default(); register.groups().len() + 1];
        Self { register, totals }
    }

    pub fn register(&self) -> &CensusRegister { &self.register }

    pub fn groups(&self) -> impl ExactSizeIterator<Item = (&str, Totals)> {
        self.register.groups().iter().zip(&self.totals).map(|(group, total)| (group.name.as_str(), *total))
    }

    #[allow(clippy::indexing_slicing, reason = "An aggregate holds one total past its groups; `AggregateWire` with another count is refused.")]
    pub fn ungrouped(&self) -> Totals { self.totals[self.register.groups().len()] }

    /// Moves one row's measured size, the row of `table` at storage key `key`, as a test recount does, here and in the
    /// writer.
    #[doc(hidden)]
    pub fn replace(&mut self, table: &TableRef, key: &[u8], before: Option<RowSize>, after: Option<RowSize>) -> Result<()> {
        let bucket = self.register.bucket(table, key);
        self.replace_in(bucket, before, after)
    }

    fn replace_in(&mut self, bucket: usize, before: Option<RowSize>, after: Option<RowSize>) -> Result<()> {
        let group = self.totals.get_mut(bucket).ok_or_else(register_mismatch)?;
        let mut next = *group;
        if let Some(before) = before { next = next.without(before.into())?; }
        if let Some(after) = after { next = next.plus(after.into())?; }
        *group = next;
        Ok(())
    }

    pub fn merge(&mut self, shard: &Self) -> Result<()> {
        if self.register != shard.register {
            return Err(register_mismatch());
        }
        self.totals = self.totals.iter().zip(&shard.totals).map(|(&left, &right)| left.plus(right)).collect::<Result<_>>()?;
        Ok(())
    }
}

pub(crate) fn register_mismatch() -> Anomaly {
    Anomaly::from_code(crate::errors::REGISTER_MISMATCH, "The census totals do not match the register declaration")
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
