mod fold;
mod timeline;

pub use fold::CensusFold;
pub(crate) use fold::{CensusSummary, Row, RowId};
pub use timeline::RowTimeline;

use rtdb_format::{
    CUSTODY_GROUP_COLUMN, census::CensusRegister,
    protected_row::{CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN, WRITTEN_BASIS_COLUMN},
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
        if totals.len() != register.groups().len() + 1 {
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

    pub fn ungrouped(&self) -> Totals { self.totals[self.register.groups().len()] }

    fn bucket(&self, key: &[u8]) -> usize {
        self.register.groups().iter().position(|group| key.starts_with(&group.prefix))
            .unwrap_or(self.register.groups().len())
    }

    pub fn replace(&mut self, key: &[u8], before: Option<RowSize>, after: Option<RowSize>) -> Result<()> {
        self.replace_in(self.bucket(key), before, after)
    }

    fn replace_in(&mut self, bucket: usize, before: Option<RowSize>, after: Option<RowSize>) -> Result<()> {
        if before == after { return Ok(()); }
        let mut total = *self.totals.get(bucket).ok_or_else(register_mismatch)?;
        if let Some(before) = before { total = total.checked(before.into(), u64::checked_sub)?; }
        if let Some(after) = after { total = total.checked(after.into(), u64::checked_add)?; }
        self.totals[bucket] = total;
        Ok(())
    }

    pub fn merge(&mut self, shard: &Self) -> Result<()> {
        if self.register != shard.register {
            return Err(register_mismatch());
        }
        self.totals = self.totals.iter().zip(&shard.totals)
            .map(|(&left, &right)| left.checked(right, u64::checked_add))
            .collect::<Result<_>>()?;
        Ok(())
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
        for column in [WRITTEN_BASIS_COLUMN, CUSTODY_GROUP_COLUMN, CUSTODY_BINDING_COLUMN] {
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
