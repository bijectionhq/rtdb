mod timeline;

pub use timeline::RowTimeline;

use rtdb_format::census::CensusRegister;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
        if before == after { return Ok(()); }
        let bucket = self.bucket(key);
        let mut total = self.totals[bucket];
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

#[cfg(test)]
mod tests;
