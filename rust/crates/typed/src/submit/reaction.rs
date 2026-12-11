use rtdb_value::{
    error::{Anomaly, IncorrectKind, Kind, Result},
    place::Selector,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::model::{MAX_KEY_BYTES, TableName};

/// A half-open window over the same keyed hash used for a typed row's placement coordinate.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "(u32, u64)", into = "(u32, u64)")]
pub struct KeyHashRange {
    start: u32,
    end: u64,
}

impl KeyHashRange {
    pub fn new(start: u32, end: u64) -> Option<Self> {
        (u64::from(start) < end && end <= 1 << 32).then_some(Self { start, end })
    }

    pub fn start(self) -> u32 { self.start }
    pub fn end(self) -> u64 { self.end }
}

impl TryFrom<(u32, u64)> for KeyHashRange {
    type Error = &'static str;

    fn try_from((start, end): (u32, u64)) -> std::result::Result<Self, Self::Error> {
        Self::new(start, end).ok_or("The reaction hash range is outside the placement coordinate")
    }
}

impl From<KeyHashRange> for (u32, u64) {
    fn from(range: KeyHashRange) -> Self { (range.start, range.end) }
}

/// The immutable selection bound to a reaction enrollment.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReactionInterest {
    pub id: Uuid,
    pub table: TableName,
    pub members: Option<Selector>,
    pub range: Option<KeyHashRange>,
}

impl ReactionInterest {
    pub fn new(id: Uuid, table: TableName, members: Option<Selector>, range: Option<KeyHashRange>) -> Result<Self> {
        let interest = Self { id, table, members, range };
        interest.check()?;
        Ok(interest)
    }

    pub fn check(&self) -> Result<()> {
        let invalid = |message| Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message);
        if self.id.is_nil() { return Err(invalid("A reaction interest needs an id")); }
        if TableName::new(&self.table.schema, &self.table.name).is_none() {
            return Err(invalid("A reaction interest needs a typed table"));
        }
        if let Some(selector) = &self.members {
            selector.check().map_err(invalid)?;
            let valid = match selector {
                Selector::Places(places) => places.iter().all(|place| !place.is_empty() && place.len() <= MAX_KEY_BYTES),
                Selector::Family(family) => family.len() <= MAX_KEY_BYTES,
            };
            if !valid { return Err(invalid("The member selector exceeds the typed place bounds")); }
        }
        Ok(())
    }
}
