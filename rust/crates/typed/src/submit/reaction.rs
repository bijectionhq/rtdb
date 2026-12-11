use rtdb_history::row_deadline::RowAddress;
use rtdb_value::{
    coord::Version,
    id::TableRef,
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

/// Decodes the nonzero UUID shared by reaction enrollment and custody addresses.
pub fn reaction_id(bytes: &[u8]) -> Option<Uuid> {
    Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil())
}

/// The R63 row address reserved for a reaction wake.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ReactionAddress(RowAddress);

impl ReactionAddress {
    const PREFIX: [u8; 2] = u16::MAX.to_be_bytes();

    pub fn new(table: TableRef, place: &[u8], interest: Uuid) -> Option<Self> {
        if place.is_empty() || place.len() > MAX_KEY_BYTES || interest.is_nil() { return None; }
        let mut row_key = Self::prefix(interest);
        row_key.extend_from_slice(place);
        Some(Self(RowAddress { table, row_key }))
    }

    pub fn prefix(interest: Uuid) -> Vec<u8> {
        let mut key = Self::PREFIX.to_vec();
        key.extend_from_slice(interest.as_bytes());
        key
    }

    pub fn parts(row_key: &[u8]) -> Option<(&[u8], Uuid)> {
        let (id, place) = row_key.strip_prefix(Self::PREFIX.as_slice())?.split_at_checked(16)?;
        let interest = reaction_id(id)?;
        (!place.is_empty() && place.len() <= MAX_KEY_BYTES).then_some((place, interest))
    }

    pub fn row(&self) -> &RowAddress { &self.0 }
}

/// An enrollment edit or guarded advance of one member's consumer cursor.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum ReactionMutation {
    Enroll(ReactionInterest),
    Withdraw(Uuid),
    Advance { interest: Uuid, place: Vec<u8>, event: Uuid, through: Version },
}

impl ReactionMutation {
    pub fn id(&self) -> Uuid {
        match self {
            Self::Enroll(interest) => interest.id,
            Self::Withdraw(id) | Self::Advance { interest: id, .. } => *id,
        }
    }

    pub fn check(&self) -> Result<()> {
        let valid = match self {
            Self::Enroll(interest) => return interest.check(),
            Self::Withdraw(id) => !id.is_nil(),
            Self::Advance { interest, place, event, .. } =>
                !interest.is_nil() && !event.is_nil() && !place.is_empty() && place.len() <= MAX_KEY_BYTES,
        };
        if !valid {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid reaction interest, place, or event id"));
        }
        Ok(())
    }
}
