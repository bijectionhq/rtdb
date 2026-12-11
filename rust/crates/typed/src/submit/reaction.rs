use rtdb_history::{fork_filter::ForkFilter, row_deadline::RowAddress};
use rtdb_value::{
    coord::Version,
    id::TableRef,
    error::{Anomaly, BusyKind, ConflictKind, ForbiddenKind, IncorrectKind, Kind, Result},
    hash::Digest,
    labels::ReaderScope,
    place::Selector,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::model::{MAX_KEY_BYTES, TableName};

mod decision;
pub use decision::{EnrollmentEdit, InterestIndex, ReactionDecision, ReactionRegistry, ReactionSlotEdit};

pub const MAX_OWNER_INTERESTS: u32 = 32;
pub const MAX_DATABASE_INTERESTS: u32 = 256;

pub fn require_stock(owner: u32, database: u32) -> Result<()> {
    if owner >= MAX_OWNER_INTERESTS || database >= MAX_DATABASE_INTERESTS {
        return Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "The reaction enrollment quota is full"));
    }
    Ok(())
}

pub fn require_read_scope(scope: Option<&ReaderScope>) -> Result<()> {
    if scope != Some(&ReaderScope::Unrestricted) {
        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "Reaction edits require unrestricted database read authority"));
    }
    Ok(())
}

/// The charged principal and the first version the interest can observe.
#[derive(Clone)]
pub struct AdmittedInterest {
    pub principal: Digest,
    pub interest: ReactionInterest,
    pub enrolled_at: Version,
}

impl AdmittedInterest {
    pub fn require_principal(&self, principal: Digest) -> Result<()> {
        require_enroller(self.principal, principal)
    }

    pub fn check_retry(&self, principal: Digest, interest: &ReactionInterest) -> Result<()> {
        self.require_principal(principal)?;
        if self.interest != *interest {
            return Err(interest_conflict());
        }
        Ok(())
    }
}

pub fn require_enroller(enroller: Digest, principal: Digest) -> Result<()> {
    if enroller != principal {
        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "The authenticated principal does not own the reaction interest"));
    }
    Ok(())
}

pub fn interest_conflict() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), "The reaction interest id is already bound to another selection")
}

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

    /// Whether `coordinate` lies in the half-open window.
    pub fn contains(self, coordinate: u32) -> bool { self.start <= coordinate && u64::from(coordinate) < self.end }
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

    pub fn intersects(&self, filter: &ForkFilter) -> bool {
        let table = self.table.table_ref();
        filter.entries().iter().any(|selected| selected.table == table
            && self.members.as_ref().is_none_or(|members| members.overlaps(&selected.selector)))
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

    pub fn place_selected(filter: &ForkFilter, table: &TableRef, place: &[u8]) -> bool {
        filter.entries().iter().any(|selected| selected.table == *table && selected.selector.admits(place))
    }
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
