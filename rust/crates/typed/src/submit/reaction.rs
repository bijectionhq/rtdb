use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::{fork_filter::ForkFilter, row_deadline::{RowAddress, Slot}};
use rtdb_value::{
    cell::KeyHashRange,
    coord::Version,
    id::TableRef,
    error::{Anomaly, BusyKind, ConflictKind, ForbiddenKind, IncorrectKind, Kind, Result},
    hash::Digest,
    labels::ReaderScope,
    place::Selector,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    changes::{DeclaredReactionKey, KeySelector, WriterChangeCursor, lanes::{Lane, LaneCommit, LanePartition}},
    model::{MAX_KEY_BYTES, TableDef, TableName, declared_identifier},
};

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

/// The immutable selection bound to a reaction enrollment.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReactionInterest {
    pub id: Uuid,
    pub table: TableName,
    pub members: Option<Selector>,
    pub range: Option<KeyHashRange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keyed: Option<KeyedReaction>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct KeyedReaction {
    key: KeySelector,
    range: KeyHashRange,
}

impl KeyedReaction {
    pub fn key(&self) -> &KeySelector { &self.key }

    pub fn range(&self) -> KeyHashRange { self.range }
}

/// Distinct column names protected by the enrollments at an ordered predecessor.
#[derive(Clone, Debug, Default)]
pub struct DeclaredReactionKeys(BTreeSet<(TableName, String)>);

impl DeclaredReactionKeys {
    pub fn from_interests<'a>(interests: impl IntoIterator<Item = &'a ReactionInterest>) -> Self {
        let mut keys = Self::default();
        keys.extend(interests);
        keys
    }

    pub fn extend<'a>(&mut self, interests: impl IntoIterator<Item = &'a ReactionInterest>) {
        self.0.extend(interests.into_iter().filter_map(|interest| {
            let KeySelector::DeclaredColumn(column) = interest.keyed()?.key() else { return None; };
            Some((interest.table.clone(), column.clone()))
        }));
    }

    pub fn bind<'def>(
        &self, mut definition: impl FnMut(&TableName) -> Option<&'def TableDef>,
    ) -> Result<BTreeMap<TableName, Vec<DeclaredReactionKey>>> {
        let mut keys = BTreeMap::<_, Vec<_>>::new();
        for (table, column) in &self.0 {
            if let Some(definition) = definition(table) {
                keys.entry(table.clone()).or_default().push(DeclaredReactionKey::bind(definition, column)?);
            }
        }
        Ok(keys)
    }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn retained_bytes(&self) -> u64 {
        self.0.iter().map(|(table, column)| (2 * std::mem::size_of::<(TableName, String)>()
            + table.schema.len() + table.name.len() + column.len()) as u64).sum()
    }
}

impl ReactionInterest {
    pub fn new(id: Uuid, table: TableName, members: Option<Selector>, range: Option<KeyHashRange>) -> Result<Self> {
        let interest = Self { id, table, members, range, keyed: None };
        interest.check()?;
        Ok(interest)
    }

    pub fn new_keyed(id: Uuid, table: TableName, members: Option<Selector>, key: KeySelector, range: KeyHashRange) -> Result<Self> {
        let interest = Self { id, table, members, range: None, keyed: Some(KeyedReaction { key, range }) };
        interest.check()?;
        Ok(interest)
    }

    pub fn keyed(&self) -> Option<&KeyedReaction> { self.keyed.as_ref() }

    /// Ordered enrollment is admitted only by a writer that can also publish the keyed dues.
    pub fn require_ordinary_custody(&self) -> Result<()> {
        if self.keyed.is_some() {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::UnindexedTx).code(),
                "Keyed reaction custody is unavailable"));
        }
        Ok(())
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
        if let Some(keyed) = &self.keyed {
            if self.range.is_some() {
                return Err(invalid("An enrollment cannot have both an ordered reaction range and a keyed lane range"));
            }
            if let KeySelector::DeclaredColumn(column) = &keyed.key
                && !declared_identifier(column)
            {
                return Err(invalid("A reaction key must name a declared column"));
            }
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
    const LANE_PREFIX: [u8; 2] = (u16::MAX - 1).to_be_bytes();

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

    pub fn lane_prefix(interest: Uuid) -> Vec<u8> {
        let mut key = Self::LANE_PREFIX.to_vec();
        key.extend_from_slice(interest.as_bytes());
        key
    }

    pub fn lane(&self, start: u32) -> Self {
        let (place, interest) = Self::parts(&self.0.row_key).expect("a reaction address has a place and interest");
        let mut row_key = Self::lane_prefix(interest);
        row_key.extend_from_slice(&start.to_be_bytes());
        row_key.extend_from_slice(place);
        Self(RowAddress { table: self.0.table.clone(), row_key })
    }

    pub fn lane_start(row_key: &[u8]) -> Option<u32> {
        let (_, tail) = row_key.strip_prefix(Self::LANE_PREFIX.as_slice())?.split_at_checked(16)?;
        let (start, _) = tail.split_at_checked(4)?;
        Self::parts(row_key)?;
        Some(u32::from_be_bytes(start.try_into().ok()?))
    }

    pub fn parts(row_key: &[u8]) -> Option<(&[u8], Uuid)> {
        let (id, place) = if let Some(key) = row_key.strip_prefix(Self::PREFIX.as_slice()) {
            key.split_at_checked(16)?
        } else {
            let (id, lane) = row_key.strip_prefix(Self::LANE_PREFIX.as_slice())?.split_at_checked(16)?;
            (id, lane.get(4..)?)
        };
        let interest = reaction_id(id)?;
        (!place.is_empty() && place.len() <= MAX_KEY_BYTES).then_some((place, interest))
    }

    pub fn row(&self) -> &RowAddress { &self.0 }

    pub fn place_selected(filter: &ForkFilter, table: &TableRef, place: &[u8]) -> bool {
        filter.entries().iter().any(|selected| selected.table == *table && selected.selector.admits(place))
    }
}

/// A keyed slot address and the particular firing that must still occupy it.
pub struct ReactionFiring {
    address: ReactionAddress,
    start: u32,
    event: Uuid,
}

/// One pending lane and its immediate neighbors, read together with their deadline slots.
#[derive(Debug)]
pub struct ReactionLaneLookup<C> {
    pub key: KeySelector,
    pub lane: Lane<C>,
    pub previous: Option<ReactionLaneNeighbor<C>>,
    pub next: Option<ReactionLaneNeighbor<C>>,
}

#[derive(Debug)]
pub struct ReactionLaneNeighbor<C> {
    pub lane: Lane<C>,
    pub owes_work: bool,
}

/// The partition view used to read the neighboring slots from the same root.
pub struct ReactionLaneNeighborhood<'a, C> {
    lane: &'a Lane<C>,
    neighbors: [Option<&'a Lane<C>>; 2],
}

impl<C: Copy + Ord> ReactionLaneNeighborhood<'_, C> {
    pub fn neighbor_starts(&self) -> [Option<u32>; 2] {
        self.neighbors.map(|lane| lane.map(|lane| lane.range().start()))
    }

    pub fn with_slots(self, key: KeySelector, slots: [Option<Slot>; 2]) -> ReactionLaneLookup<C> {
        let neighbor = |lane: Option<&Lane<C>>, slot: Option<Slot>| {
            lane.map(|lane| ReactionLaneNeighbor { lane: lane.clone(), owes_work: slot.is_some() })
        };
        let [previous, next] = self.neighbors;
        let [previous_slot, next_slot] = slots;
        ReactionLaneLookup {
            key,
            lane: self.lane.clone(),
            previous: neighbor(previous, previous_slot),
            next: neighbor(next, next_slot),
        }
    }
}

impl ReactionFiring {
    pub fn new(table: TableRef, row_key: &[u8], event: Uuid) -> Option<Self> {
        if event.is_nil() { return None; }
        let start = ReactionAddress::lane_start(row_key)?;
        let (place, reaction) = ReactionAddress::parts(row_key)?;
        Some(Self { address: ReactionAddress::new(table, place, reaction)?, start, event })
    }

    pub fn address(&self) -> &ReactionAddress { &self.address }

    pub fn lane_address(&self) -> ReactionAddress { self.address.lane(self.start) }

    pub fn is_pending(&self, slot: Option<Slot>) -> bool {
        matches!(slot, Some(Slot::FiredPending(fired)) if fired.armed.event_id == self.event)
    }

    pub fn require_pending(&self, slot: Option<Slot>) -> Result<()> {
        self.is_pending(slot).then_some(()).ok_or_else(firing_not_pending)
    }

    pub fn neighborhood<'a, C: Copy + Ord>(
        &self, partition: &'a LanePartition<C>,
    ) -> Result<ReactionLaneNeighborhood<'a, C>> {
        let lane = partition.lane(self.start).ok_or_else(firing_not_pending)?;
        Ok(ReactionLaneNeighborhood { lane, neighbors: partition.neighbors(self.start) })
    }
}

fn firing_not_pending() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::ReactionFiringNotPending).code(),
        "The exact keyed reaction firing is no longer pending")
}

/// An enrollment edit or guarded advance of one member's consumer cursor.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum ReactionMutation {
    Enroll(ReactionInterest),
    Withdraw(Uuid),
    Advance { interest: Uuid, place: Vec<u8>, event: Uuid, through: Version },
    Lane(ReactionLaneMutation),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ReactionLaneMutation {
    pub reaction: Uuid,
    pub place: Vec<u8>,
    pub commit: LaneCommit<WriterChangeCursor>,
}

impl ReactionMutation {
    pub fn id(&self) -> Uuid {
        match self {
            Self::Enroll(interest) => interest.id,
            Self::Withdraw(id) | Self::Advance { interest: id, .. } => *id,
            Self::Lane(lane) => lane.reaction,
        }
    }

    pub fn check(&self) -> Result<()> {
        let valid = match self {
            Self::Enroll(interest) => return interest.check(),
            Self::Withdraw(id) => !id.is_nil(),
            Self::Advance { interest, place, event, .. } =>
                !interest.is_nil() && !event.is_nil() && !place.is_empty() && place.len() <= MAX_KEY_BYTES,
            Self::Lane(edit) => {
                let guarded = match edit.commit {
                    LaneCommit::Advance { lane, firing, through } =>
                        lane.revised_at != Version(0) && !firing.is_nil()
                            && (through.version() != Version(0) || through.receipt().is_none()),
                    LaneCommit::Split { lane, at_hash } => lane.revised_at != Version(0) && lane.start < at_hash,
                    LaneCommit::Merge { left, right } =>
                        left.start < right.start && left.revised_at != Version(0) && right.revised_at != Version(0),
                };
                !edit.reaction.is_nil() && !edit.place.is_empty() && edit.place.len() <= MAX_KEY_BYTES && guarded
            }
        };
        if !valid {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid reaction interest, place, or event id"));
        }
        Ok(())
    }
}
