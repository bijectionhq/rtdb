//! Resolve a unit at its binding owner's ordered predecessor.

use rtdb_value::{hash::Digest, unit_digest::{UnitAnchorKey, UnitDigest}};
use sha2::{Digest as _, Sha256};

use crate::model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, Row, TableDef, TableName, ValidTime, Value};

/// A point in the placed live-unit relation, optionally requiring an issued incarnation.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize)]
pub struct BindingRef {
    pub place: Vec<u8>,
    pub subject: Digest,
    pub expected: Option<Digest>,
}

impl BindingRef {
    pub fn key(&self) -> Vec<u8> { rtdb_value::place::row_key(&self.place, &self.subject) }

    /// The digest scopes the subject by its full logical key, even when two keys share a physical cell.
    pub fn point(&self, cell: u64) -> BindingPoint {
        let subject = Sha256::new_with_prefix(b"rtdb.binding-point.v1\0").chain_update(self.key()).finalize().into();
        BindingPoint { cell, subject }
    }

    pub fn intent(&self) -> BindingIntent {
        self.expected.map_or(BindingIntent::ResolveOrCreate, |digest| BindingIntent::Existing(UnitDigest(digest)))
    }

    pub fn live_row(&self, unit: BoundUnit) -> Row {
        let unit = unit.bytes();
        Row {
            id: self.subject.to_vec(),
            place: self.place.clone(),
            units: [unit.clone()].into(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: [(UNIT.to_owned(), Value::Binary(unit))].into(),
        }
    }
}

pub const UNIT: &str = "unit";

pub fn table() -> TableName {
    TableName::new("sys", "unit_bindings").expect("the binding table has a fixed name")
}

/// Declared once with visibility governed by `_place`.
pub fn definition() -> TableDef {
    TableDef {
        table: table(),
        columns: vec![ColumnDef { name: UNIT.into(), ty: ColumnType::Binary, nullable: false, backfill: None }],
        indexes: vec![IndexDef { name: "by_unit".into(), kind: IndexKind::Ordered { columns: vec![UNIT.into()] } }],
        valid_time: false,
        expires: false,
        place_by: Some(PlaceBy::place()),
    }
}

/// The ordered owner's observation, with minting entropy only for a vacancy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BindingEvidence {
    Vacant { point: BindingPoint, nonce: [u8; 16] },
    Live { point: BindingPoint, unit: BoundUnit },
    Freezing,
    Closed,
}

impl BindingEvidence {
    pub fn point(self) -> Option<BindingPoint> {
        match self {
            Self::Vacant { point, .. } | Self::Live { point, .. } => Some(point),
            Self::Freezing | Self::Closed => None,
        }
    }

    pub fn decide(self, intent: BindingIntent, issued: Option<BoundUnit>) -> Result<BindingDecision, BindingRefusal> {
        match self {
            Self::Vacant { point, nonce } => {
                let state = issued.map_or(BindingState::Vacant, BindingState::Live);
                point.decide(intent, state, || nonce)
            }
            Self::Live { point, unit } =>
                point.decide(intent, BindingState::Live(unit), || unreachable!("a live binding does not mint")),
            Self::Freezing => Err(BindingRefusal::Park),
            Self::Closed => Err(BindingRefusal::Closed),
        }
    }
}

/// One storage address in an owner's binding index.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
pub struct BindingPoint {
    pub cell: u64,
    pub subject: Digest,
}

/// The request names a subject or requires one particular incarnation of it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BindingIntent {
    ResolveOrCreate,
    Existing(UnitDigest),
}

/// An opaque unit for one incarnation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BoundUnit {
    cell: u64,
    incarnation: Digest,
}

impl BoundUnit {
    const DOMAIN: &[u8] = b"rtdb.binding-unit.v1\0";

    fn mint(point: BindingPoint, nonce: [u8; 16]) -> Self {
        let incarnation = Sha256::new_with_prefix(Self::DOMAIN)
            .chain_update(point.cell.to_be_bytes())
            .chain_update(point.subject)
            .chain_update(nonce)
            .finalize().into();
        Self { cell: point.cell, incarnation }
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let cell = u64::from_be_bytes(*bytes.first_chunk::<8>()?);
        let incarnation = bytes[8..].strip_prefix(Self::DOMAIN)?.try_into().ok()?;
        Some(Self { cell, incarnation })
    }

    pub fn bytes(self) -> Vec<u8> {
        [self.cell.to_be_bytes().as_slice(), Self::DOMAIN, &self.incarnation].concat()
    }

    pub fn anchor(self) -> UnitAnchorKey {
        UnitAnchorKey::from_parts(self.cell, UnitDigest::of(&self.bytes()))
    }
}

/// The owner reads the live binding and checks closure at one ordered predecessor.
/// A point with no current incarnation is vacant even after its old closure evidence has retired.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BindingState {
    Vacant,
    Live(BoundUnit),
    Freezing,
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BindingRefusal {
    Closed,
    WrongCell,
    Park,
}

/// Both verdicts attach the unit to the carrier.
/// A create additionally writes the live binding with a create-only premise at the same cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BindingDecision {
    Existing(BoundUnit),
    Create(BoundUnit),
}

impl BindingDecision {
    pub fn unit(self) -> BoundUnit {
        match self {
            Self::Existing(unit) | Self::Create(unit) => unit,
        }
    }
}

/// The selected carrier and the verdict the append reached for one of its binding points.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CarrierBinding {
    pub carrier: crate::submit::Key,
    pub point: BindingPoint,
    pub decision: BindingDecision,
}

impl BindingPoint {
    /// The nonce belongs to the deciding append and does not occur in the request.
    pub fn decide(self, intent: BindingIntent, state: BindingState, nonce: impl FnOnce() -> [u8; 16])
        -> Result<BindingDecision, BindingRefusal>
    {
        match (intent, state) {
            (_, BindingState::Freezing) => Err(BindingRefusal::Park),
            (_, BindingState::Live(unit)) if unit.cell != self.cell => Err(BindingRefusal::WrongCell),
            (BindingIntent::ResolveOrCreate, BindingState::Live(unit)) => Ok(BindingDecision::Existing(unit)),
            (BindingIntent::Existing(expected), BindingState::Live(unit)) if unit.anchor().digest() == expected =>
                Ok(BindingDecision::Existing(unit)),
            (BindingIntent::ResolveOrCreate, BindingState::Vacant) => Ok(BindingDecision::Create(BoundUnit::mint(self, nonce()))),
            (_, BindingState::Closed) | (BindingIntent::Existing(_), _) => Err(BindingRefusal::Closed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::unit_digest::{GenerationUnit, unit_anchor_cell};

    const POINT: BindingPoint = BindingPoint { cell: 0x1234_5678_aabb_ccdd, subject: [9; 32] };

    #[test]
    fn a_binding_point_distinguishes_logical_keys_at_the_same_cell() {
        let first = BindingRef { place: b"first".to_vec(), subject: [3; 32], expected: None };
        let second = BindingRef { place: b"second".to_vec(), ..first.clone() };
        assert_ne!(first.point(POINT.cell), second.point(POINT.cell));
        let exact = BindingRef { expected: Some([4; 32]), ..first.clone() };
        assert_eq!(first.point(POINT.cell), exact.point(POINT.cell));
    }

    #[test]
    fn resolve_or_create_reuses_the_committed_incarnation_on_retry() {
        let Ok(BindingDecision::Create(unit)) = POINT.decide(BindingIntent::ResolveOrCreate, BindingState::Vacant, || [3; 16])
            else { panic!("first decision creates") };
        assert_eq!(POINT.decide(BindingIntent::ResolveOrCreate, BindingState::Live(unit), || panic!("already bound")),
            Ok(BindingDecision::Existing(unit)));
        assert_eq!(POINT.decide(BindingIntent::Existing(unit.anchor().digest()), BindingState::Live(unit), || panic!("already bound")),
            Ok(BindingDecision::Existing(unit)));
        assert_eq!(BoundUnit::from_bytes(&unit.bytes()), Some(unit));
        assert_eq!(unit.anchor().cell(), unit_anchor_cell(&unit.bytes()).unwrap());
        assert_eq!(unit.anchor(), UnitAnchorKey::of(&unit.bytes()).unwrap());
        assert_eq!(GenerationUnit::from_unit(&unit.bytes()), None);
    }

    #[test]
    fn an_erased_incarnation_cannot_be_bound_after_retirement_or_recreation() {
        let old = BoundUnit::mint(POINT, [1; 16]);
        let existing = BindingIntent::Existing(old.anchor().digest());
        let Ok(BindingDecision::Create(successor)) = POINT.decide(BindingIntent::ResolveOrCreate, BindingState::Vacant, || [2; 16])
            else { panic!("a vacant subject can have a new incarnation") };
        assert_ne!(old, successor);
        for state in [BindingState::Closed, BindingState::Vacant, BindingState::Live(successor)] {
            assert_eq!(POINT.decide(existing, state, || panic!("a use cannot mint")), Err(BindingRefusal::Closed));
        }
        assert_eq!(POINT.decide(BindingIntent::ResolveOrCreate, BindingState::Closed, || panic!("still closed")),
            Err(BindingRefusal::Closed));
        let other_cell = BindingPoint { cell: POINT.cell + 1, ..POINT };
        assert_eq!(other_cell.decide(BindingIntent::ResolveOrCreate, BindingState::Live(successor), || panic!("wrong owner")),
            Err(BindingRefusal::WrongCell));
    }
}
