//! Resolve a unit at its binding owner's ordered predecessor.

use std::collections::BTreeSet;

use rtdb_value::{coord::Version, hash::Digest, unit_digest::{UnitAnchorKey, UnitDigest}};
use sha2::{Digest as _, Sha256};

use crate::{
    filter::{Column, Compare, Filter, Keyset, OrderKey, Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, Row, TableDef, TableName, ValidTime, Value},
    query::{Projection, Query, Shape},
};

/// A point in the placed live-unit relation, optionally requiring an issued incarnation.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize)]
pub struct BindingRef {
    pub place: Vec<u8>,
    pub subject: Digest,
    pub intent: BindingIntent,
}

impl BindingRef {
    pub fn key(&self) -> Vec<u8> { rtdb_value::place::row_key(&self.place, &self.subject) }

    /// The digest scopes the subject by its full logical key, even when two keys share a physical cell.
    pub fn point(&self, cell: u64) -> BindingPoint {
        let subject = Sha256::new_with_prefix(b"rtdb.binding-point.v1\0").chain_update(self.key()).finalize().into();
        BindingPoint { cell, subject }
    }

    pub fn live_row(&self, unit: BoundUnit, issued: i64) -> Row {
        let unit = unit.bytes();
        Row {
            id: self.subject.to_vec(),
            place: self.place.clone(),
            units: [unit.clone()].into(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: [
                (UNIT.to_owned(), Value::Binary(unit)),
                (SUBJECT.to_owned(), Value::Binary(self.subject.to_vec())),
                (ISSUED.to_owned(), Value::Int64(issued)),
            ].into(),
        }
    }
}

pub const UNIT: &str = "unit";
pub const SUBJECT: &str = "subject";
pub const ISSUED: &str = "issued";

/// Opens the one live binding row a storage predecessor resolved at the point.
pub fn stored_unit(rows: &[Row], time: i64, point: Option<BindingPoint>) -> Result<Option<BoundUnit>, BindingRowError> {
    let mut active = rows.iter().filter(|row| row.valid.contains(time));
    let Some(row) = active.next() else { return Ok(None); };
    let Some(Value::Binary(bytes)) = row.columns.get(UNIT) else { return Err(BindingRowError); };
    let unit = BoundUnit::from_bytes(bytes).ok_or(BindingRowError)?;
    if active.next().is_some() || row.units.len() != 1 || !row.units.contains(bytes)
        || point.is_some_and(|point| unit.cell != point.cell)
    {
        return Err(BindingRowError);
    }
    Ok(Some(unit))
}

#[derive(Debug)]
pub struct BindingRowError;

pub fn table() -> TableName {
    TableName::new("sys", "unit_bindings").expect("the binding table has a fixed name")
}

/// Declared once with visibility governed by `_place`.
pub fn definition() -> TableDef {
    TableDef {
        table: table(),
        columns: [(UNIT, ColumnType::Binary), (SUBJECT, ColumnType::Binary), (ISSUED, ColumnType::Int64)]
            .into_iter().map(|(name, ty)| ColumnDef { name: name.into(), ty, nullable: false, backfill: None }).collect(),
        indexes: vec![
            IndexDef { name: "by_unit".into(), kind: IndexKind::Ordered { columns: vec![UNIT.into()] } },
            IndexDef {
                name: "by_subject_issued_unit".into(),
                kind: IndexKind::Ordered { columns: vec![SUBJECT.into(), ISSUED.into(), UNIT.into()] },
            },
        ],
        valid_time: false,
        expires: false,
        place_by: Some(PlaceBy::place()),
    }
}

/// One erase-by-name scan over fixed routes and an upper issuance position.
/// Each page is an ordinary admitted read at a fresh cut. Keep the row keyset
/// across cuts and use a section continuation only within the cut that issued it.
#[derive(Clone, Debug)]
pub struct SubjectScan {
    predicate: Predicate,
}

impl SubjectScan {
    pub fn new(places: BTreeSet<Vec<u8>>, families: BTreeSet<Vec<u8>>, subject: Digest, through: Version) -> Option<Self> {
        if places.is_empty() && families.is_empty() { return None; }
        let through = i64::try_from(through.0).ok()?;
        let filter = Filter::And(vec![
            Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(subject.to_vec()) },
            Filter::Compare { column: Column::Field(SUBJECT.into()), op: Compare::Eq, value: Value::Binary(subject.to_vec()) },
            Filter::Compare { column: Column::Field(ISSUED.into()), op: Compare::Le, value: Value::Int64(through) },
        ]);
        Some(Self { predicate: Predicate { table: table(), places, families, valid: ValidSelect::All, filter: Some(filter) } })
    }

    pub fn page(&self, limit: u32, after: Option<Keyset>) -> Query {
        let order = [Column::Field(ISSUED.into()), Column::Field(UNIT.into()), Column::Id]
            .into_iter().map(|column| OrderKey { column, descending: true }).collect();
        Query {
            predicate: self.predicate.clone(),
            shape: Shape::Rows { project: Projection::All, order, limit, after },
            staged: Default::default(),
            section_after: None,
        }
    }
}

/// The ordered owner's observation of this point and the exact proposed unit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BindingEvidence {
    Vacant { point: BindingPoint },
    Live { point: BindingPoint, unit: BoundUnit },
    Freezing,
    Closed,
}

impl BindingEvidence {
    pub fn point(self) -> Option<BindingPoint> {
        match self {
            Self::Vacant { point } | Self::Live { point, .. } => Some(point),
            Self::Freezing | Self::Closed => None,
        }
    }

    pub fn decide(self, intent: BindingIntent, issued: Option<BoundUnit>) -> Result<BindingDecision, BindingRefusal> {
        match self {
            Self::Vacant { point } => {
                let state = issued.map_or(BindingState::Vacant, BindingState::Live);
                point.decide(intent, state)
            }
            Self::Live { point, unit } => point.decide(intent, BindingState::Live(unit)),
            Self::Freezing => Err(BindingRefusal::Park),
            Self::Closed => Err(BindingRefusal::Closed),
        }
    }
}

/// One storage address in an owner's binding index.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
pub struct BindingPoint {
    pub cell: u64,
    pub subject: Digest,
}

/// The exact unit the writer sealed under, with or without permission to create it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize)]
pub enum BindingIntent {
    Propose(BoundUnit),
    Existing(BoundUnit),
}

impl BindingIntent {
    pub fn unit(self) -> BoundUnit {
        match self { Self::Propose(unit) | Self::Existing(unit) => unit }
    }

    pub fn from_unit(unit: BoundUnit, must_exist: bool) -> Self {
        if must_exist { Self::Existing(unit) } else { Self::Propose(unit) }
    }
}

/// An opaque unit for one incarnation.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
pub struct BoundUnit {
    cell: u64,
    random: [u8; 16],
}

impl BoundUnit {
    const DOMAIN: &'static [u8; 8] = b"RTDBIND1";

    /// The caller supplies fresh CSPRNG bytes for a new incarnation and keeps the full unit on retry.
    pub fn new(cell: u64, random: [u8; 16]) -> Self {
        Self { cell, random }
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let cell = u64::from_be_bytes(*bytes.first_chunk::<8>()?);
        let random = bytes[8..].strip_prefix(Self::DOMAIN)?.try_into().ok()?;
        Some(Self { cell, random })
    }

    pub fn bytes(self) -> Vec<u8> {
        [self.cell.to_be_bytes().as_slice(), Self::DOMAIN, &self.random].concat()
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
    Conflict { current: BoundUnit },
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
    pub fn decide(self, intent: BindingIntent, state: BindingState) -> Result<BindingDecision, BindingRefusal> {
        let proposed = intent.unit();
        match (intent, state) {
            (_, BindingState::Freezing) => Err(BindingRefusal::Park),
            (_, BindingState::Closed) => Err(BindingRefusal::Closed),
            _ if proposed.cell != self.cell => Err(BindingRefusal::WrongCell),
            (_, BindingState::Live(unit)) if unit.cell != self.cell => Err(BindingRefusal::WrongCell),
            (_, BindingState::Live(unit)) if unit == proposed => Ok(BindingDecision::Existing(unit)),
            (_, BindingState::Live(current)) => Err(BindingRefusal::Conflict { current }),
            (BindingIntent::Propose(unit), BindingState::Vacant) => Ok(BindingDecision::Create(unit)),
            (BindingIntent::Existing(_), BindingState::Vacant) => Err(BindingRefusal::Closed),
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
        let unit = BoundUnit::new(POINT.cell, [1; 16]);
        let first = BindingRef { place: b"first".to_vec(), subject: [3; 32], intent: BindingIntent::Propose(unit) };
        let second = BindingRef { place: b"second".to_vec(), ..first.clone() };
        assert_ne!(first.point(POINT.cell), second.point(POINT.cell));
        let exact = BindingRef { intent: BindingIntent::Existing(unit), ..first.clone() };
        assert_eq!(first.point(POINT.cell), exact.point(POINT.cell));
    }

    #[test]
    fn proposals_create_exact_bytes_and_live_retries_cannot_change_them() {
        let unit = BoundUnit::new(POINT.cell, [3; 16]);
        assert_eq!(POINT.decide(BindingIntent::Propose(unit), BindingState::Vacant),
            Ok(BindingDecision::Create(unit)));
        assert_eq!(POINT.decide(BindingIntent::Propose(unit), BindingState::Live(unit)),
            Ok(BindingDecision::Existing(unit)));
        let competitor = BoundUnit::new(POINT.cell, [4; 16]);
        assert_eq!(POINT.decide(BindingIntent::Propose(competitor), BindingState::Live(unit)),
            Err(BindingRefusal::Conflict { current: unit }));
        assert_eq!(BoundUnit::from_bytes(&unit.bytes()), Some(unit));
        assert_eq!(unit.anchor().cell(), unit_anchor_cell(&unit.bytes()).unwrap());
        assert_eq!(unit.anchor(), UnitAnchorKey::of(&unit.bytes()).unwrap());
        assert_eq!(GenerationUnit::from_unit(&unit.bytes()), None);
    }

    #[test]
    fn a_closed_proposal_and_a_missing_required_binding_cannot_create() {
        let old = BoundUnit::new(POINT.cell, [1; 16]);
        assert_eq!(POINT.decide(BindingIntent::Propose(old), BindingState::Closed),
            Err(BindingRefusal::Closed));
        assert_eq!(POINT.decide(BindingIntent::Existing(old), BindingState::Vacant),
            Err(BindingRefusal::Closed));
        let successor = BoundUnit::new(POINT.cell, [2; 16]);
        assert_eq!(POINT.decide(BindingIntent::Propose(successor), BindingState::Vacant),
            Ok(BindingDecision::Create(successor)));
        let other_cell = BindingPoint { cell: POINT.cell + 1, ..POINT };
        assert_eq!(other_cell.decide(BindingIntent::Propose(successor), BindingState::Vacant),
            Err(BindingRefusal::WrongCell));
    }

    #[test]
    fn a_binding_at_the_numeric_home_prefix_keeps_its_point_and_anchors_at_home() {
        use rtdb_value::{cell::Cell, unit_digest::HOME_UNIT_PREFIX};

        let unit = BoundUnit::new(HOME_UNIT_PREFIX, [1; 16]);
        let point = BindingPoint { cell: HOME_UNIT_PREFIX, ..POINT };
        assert_eq!(unit.anchor().cell(), Cell::Home);
        assert_ne!(Cell::At(point.cell), unit.anchor().cell());
        assert_eq!(point.decide(BindingIntent::Propose(unit), BindingState::Vacant),
            Ok(BindingDecision::Create(unit)));
    }

    #[test]
    fn subject_scan_resumes_after_closure_and_skips_a_later_incarnation() {
        use crate::query::Answer;

        let subject = [3; 32];
        let binding = |place: &[u8], subject, random, issued| {
            let unit = BoundUnit::new(POINT.cell, [random; 16]);
            BindingRef { place: place.to_vec(), subject, intent: BindingIntent::Propose(unit) }.live_row(unit, issued)
        };
        let first = binding(b"held\0a", subject, 1, 7);
        let second = binding(b"held\0b", subject, 2, 6);
        let hidden = binding(b"private", subject, 3, 5);
        let other_subject = binding(b"held\0c", [4; 32], 4, 5);
        let successor = binding(b"held\0a", subject, 5, 8);
        assert!(SubjectScan::new(BTreeSet::new(), BTreeSet::new(), subject, Version(7)).is_none());
        let scan = SubjectScan::new(BTreeSet::new(), [b"held".to_vec()].into(), subject, Version(7)).unwrap();
        let page = |query: Query, rows: &[&Row]| {
            let def = definition();
            query.check(&def).unwrap();
            let Shape::Rows { order, after, .. } = &query.shape else { panic!("expected a row query") };
            let plan = crate::seek::ordered_page(&def, &query.predicate, order, after.as_ref()).unwrap();
            assert_eq!(plan.index, "by_subject_issued_unit");
            crate::read::row_answer(&query, &def, true, rows.iter().map(|&row| (row, &())))
        };
        let Answer::Rows { rows, resume } = page(scan.page(1, None), &[&first, &second, &hidden, &other_subject])
            else { panic!("expected subject rows") };
        assert_eq!(rows, vec![(first, ())]);
        let Answer::Rows { rows, resume } =
            page(scan.page(1, Some(resume.unwrap())), &[&successor, &second, &hidden, &other_subject])
            else { panic!("expected subject rows") };
        assert_eq!(rows, vec![(second, ())]);
        assert_eq!(resume, None);
    }
}
