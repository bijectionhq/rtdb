//! Resolve a unit at its binding owner's ordered predecessor.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rtdb_value::{codec::{image, read_image}, coord::{DatabaseId, Version}, timestamp::Timestamp, key_id::{UnitAnchorKey, KeyId}};
use sha2::{Digest as _, Sha256};

use crate::{
    client_write::gate::Owner,
    judge::own_write::OwnTable,
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, Row, TableDef, TableName, ValidTime, Value},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod binding_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod probe;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verdict;

pub use probe::{
    AdoptionBasis, AdoptionRefusal, BindingIntent, BindingRef, BindingState, DescendantBindingProbe, ProbeBatchError, check_probe_batch,
};
pub use unit::BoundUnit;
pub use verdict::{BindingDecision, BindingEvidence, BindingPoint, BindingRefusal};
pub(crate) use verdict::{AttachmentTable, Opened, PointWrite, asks_attachment, opened, point_write, reads_attachment};

impl BindingRef {
    pub fn key(&self) -> Vec<u8> { rtdb_value::place::row_key(&self.place, &self.subject) }

    /// The digest scopes the subject by its full logical key, even when two keys share a physical cell.
    pub fn point(&self, cell: u64) -> BindingPoint {
        let subject = Sha256::new_with_prefix(b"rtdb.binding-point.v1\0").chain_update(self.key()).finalize().into();
        BindingPoint { cell, subject }
    }

    pub fn attachment_key(&self) -> Vec<u8> {
        rtdb_value::place::row_key(&self.place, &self.intent.unit().anchor().digest().0)
    }

    pub fn attachment_row(&self, descendant: DatabaseId, issued: i64) -> Row {
        let unit = self.intent.unit();
        let mut row = self.live_row(unit, issued);
        row.id = unit.anchor().digest().0.to_vec();
        row.columns.insert(DESCENDANT.into(), Value::Binary(descendant.0.to_vec()));
        row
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
pub const DESCENDANT: &str = "descendant";

/// Opens the one live binding row a storage predecessor resolved at the point.
pub fn stored_unit(rows: &[Row], time: i64, point: Option<BindingPoint>) -> Result<Option<BoundUnit>, BindingRowError> {
    let mut active = rows.iter().filter(|row| row.valid.contains(time));
    let Some(row) = active.next() else { return Ok(None); };
    let Some(Value::Binary(bytes)) = row.columns.get(UNIT) else { return Err(BindingRowError); };
    let unit = BoundUnit::from_bytes(bytes).ok_or(BindingRowError)?;
    if !binding_step::unique_unit(active.next().is_some(), row.units.len(), row.units.contains(bytes))
        || !binding_step::point_matches(unit.cell, point.map(|point| point.cell))
    {
        return Err(BindingRowError);
    }
    Ok(Some(unit))
}

#[derive(Debug)]
pub struct BindingRowError;

pub(crate) const LIVE: &str = "unit_bindings";
pub(crate) const ATTACHMENTS: &str = "unit_lineage_attachments";

#[allow(clippy::expect_used, reason = "The name is a constant that the rules of table names admit.")]
pub fn table() -> TableName {
    TableName::new(crate::model::OWN, LIVE).expect("the binding table has a fixed name")
}

#[allow(clippy::expect_used, reason = "The name is a constant that the rules of table names admit.")]
pub fn attachment_table() -> TableName {
    TableName::new(crate::model::OWN, ATTACHMENTS).expect("the lineage attachment table has a fixed name")
}

pub fn is_system_table(name: &TableName) -> bool {
    OwnTable::named(name).is_some_and(|own| own.owner() == Owner::Bindings)
}

/// Whether `row` is a live binding or lineage attachment creation in `table`
/// (the shape emitted by [`BindingRef::live_row`] and [`BindingRef::attachment_row`]).
pub fn is_live_system_row(table: &TableName, row: &Row) -> bool {
    if !binding_step::live_metadata(is_system_table(table), row.valid == ValidTime::ALWAYS, row.expires.is_some())
        || !binding_step::place_admitted(row.place.len(), crate::model::MAX_KEY_BYTES)
    {
        return false;
    }
    let Ok(Some(unit)) = stored_unit(std::slice::from_ref(row), 0, None) else {
        return false;
    };
    binding_identity(table, row, unit)
}

fn binding_identity(table: &TableName, row: &Row, unit: BoundUnit) -> bool {
    let Some(Value::Binary(subject)) = row.columns.get(SUBJECT) else { return false };
    if !binding_step::subject_columns(subject.len(), matches!(row.columns.get(ISSUED), Some(Value::Int64(_)))) {
        return false;
    }
    if *table == self::table() {
        row.id == *subject
    } else {
        let width = match row.columns.get(DESCENDANT) {
            Some(Value::Binary(desc)) => Some(desc.len()),
            _ => None,
        };
        binding_step::attachment_identity(row.id == unit.anchor().digest().0, width)
    }
}

pub fn system_definition(name: &TableName) -> Option<TableDef> {
    if *name == table() {
        Some(definition())
    } else if *name == attachment_table() {
        Some(attachment_definition())
    } else {
        None
    }
}

pub fn attachment_definition() -> TableDef {
    let mut def = definition();
    def.table = attachment_table();
    def.columns.push(ColumnDef { name: DESCENDANT.into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    def.indexes.retain(|index| index.name == "by_subject_issued_unit");
    def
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
        valid_mode: false.into(),
        expires: false,
        place_by: Some(PlaceBy::place()),
    }
}

/// Retirement positions on the deciding database's lineage chain and the evidence for the named descendant.
#[derive(Clone, Debug, Default)]
pub struct AdoptionEvidence {
    pub frontiers: BTreeMap<DatabaseId, Version>,
    pub births: BTreeMap<DatabaseId, AdoptionBirth>,
    pub probes: BTreeMap<BindingRef, DescendantBindingProbe>,
    pub unavailable_births: BTreeSet<DatabaseId>,
}

#[derive(Clone, Debug)]
pub struct AdoptionBirth {
    pub through: Version,
    pub t_birth_hi: Option<Timestamp>,
    pub basis: BTreeMap<DatabaseId, Version>,
}

/// One submitted request's authenticated member-read scope.
#[async_trait::async_trait]
pub trait DescendantBindingReader: Send + Sync {
    async fn probe(&self, descendant: DatabaseId, bindings: &[BindingRef]) -> rtdb_value::error::Result<Vec<DescendantBindingProbe>>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdoptionWitness {
    Birth(AdoptionBasis),
    Probe(AdoptionBasis),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LineageAttach {
    pub unit: BoundUnit,
    pub descendant: DatabaseId,
    pub witness: AdoptionWitness,
}

/// Interprets an exact, admitted binding point under the member's applied erase mask.
pub fn descendant_probe(
    rows: &[Row], state: BindingState, binding: &BindingRef, time: Timestamp,
    birth: Version, basis: &AdoptionBasis,
) -> Result<DescendantBindingProbe, BindingRowError> {
    probe::probe_answer(state, binding.intent.unit(), birth, basis.clone(), || {
        let row = rows.iter().find(|row| row.valid.contains(time.0)).ok_or(BindingRowError)?;
        let Some(Value::Int64(issued)) = row.columns.get(ISSUED) else { return Err(BindingRowError); };
        binding_step::issued_version(*issued).map(Version).ok_or(BindingRowError)
    })
}

impl AdoptionEvidence {
    pub fn witness(&self, binding: &BindingRef, unit: BoundUnit, descendant: DatabaseId) -> Result<AdoptionWitness, AdoptionRefusal> {
        if self.unavailable_births.contains(&descendant) { return Err(AdoptionRefusal::Unavailable); }
        let birth = self.births.get(&descendant).ok_or(AdoptionRefusal::InvalidDescendant)?;
        let covers_frontiers = |basis: &AdoptionBasis| {
            self.frontiers.iter().all(|(issuer, frontier)| basis.get(issuer).is_some_and(|mark| frontier <= mark))
        };
        let born = birth.t_birth_hi.is_some_and(|upper| unit.minted_after(upper)) && covers_frontiers(&birth.basis);
        Ok(match probe::adopted(unit, born, birth.through, self.probes.get(binding), covers_frontiers)? {
            probe::Carried::Birth => AdoptionWitness::Birth(birth.basis.clone()),
            probe::Carried::Probe(basis) => AdoptionWitness::Probe(basis.clone()),
        })
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct UnitFields {
    cell: u64,
    mint_ms: [u8; 6],
    random10: [u8; 10],
}

impl serde::Serialize for BoundUnit {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serde::Serialize::serialize(&UnitFields {
                cell: self.cell, mint_ms: self.mint_ms, random10: self.random10,
            }, serializer)
        } else {
            let bytes = <[u8; 32]>::try_from(self.bytes())
                .map_err(|_| <S::Error as serde::ser::Error>::custom("a binding unit has 32 bytes"))?;
            serde::Serialize::serialize(&bytes, serializer)
        }
    }
}

impl<'de> serde::Deserialize<'de> for BoundUnit {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            let UnitFields { cell, mint_ms, random10 } = <UnitFields as serde::Deserialize>::deserialize(deserializer)?;
            Ok(Self { cell, mint_ms, random10 })
        } else {
            let bytes = <[u8; 32] as serde::Deserialize>::deserialize(deserializer)?;
            Self::from_bytes(&bytes).ok_or_else(|| serde::de::Error::custom("invalid binding unit tag"))
        }
    }
}

/// The immutable mint-time allowance of the RTDBIND2 format.
pub const MINT_SKEW: Duration = Duration::from_micros(MINT_SKEW_MICROS);
const MINT_SKEW_MICROS: u64 = 5_000_000;

/// Time evidence at one ordered decision. The two bounds serve different checks.
#[derive(Clone, Copy, Debug, Default)]
pub struct BindingTime {
    witnessed_lower: Option<Timestamp>,
    horizon_micros: Option<i128>,
}

impl BindingTime {
    pub fn new(witnessed_lower: Option<Timestamp>, horizon: Option<(Timestamp, Duration, Duration)>) -> Self {
        let horizon_micros = horizon.map(|(commit, w_floor, skew_ceil)| {
            i128::from(commit.0) - w_floor.as_micros() as i128 + MINT_SKEW.as_micros() as i128 + skew_ceil.as_micros() as i128
        });
        Self { witnessed_lower, horizon_micros }
    }

    pub fn admits_proposal(self, unit: BoundUnit) -> bool {
        verdict::is_after(self.horizon_micros, unit.mint_micros())
    }

    pub fn admits_create(self, unit: BoundUnit) -> bool {
        self.witnessed_lower.is_some_and(|lower| verdict::minted_by(unit.mint_micros(), lower.0, MINT_SKEW_MICROS))
    }
}

impl BoundUnit {
    const V2: [u8; 8] = *b"RTDBIND2";

    /// Constructs a dated unit from Unix milliseconds and caller-supplied CSPRNG bytes. The 80 random bits are what keeps the
    /// name from being guessed: some records hold a plain digest of it.
    pub fn new_dated(cell: u64, mint_ms: u64, random: [u8; 10]) -> Option<Self> {
        let [0, 0, a, b, c, d, e, f] = mint_ms.to_be_bytes() else { return None };
        Some(Self { cell, mint_ms: [a, b, c, d, e, f], random10: random })
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let stored::UnitImage { cell, form, mint_ms, random } = read_image(bytes).ok()?;
        (form == Self::V2).then_some(Self { cell, mint_ms, random10: random })
    }

    pub fn bytes(self) -> Vec<u8> {
        image(&stored::UnitImage { cell: self.cell, form: Self::V2, mint_ms: self.mint_ms, random: self.random10 })
    }

    pub fn mint_ms(self) -> u64 {
        let [a, b, c, d, e, f] = self.mint_ms;
        u64::from_be_bytes([0, 0, a, b, c, d, e, f])
    }

    fn mint_micros(self) -> i128 { binding_step::mint_time(self.mint_ms()) }

    pub fn minted_after(self, birth_upper: Timestamp) -> bool {
        !verdict::minted_by(self.mint_micros(), birth_upper.0, MINT_SKEW_MICROS)
    }

    pub fn anchor(self) -> UnitAnchorKey {
        UnitAnchorKey::from_parts(self.cell, KeyId::of(&self.bytes()))
    }
}

/// The selected carrier and the verdict the append reached for one of its binding points.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CarrierBinding {
    pub carrier: crate::submit::Key,
    pub point: BindingPoint,
    pub verdict: CarrierBindingVerdict,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CarrierBindingVerdict {
    Binding { decision: BindingDecision, adopted_from: Option<DatabaseId> },
    LineageAttach(LineageAttach),
}

impl CarrierBindingVerdict {
    pub fn unit(&self) -> BoundUnit {
        match self {
            Self::Binding { decision, .. } => decision.unit(),
            Self::LineageAttach(verdict) => verdict.unit,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::key_id::{GenerationUnit, unit_prefix_number};

    const POINT: BindingPoint = BindingPoint { cell: 0x1234_5678_aabb_ccdd, subject: [9; 32] };

    #[test]
    fn dated_bound_units_round_trip_in_byte_order_and_keep_the_same_anchor_cell() {
        let dated = BoundUnit::new_dated(POINT.cell, 0x0102_0304_0506, [7; 10]).unwrap();
        let next = BoundUnit::new_dated(POINT.cell, 0x0102_0304_0507, [0; 10]).unwrap();
        let other_cell = BoundUnit::new_dated(POINT.cell + 1, 0, [0; 10]).unwrap();
        assert_eq!(&dated.bytes()[..22], b"\x12\x34\x56\x78\xaa\xbb\xcc\xddRTDBIND2\x01\x02\x03\x04\x05\x06");
        assert_eq!(dated.mint_ms(), 0x0102_0304_0506);
        assert_eq!(dated.anchor().cell_number(), unit_prefix_number(&dated.bytes()).unwrap());
        assert!(BoundUnit::new_dated(POINT.cell, 1 << 48, [0; 10]).is_none());
        for unit in [dated, next, other_cell] {
            assert_eq!(BoundUnit::from_bytes(&unit.bytes()), Some(unit));
            assert_eq!(BoundUnit::from_bytes(&[&unit.bytes()[..], &[0]].concat()), None);
            let mut short = unit.bytes();
            short.pop();
            assert_eq!(BoundUnit::from_bytes(&short), None);
        }
        for pair in [dated, next, other_cell].windows(2) {
            assert!(pair[0] < pair[1]);
            assert!(pair[0].bytes() < pair[1].bytes());
        }
    }

    #[test]
    fn binding_receipts_only_decode_dated_units() {
        let dated = BoundUnit::new_dated(POINT.cell, 1_000, [2; 10]).unwrap();
        let binary = bincode::serialize(&dated).unwrap();
        assert_eq!(binary, dated.bytes());
        assert_eq!(bincode::deserialize::<BoundUnit>(&binary).unwrap(), dated);
        let json = serde_json::to_value(dated).unwrap();
        assert_eq!(json["cell"], POINT.cell);
        assert_eq!(json["mint_ms"], serde_json::json!([0, 0, 0, 0, 3, 232]));
        assert_eq!(serde_json::from_value::<BoundUnit>(json).unwrap(), dated);

        let mut undated = binary;
        undated[8..16].copy_from_slice(b"RTDBIND1");
        assert_eq!(BoundUnit::from_bytes(&undated), None);
        assert!(bincode::deserialize::<BoundUnit>(&undated).is_err());
        assert!(serde_json::from_value::<BoundUnit>(serde_json::json!({
            "cell": POINT.cell, "random": vec![1; 16],
        })).is_err());
    }

    #[test]
    fn dated_creation_uses_keeper_lower_bound_even_when_commit_time_is_ahead() {
        let lower = Timestamp(12_000_000);
        let edge = BoundUnit::new_dated(POINT.cell, 17_000, [1; 10]).unwrap();
        let future = BoundUnit::new_dated(POINT.cell, 17_001, [1; 10]).unwrap();
        let disabled = BindingTime::new(Some(lower), None);
        assert!(disabled.admits_create(edge));
        assert!(!disabled.admits_create(future));
        let advanced = BindingTime::new(Some(lower), Some((Timestamp(90_000_000), Duration::from_secs(90), Duration::ZERO)));
        assert!(advanced.admits_proposal(future));
        assert!(!advanced.admits_create(future));
        assert!(!BindingTime::default().admits_create(edge));
    }

    #[test]
    fn the_proposal_horizon_keeps_the_exact_boundary() {
        let time = BindingTime::new(Some(Timestamp(39_000_000)),
            Some((Timestamp(40_000_000), Duration::from_secs(12), Duration::from_secs(2))));
        assert!(!time.admits_proposal(BoundUnit::new_dated(POINT.cell, 34_999, [1; 10]).unwrap()));
        assert!(time.admits_proposal(BoundUnit::new_dated(POINT.cell, 35_000, [1; 10]).unwrap()));
    }

    #[test]
    fn adoption_falls_back_to_a_live_child_only_probe_when_the_birth_basis_is_old() {
        let parent = DatabaseId([1; 16]);
        let descendant = DatabaseId([2; 16]);
        let at_birth = BoundUnit::new_dated(POINT.cell, 6_000, [1; 10]).unwrap();
        let later = BoundUnit::new_dated(POINT.cell, 6_001, [1; 10]).unwrap();
        let basis = BTreeMap::from([(parent, Version(8))]);
        let mut evidence = AdoptionEvidence {
            frontiers: basis.clone(),
            births: [(descendant, AdoptionBirth { through: Version(9), t_birth_hi: Some(Timestamp(1_000_000)), basis })].into(),
            ..Default::default()
        };
        let binding = |unit| BindingRef {
            place: b"point".to_vec(), subject: [7; 32], intent: BindingIntent::Adopt { unit, descendant },
        };
        assert_eq!(evidence.witness(&binding(later), later, descendant).map(|_| ()), Ok(()));
        assert_eq!(evidence.witness(&binding(at_birth), at_birth, descendant).map(|_| ()), Err(AdoptionRefusal::ProbeRequired));
        evidence.frontiers.insert(parent, Version(11));
        assert_eq!(evidence.witness(&binding(later), later, descendant).map(|_| ()), Err(AdoptionRefusal::ProbeRequired));
        let live = |issued, mark| DescendantBindingProbe::Live {
            unit: at_birth, issued: Version(issued), basis: [(parent, Version(mark))].into(),
        };
        for (probe, expected) in [
            (live(9, 11), Err(AdoptionRefusal::Closed)),
            (live(10, 10), Err(AdoptionRefusal::Retired)),
            (live(10, 11), Ok(())),
            (DescendantBindingProbe::Freezing, Err(AdoptionRefusal::Freezing)),
            (DescendantBindingProbe::NotLive, Err(AdoptionRefusal::Closed)),
        ] {
            evidence.probes.insert(binding(at_birth), probe);
            assert_eq!(evidence.witness(&binding(at_birth), at_birth, descendant).map(|_| ()), expected);
        }
    }

    #[test]
    fn a_binding_point_distinguishes_logical_keys_at_the_same_cell() {
        let unit = BoundUnit::new_dated(POINT.cell, 0, [1; 10]).unwrap();
        let first = BindingRef { place: b"first".to_vec(), subject: [3; 32], intent: BindingIntent::Propose(unit) };
        let second = BindingRef { place: b"second".to_vec(), ..first.clone() };
        assert_ne!(first.point(POINT.cell), second.point(POINT.cell));
        let exact = BindingRef { intent: BindingIntent::Existing(unit), ..first.clone() };
        assert_eq!(first.point(POINT.cell), exact.point(POINT.cell));
    }

    #[test]
    fn proposals_create_exact_bytes_and_live_retries_cannot_change_them() {
        let unit = BoundUnit::new_dated(POINT.cell, 0, [3; 10]).unwrap();
        assert_eq!(POINT.decide(BindingIntent::Propose(unit), BindingState::Vacant),
            Ok(BindingDecision::Create(unit)));
        assert_eq!(POINT.decide(BindingIntent::Propose(unit), BindingState::Live(unit)),
            Ok(BindingDecision::Existing(unit)));
        let competitor = BoundUnit::new_dated(POINT.cell, 0, [4; 10]).unwrap();
        assert_eq!(POINT.decide(BindingIntent::Propose(competitor), BindingState::Live(unit)),
            Err(BindingRefusal::Conflict { current: unit }));
        assert_eq!(BoundUnit::from_bytes(&unit.bytes()), Some(unit));
        assert_eq!(unit.anchor().cell_number(), unit_prefix_number(&unit.bytes()).unwrap());
        assert_eq!(unit.anchor(), UnitAnchorKey::of(&unit.bytes()).unwrap());
        assert_eq!(GenerationUnit::from_unit(&unit.bytes()), None);
    }

    #[test]
    fn a_closed_proposal_and_a_missing_required_binding_cannot_create() {
        let old = BoundUnit::new_dated(POINT.cell, 0, [1; 10]).unwrap();
        assert_eq!(POINT.decide(BindingIntent::Propose(old), BindingState::Closed),
            Err(BindingRefusal::Closed));
        assert_eq!(POINT.decide(BindingIntent::Existing(old), BindingState::Vacant),
            Err(BindingRefusal::Closed));
        let successor = BoundUnit::new_dated(POINT.cell, 0, [2; 10]).unwrap();
        assert_eq!(POINT.decide(BindingIntent::Propose(successor), BindingState::Vacant),
            Ok(BindingDecision::Create(successor)));
        let other_cell = BindingPoint { cell: POINT.cell + 1, ..POINT };
        assert_eq!(other_cell.decide(BindingIntent::Propose(successor), BindingState::Vacant),
            Err(BindingRefusal::WrongCell));
    }

    #[test]
    fn a_binding_at_the_numeric_home_prefix_keeps_its_point_and_anchors_at_home() {
        use rtdb_domain::cell::Cell;
        use rtdb_value::key_id::HOME_UNIT_PREFIX;

        let unit = BoundUnit::new_dated(HOME_UNIT_PREFIX, 0, [1; 10]).unwrap();
        let point = BindingPoint { cell: HOME_UNIT_PREFIX, ..POINT };
        let anchor = Cell::of_unit_prefix(unit.anchor().cell_number());
        assert_eq!(anchor, Cell::Home);
        assert_ne!(Cell::At(point.cell), anchor);
        assert_eq!(point.decide(BindingIntent::Propose(unit), BindingState::Vacant),
            Ok(BindingDecision::Create(unit)));
    }
}
