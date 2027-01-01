//! Admissions and payload-free contributions retained by total indexes on erase.

#[path = "kept_total_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept_total_step;

use rtdb_value::error::public;
use rtdb_storage_encoding::index_key::{FieldValue, retained_field};
use {rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result}, rtdb_storage_encoding::id::TableRef};
use serde::{Deserialize, Serialize};

use super::{field_hash::hash_field, projection::{Kind as ProjectionKind, Ordered, Projection, RowImage, SumColumn, VersionId}, section::Summary};

pub use crate::sum_coverage::ErasedColumns;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ending;
pub use ending::Ending;

/// The group address shared by a total's ordered entries, read ranges and kept transfers.
pub fn total_group_key<'a>(place: &[u8], fields: impl Iterator<Item = FieldValue<'a>>) -> Option<Vec<u8>> {
    let mut group = crate::projection::group_prefix(place, fields.size_hint().0);
    for field in fields {
        kept_total_step::retained(retained_field(&field, &mut group))?;
    }
    Some(group)
}

/// A total projection admitted to survive removal of its contributing row payloads.
/// Construct this from the table's unit coverage at declaration admission.
pub struct AdmittedKeptTotal<'a> {
    projection: &'a Projection,
    partitions: &'a [String],
    group_by: &'a [String],
    sums: &'a [SumColumn],
}

impl<'a> AdmittedKeptTotal<'a> {
    pub fn admit(projection: &'a Projection, erased: ErasedColumns<'_>) -> Result<Self> {
        let ProjectionKind::Ordered(Ordered::KeptTotal { group_by } | Ordered::ExpiryFoldedTotal { group_by, .. }) = &projection.kind else {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Only a total can keep erased contributions"));
        };
        if erased.covers_projection(&projection.partitions, group_by, &projection.filters, &projection.sums) {
            let kind = public::ERASED_AGGREGATE_FIELD;
            return Err(Anomaly::from_code(kind.code(), "A kept total reads a field covered by erasable units"));
        }
        Ok(Self { projection, partitions: &projection.partitions, group_by, sums: &projection.sums })
    }

    fn group_and_measures(&self, row: &dyn RowImage) -> Option<(Vec<u8>, Vec<i128>)> {
        let fields = self.partitions.iter().chain(self.group_by).map(|name| row.field(name));
        let group = total_group_key(row.place(), fields)?;
        let sums = self.sums.iter().map(|column| column.unscaled(row)).collect();
        Some((group, sums))
    }

    /// Every retained field writes at least its type tag, including null.
    pub fn bare_place(&self) -> bool { self.partitions.is_empty() && self.group_by.is_empty() }

    /// The group and coefficients for an operation that already binds the projection.
    pub fn retained_group(&self, row: &dyn RowImage) -> Option<KeptGroup> {
        let (group, sums) = self.group_and_measures(row)?;
        KeptGroup::new(group, sums)
    }

    /// Derive only the admitted group and measures.
    /// A carry has no id, version, source value array, unit, filter payload or router key.
    pub fn contribution(&self, row: &dyn RowImage) -> Option<KeptContribution> {
        let (group, sums) = self.group_and_measures(row)?;
        let (rows, length, sums) = kept_total_step::carry(sums);
        Some(KeptContribution {
            projection: self.projection.identity(),
            expiry_folded: matches!(self.projection.kind, ProjectionKind::Ordered(Ordered::ExpiryFoldedTotal { .. })),
            group,
            summary: Summary { rows, length, sums },
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptContribution {
    projection: [u8; 32],
    expiry_folded: bool,
    group: Vec<u8>,
    summary: Summary,
}

impl KeptContribution {
    pub fn projection(&self) -> [u8; 32] { self.projection }
    pub fn expiry_folded(&self) -> bool { self.expiry_folded }
    pub fn group(&self) -> &[u8] { &self.group }
    pub fn summary(&self) -> &Summary { &self.summary }
}

/// One kept transfer's ordered group and exact coefficients.
/// The author binds it to its original event and projection before sealing the decision.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(try_from = "(Vec<u8>, Vec<i128>)")]
pub struct KeptGroup {
    key: Vec<u8>,
    sums: Vec<i128>,
}

impl Serialize for KeptGroup {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        (&self.key, &self.sums).serialize(serializer)
    }
}

impl TryFrom<(Vec<u8>, Vec<i128>)> for KeptGroup {
    type Error = &'static str;

    fn try_from((key, sums): (Vec<u8>, Vec<i128>)) -> std::result::Result<Self, Self::Error> {
        Self::new(key, sums).ok_or("a kept group is an ordered place with its fields")
    }
}

impl KeptGroup {
    pub fn new(key: Vec<u8>, sums: Vec<i128>) -> Option<Self> {
        let mut group = rtdb_storage_encoding::index_key::skip_ordered_component(&key)?;
        if !kept_total_step::has_payload(group.len(), sums.len()) { return None; }
        while kept_total_step::has_field(group.len()) { group = rtdb_storage_encoding::index_key::skip_ordered_field(group)?; }
        Some(Self { key, sums })
    }

    pub fn key(&self) -> &[u8] { &self.key }
    pub fn sums(&self) -> &[i128] { &self.sums }

    pub fn contribution(&self, projection: [u8; 32], expiry_folded: bool) -> KeptContribution {
        let (rows, length, sums) = kept_total_step::carry(self.sums.clone());
        KeptContribution {
            projection, expiry_folded, group: self.key.clone(),
            summary: Summary { rows, length, sums },
        }
    }
}

/// Receipt evidence identifies the kept total without disclosing any group
/// key, measure value, or erased subject.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct KeptTotalIdentity {
    pub database: [u8; 16],
    pub table: TableRef,
    pub index: String,
    pub generation: u64,
    pub projection: [u8; 32],
}

/// One counted event an owner operation ends: the visible version of a row an erase removes, counted into a kept total
/// (SHARD-v2 R44). It names the ending record (its database and version), the shard that owns the row's cell there, the
/// projection section and logical place that count it, the row and its ended version, and its expiry evidence: the
/// row's expiry deadline as the ending cut read it, `None` where the row has none. A row expired at the ending cut is
/// the expiry fold's to count, never an erase's ([`Self::unexpired_at`]).
///
/// Its [`Self::id`] commits to the counted event itself (database, table generation, projection, place, row, version and
/// deadline) and not to what ends it, so the settle-once ledger keyed by it settles the event exactly once per place, whichever
/// operation, owner or replay presents it again. The record carrying it is sealed by the log, and the applying owner checks
/// every field, `ended_at` and `owner` included, against that record and its own head before it settles anything, so an
/// identity naming another event, place, owner or cut is refused.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KeptEvent {
    pub database: [u8; 16],
    /// The version of the record that ends the event.
    pub ended_at: u64,
    /// The shard that owns the row's cell at `ended_at`: the owner whose partial counts it.
    pub owner: u32,
    pub table: TableRef,
    pub generation: u64,
    pub projection: [u8; 32],
    pub place: Vec<u8>,
    /// The exact row version the operation ends.
    pub version: VersionId,
    /// The row's expiry deadline at the ending cut, in microseconds.
    pub deadline: Option<i64>,
}

impl KeptEvent {
    /// The event's identity, the settle-once ledger's key: a domain-separated digest of the counted event, every field but
    /// the ending's `ended_at` and `owner`.
    pub fn id(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new_with_prefix(b"rtdb.kept/event/v2\0");
        digest.update(self.database);
        hash_field(&mut digest, &self.table.schema);
        hash_field(&mut digest, &self.table.table);
        digest.update(self.generation.to_be_bytes());
        digest.update(self.projection);
        hash_field(&mut digest, &self.place);
        digest.update(self.version.to_bytes());
        let (tag, deadline) = kept_total_step::evidence(self.deadline);
        digest.update([tag]);
        if let Some(at) = deadline { digest.update(at.to_be_bytes()); }
        digest.finalize().into()
    }

    /// Whether the expiry evidence shows the row unexpired at `time`, the ending cut's: only then does the ending count it.
    pub fn unexpired_at(&self, time: i64) -> bool { kept_total_step::unexpired(self.deadline, time) }

    /// What ends the version at the ending record, whose system time is `time`.
    pub fn ending(&self, time: i64) -> Ending {
        let (source, cut) = kept_total_step::ending_points(self.version.system_from, self.version.version, time, self.ended_at);
        ending::ends(source, self.deadline, cut)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use super::*;
    use crate::projection::VersionId;
    use rtdb_storage_encoding::index_key::ordered_component;

    struct Row;
    impl RowImage for Row {
        fn place(&self) -> &[u8] { b"home" }
        fn id(&self) -> &[u8] { panic!("a carry must not read the row id") }
        fn version(&self) -> VersionId { panic!("a carry must not read the source version") }
        fn field(&self, column: &str) -> FieldValue<'_> {
            match column {
                "public_value" => FieldValue::Int64(17),
                "public_decimal" => FieldValue::Decimal(-12345),
                _ => panic!("a carry read an erased field"),
            }
        }
    }

    fn total(group_by: &[&str], sums: &[&str]) -> Projection {
        Projection {
            kind: ProjectionKind::Ordered(Ordered::KeptTotal { group_by: group_by.iter().map(|column| (*column).into()).collect() }),
            partitions: Vec::new(), filters: Vec::new(),
            sums: sums.iter().map(|column| SumColumn::Int64((*column).into())).collect(), typed_recipe: None,
        }
    }

    #[test]
    fn retained_addresses_keep_field_order_escapes_and_nan_payloads() {
        let place = b"a\0b";
        let values = [
            FieldValue::Binary(b"\0"), FieldValue::Int64(i64::MIN), FieldValue::Null,
            FieldValue::Float64(f64::from_bits(0xfff0_0000_0000_0001)),
        ];
        let mut expected = ordered_component(place);
        for field in &values { assert!(retained_field(field, &mut expected)); }
        assert_eq!(total_group_key(place, values.into_iter()), Some(expected));
        assert_eq!(total_group_key(place, [FieldValue::Int64(1), FieldValue::Decimal(1)].into_iter()), None);
    }

    #[test]
    fn fixed_width_groups_fit_the_place_allocation_and_serialize_as_checked_tuples() {
        fn digest(value: &impl Serialize) -> [u8; 32] {
            let mut writer = rtdb_storage_encoding::digest::Sha256Writer::with_prefix(b"group");
            writer.value(value);
            writer.finalize()
        }
        let place = b"warehouse";
        let mut expected = crate::projection::group_prefix(place, 64);
        let start = expected.as_ptr();
        for value in 0..64 { assert!(retained_field(&FieldValue::Int64(value), &mut expected)); }
        assert_eq!(expected.as_ptr(), start);
        let key = total_group_key(place, (0..64).map(FieldValue::Int64)).unwrap();
        assert_eq!(key, expected);
        for sums in [vec![], vec![i128::MIN, 0, i128::MAX]] {
            let parts = (key.clone(), sums);
            let group = KeptGroup::try_from(parts.clone()).unwrap();
            assert_eq!(digest(&group), digest(&parts));
        }
        assert!(KeptGroup::try_from((ordered_component(place), Vec::<i128>::new())).is_err());
        assert!(KeptGroup::try_from((vec![0_u8, 3], vec![1_i128])).is_err());
    }

    #[test]
    fn a_detached_group_matches_its_bound_contribution_including_partitions() {
        let erased = ErasedColumns::WholeRow;
        let count = total(&[], &[]);
        let checked = AdmittedKeptTotal::admit(&count, erased).unwrap();
        assert!(checked.bare_place());
        assert_eq!(checked.retained_group(&Row), None);

        let uncovered = BTreeSet::from(["public_value".into(), "public_decimal".into()]);
        for partition in [false, true] {
            let mut projection = total(&[], &[]);
            if partition {
                projection.partitions.push("public_value".into());
            } else {
                projection.sums.push(SumColumn::Decimal { column: "public_decimal".into(), precision: 8, scale: 2 });
            }
            let checked = AdmittedKeptTotal::admit(&projection, ErasedColumns::Except(&uncovered)).unwrap();
            assert_eq!(checked.bare_place(), !partition);
            let group = checked.retained_group(&Row).unwrap();
            assert_eq!(group.contribution(projection.identity(), false), checked.contribution(&Row).unwrap());
        }
    }

    #[test]
    fn a_kept_total_refuses_erased_measures_and_group_keys() {
        let erased = BTreeSet::from(["secret".into()]);
        let kind = public::ERASED_AGGREGATE_FIELD;
        for invalid in [total(&[], &["secret"]), total(&["secret"], &[])] {
            let Err(error) = AdmittedKeptTotal::admit(&invalid, ErasedColumns::Columns(&erased)) else { panic!("accepted an erased field"); };
            assert_eq!(error.code.detail, Some(kind));
        }
        let invalid = total(&[], &["public_value"]);
        assert!(AdmittedKeptTotal::admit(&invalid, ErasedColumns::WholeRow).is_err());
    }

    #[test]
    fn a_controlled_total_carry_contains_only_its_admitted_group_and_summary() {
        let count = total(&[], &[]);
        let carry = AdmittedKeptTotal::admit(&count, ErasedColumns::WholeRow).unwrap().contribution(&Row).unwrap();
        assert_eq!(carry.group(), ordered_component(b"home").as_slice());
        assert_eq!(carry.summary(), &Summary { rows: 1, length: 0, sums: vec![] });

        let erased = BTreeSet::from(["secret".into()]);
        let sum = total(&["public_value"], &["public_value"]);
        let carry = AdmittedKeptTotal::admit(&sum, ErasedColumns::Columns(&erased)).unwrap().contribution(&Row).unwrap();
        assert_eq!(carry.summary(), &Summary { rows: 1, length: 0, sums: vec![17] });
    }

    #[test]
    fn a_kept_decimal_total_carries_only_uncovered_coefficients() {
        let mut projection = total(&[], &[]);
        projection.sums = vec![SumColumn::Decimal { column: "public_decimal".into(), precision: 8, scale: 2 }];
        let covered = BTreeSet::from(["public_decimal".into()]);
        let Err(error) = AdmittedKeptTotal::admit(&projection, ErasedColumns::Columns(&covered)) else { panic!("accepted a covered decimal") };
        assert_eq!(error.code.detail, Some(public::ERASED_AGGREGATE_FIELD));

        let uncovered = BTreeSet::from(["secret".into()]);
        let carry = AdmittedKeptTotal::admit(&projection, ErasedColumns::Columns(&uncovered)).unwrap().contribution(&Row).unwrap();
        assert_eq!(carry.group(), ordered_component(b"home").as_slice());
        assert_eq!(carry.summary(), &Summary { rows: 1, length: 0, sums: vec![-12345] });
    }

    /// SHARD-v2 R44: the event identity commits to the counted event, so no two events or places share one, while another
    /// ending of the same event (another record, another owner) names the same one; the expiry evidence admits only a row
    /// unexpired at the ending cut.
    #[test]
    fn a_kept_event_identity_commits_to_the_counted_event_and_its_expiry_evidence() {
        let event = KeptEvent {
            database: [1; 16], ended_at: 9, owner: 2, table: TableRef::new("app", "rows"), generation: 1, projection: [7; 32],
            place: b"eu".to_vec(), version: VersionId { iid: [5; 16], system_from: 100, version: 0, ordinal: 3 }, deadline: Some(500),
        };
        assert_eq!(KeptEvent { ended_at: 10, owner: 3, ..event.clone() }.id(), event.id(), "the same event, ended again");
        let changed = [
            KeptEvent { database: [2; 16], ..event.clone() },
            KeptEvent { table: TableRef::new("app", "other"), ..event.clone() },
            KeptEvent { generation: 2, ..event.clone() },
            KeptEvent { projection: [8; 32], ..event.clone() },
            KeptEvent { place: b"us".to_vec(), ..event.clone() },
            KeptEvent { version: VersionId { iid: [6; 16], ..event.version }, ..event.clone() },
            KeptEvent { version: VersionId { version: 1, ..event.version }, ..event.clone() },
            KeptEvent { version: VersionId { ordinal: 4, ..event.version }, ..event.clone() },
            KeptEvent { deadline: None, ..event.clone() },
        ];
        for other in &changed {
            assert_ne!(other.id(), event.id(), "{other:?}");
        }
        let hex: String = event.id().iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(hex, "fbfd4b3abaeb37b2498f8c078cd95a06172c8d1f6651e067825d60a031ec9a69");
        assert!(event.unexpired_at(499));
        assert!(!event.unexpired_at(500), "a row whose deadline the ending cut reached is the expiry fold's");
        assert_eq!(event.ending(499), Ending::Erase);
        assert_eq!(event.ending(500), Ending::Expiry);
        assert!(KeptEvent { deadline: None, ..event }.unexpired_at(i64::MAX));
    }
}
