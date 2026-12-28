//! Lossless ordered-index entry decoding and encoding fidelity helpers.

use rtdb_storage_encoding::index_key::{OrderedField, split_ordered_field, split_ordered_component, split_retained_field};
use sha2::{Digest, Sha256};

use crate::{
    derive::carries_valid_slices,
    projection::{KeyForm, Kind, Ordered, Projection, VersionId},
    section::{SignedEntry, ValidSlice},
};

#[path = "encoding_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod encoding_step;
use encoding_step::{self as step, KeyColumns};

pub(crate) fn hash_field(digest: &mut Sha256, bytes: impl AsRef<[u8]>) {
    let bytes = bytes.as_ref();
    digest.update(step::length_word(bytes.len()).to_be_bytes());
    digest.update(bytes);
}

/// Whether an indexed column's encoded key bytes recover the exact stored column value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ColumnFidelity {
    /// The exact stored column value can be reconstructed from the index entry with zero loss.
    Lossless,
    /// The index key is lossy (e.g., hashed, truncated, collated/analyzed text, spatial cell, quantized vector)
    /// and cannot be used to answer index-only projections or exact residual predicates.
    Lossy,
}

impl ColumnFidelity {
    pub const fn is_lossless(self) -> bool {
        matches!(self, Self::Lossless)
    }
}

/// Logical key components decoded from an ordered index entry key.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedOrderedKey {
    pub place: Vec<u8>,
    pub partitions: Vec<OrderedField>,
    pub key_values: Vec<OrderedField>,
    pub id: Vec<u8>,
    pub version: Option<VersionId>,
    pub valid: Option<ValidSlice>,
}

/// Full decoded representation of a row-exact ordered [`SignedEntry`].
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedOrderedEntry {
    pub place: Vec<u8>,
    pub partitions: Vec<OrderedField>,
    pub key_values: Vec<OrderedField>,
    pub id: Vec<u8>,
    pub version: VersionId,
    pub valid: Option<ValidSlice>,
    pub expires: Option<i64>,
    pub filter_values: Vec<OrderedField>,
}

/// Returns `(partition_arity, key_arity, key_form, filter_arity, has_temporal_suffix)` when `projection`
/// encodes lossless row-exact ordered entries using `rtdb_storage_encoding::index_key` scalar framing.
///
/// Returns `None` for non-row-exact or custom-codec projections (`Text`, `SqlText`, `Spatial`,
/// `Vector`, `Ordered::SqlRows`).
pub fn ordered_entry_layout(projection: &Projection) -> Option<(usize, usize, KeyForm, usize, bool)> {
    let Kind::Ordered(ordered) = &projection.kind else {
        return None;
    };
    let key_arity = step::key_arity(key_columns(ordered))?;
    Some((
        projection.partitions.len(),
        key_arity,
        ordered.key_form(),
        projection.filters.len(),
        carries_valid_slices(projection),
    ))
}

fn key_columns(ordered: &Ordered) -> KeyColumns {
    match ordered {
        Ordered::Rows { columns } | Ordered::SlicedRows { columns } => KeyColumns::Rows(columns.len()),
        Ordered::Total { group_by }
        | Ordered::KeptTotal { group_by }
        | Ordered::ExpiryFoldedTotal { group_by, .. } => KeyColumns::Groups(group_by.len()),
        Ordered::SqlRows { .. } => KeyColumns::Sql,
    }
}

/// The first `arity` fields of `bytes` as `split` reads them, and the bytes after them.
fn split_fields<'a>(
    bytes: &'a [u8],
    arity: usize,
    split: impl Fn(&[u8]) -> Option<(OrderedField, &[u8])>,
) -> Option<(Vec<OrderedField>, &'a [u8])> {
    let mut fields = Vec::with_capacity(arity);
    let mut rest = bytes;
    while step::reads_more(fields.len(), arity) {
        let (field, next) = split(rest)?;
        fields.push(field);
        rest = next;
    }
    Some((fields, rest))
}

/// Decodes the key bytes of an ordered index entry into `(place, partitions, key_values, id, temporal)`.
/// The partitions are in the ordered form in every projection, and the key values in the form that the projection gives.
pub fn decode_ordered_key(
    key: &[u8],
    partition_arity: usize,
    key_arity: usize,
    key_form: KeyForm,
    has_temporal_suffix: bool,
) -> Option<DecodedOrderedKey> {
    let (logical_key, version, valid) = if has_temporal_suffix {
        let (prefix, slice) = ValidSlice::split(key)?;
        let (logical_key, version_bytes) = prefix.split_last_chunk::<{ VersionId::ENCODED }>()?;
        (
            logical_key,
            Some(VersionId::decode(version_bytes)),
            Some(slice),
        )
    } else {
        (key, None, None)
    };

    let (place, rest) = split_ordered_component(logical_key)?;
    let (partitions, rest) = split_fields(rest, partition_arity, split_ordered_field)?;
    let (key_values, rest) = split_fields(rest, key_arity, |bytes| key_form.split(bytes))?;
    let (id, trailing) = split_ordered_component(rest)?;
    if !step::is_spent(trailing.len()) {
        return None;
    }
    Some(DecodedOrderedKey {
        place,
        partitions,
        key_values,
        id,
        version,
        valid,
    })
}

/// Decodes the filter payload and optional 8-byte big-endian expiry tail from an index entry's `payload`.
pub fn decode_filter_payload(
    payload: &[u8],
    filter_arity: usize,
    has_expiry_tail: bool,
) -> Option<(Vec<OrderedField>, Option<i64>)> {
    let (fields, tail) = payload.split_at_checked(step::tail_start(payload.len(), has_expiry_tail)?)?;
    let expires = tail.first_chunk::<8>().and_then(|stored| step::expiry(i64::from_be_bytes(*stored)));
    let (filter_values, rest) = split_fields(fields, filter_arity, split_retained_field)?;
    step::is_spent(rest.len()).then_some((filter_values, expires))
}

/// Decodes a complete row-exact ordered [`SignedEntry`] into its lossless column components.
pub fn decode_ordered_entry(
    entry: &SignedEntry,
    partition_arity: usize,
    key_arity: usize,
    key_form: KeyForm,
    filter_arity: usize,
    has_temporal_suffix: bool,
) -> Option<DecodedOrderedEntry> {
    let key = decode_ordered_key(&entry.key, partition_arity, key_arity, key_form, has_temporal_suffix)?;
    if !step::agrees(key.version.map(|version| version == entry.version)) {
        return None;
    }
    let (filter_values, expires) = decode_filter_payload(&entry.payload, filter_arity, has_temporal_suffix)?;
    Some(DecodedOrderedEntry {
        place: key.place,
        partitions: key.partitions,
        key_values: key.key_values,
        id: key.id,
        version: entry.version,
        valid: key.valid,
        expires,
        filter_values,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_storage_encoding::index_key::FieldValue;

    use crate::{
        derive::{IndexTarget, ProjectableImage, signed},
        projection::{FlatRouting, Kind, Ordered, Projection, RowImage, VersionId},
        section::Sign,
    };

    use super::*;

    fn decode_projection_entry(projection: &Projection, entry: &SignedEntry) -> Option<DecodedOrderedEntry> {
        let (partitions, keys, form, filters, sliced) = ordered_entry_layout(projection)?;
        decode_ordered_entry(entry, partitions, keys, form, filters, sliced)
    }

    struct TestRow {
        place: Vec<u8>,
        id: Vec<u8>,
        version: VersionId,
        expires: Option<i64>,
        fields: BTreeMap<String, OrderedField>,
    }

    impl RowImage for &TestRow {
        fn place(&self) -> &[u8] { &self.place }
        fn id(&self) -> &[u8] { &self.id }
        fn version(&self) -> VersionId { self.version }
        fn field(&self, column: &str) -> FieldValue<'_> {
            match self.fields.get(column) {
                None | Some(OrderedField::Null) => FieldValue::Null,
                Some(OrderedField::Bool(v)) => FieldValue::Bool(*v),
                Some(OrderedField::Int64(v)) => FieldValue::Int64(*v),
                Some(OrderedField::Float64(v)) => FieldValue::Float64(*v),
                Some(OrderedField::Utf8(v)) => FieldValue::Utf8(v),
                Some(OrderedField::Binary(v)) => FieldValue::Binary(v),
                Some(OrderedField::Timestamp(v)) => FieldValue::Timestamp(*v),
                Some(OrderedField::Id(v)) => FieldValue::Id(v),
            }
        }
    }

    impl ProjectableImage for TestRow {
        type Backfill = ();
        fn project<'a>(&'a self, _added: &'a [()]) -> impl RowImage + 'a { self }
        fn expires(&self) -> Option<i64> { self.expires }
    }

    #[test]
    fn ordered_sliced_entry_round_trips_place_partitions_keys_filters_id_valid_and_expiry() {
        let projection = Projection {
            kind: Kind::Ordered(Ordered::SlicedRows {
                columns: vec!["score".into(), "label".into(), "active".into()],
            }),
            partitions: vec!["region".into()],
            filters: vec!["tag".into(), "ts".into()],
            sums: Vec::new(),
            typed_recipe: None,
        };
        let row = TestRow {
            place: b"tenant\0a".to_vec(),
            id: b"row\0\x01id".to_vec(),
            version: VersionId { iid: [0x2a; 16], system_from: 100, version: 7, ordinal: 3 },
            expires: Some(9_000),
            fields: BTreeMap::from([
                ("region".into(), OrderedField::Utf8("eu-west".into())),
                ("score".into(), OrderedField::Int64(-42)),
                ("label".into(), OrderedField::Utf8("vip\0gold".into())),
                ("active".into(), OrderedField::Bool(true)),
                ("tag".into(), OrderedField::Binary(b"\0bin".to_vec())),
                ("ts".into(), OrderedField::Timestamp(1_234_567)),
            ]),
        };
        let target = IndexTarget::unrouted(rtdb_storage_encoding::id::TableRef::new("app", "orders"), 1, projection.clone());
        let mut entries = Vec::new();
        signed(&target, (7, 100), &row, Sign::Plus, &[(500, 1500)], true, &mut entries);
        assert_eq!(entries.len(), 1);

        let decoded = decode_projection_entry(&projection, &entries[0]).expect("decodes sliced entry");
        assert_eq!(decoded.place, b"tenant\0a");
        assert_eq!(decoded.id, b"row\0\x01id");
        assert_eq!(decoded.version, row.version);
        assert_eq!(decoded.valid, Some(ValidSlice { from: 500, to: 1500 }));
        assert_eq!(decoded.expires, Some(9_000));
        assert_eq!(decoded.partitions, vec![OrderedField::Utf8("eu-west".into())]);
        assert_eq!(
            decoded.key_values,
            vec![
                OrderedField::Int64(-42),
                OrderedField::Utf8("vip\0gold".into()),
                OrderedField::Bool(true),
            ]
        );
        assert_eq!(
            decoded.filter_values,
            vec![
                OrderedField::Binary(b"\0bin".to_vec()),
                OrderedField::Timestamp(1_234_567),
            ]
        );
    }

    #[test]
    fn ordered_atemporal_entry_round_trips_and_rejects_corrupt_tail() {
        let projection = Projection {
            kind: Kind::Ordered(Ordered::Rows { columns: vec!["k".into(), "f".into()] }),
            partitions: Vec::new(),
            filters: Vec::new(),
            sums: Vec::new(),
            typed_recipe: None,
        };
        let row = TestRow {
            place: b"home".to_vec(),
            id: b"id-1".to_vec(),
            version: VersionId { iid: [1; 16], system_from: 10, version: 2, ordinal: 0 },
            expires: None,
            fields: BTreeMap::from([
                ("k".into(), OrderedField::Null),
                ("f".into(), OrderedField::Float64(-0.0)),
            ]),
        };
        let derived = projection.delta((2, 10), None, Some(&&row), &FlatRouting);
        let decoded = decode_projection_entry(&projection, &derived[0]).expect("decodes atemporal entry");
        assert_eq!(decoded.place, b"home");
        assert_eq!(decoded.id, b"id-1");
        assert_eq!(decoded.valid, None);
        assert_eq!(decoded.expires, None);
        assert_eq!(decoded.key_values[0], OrderedField::Null);
        let OrderedField::Float64(f) = decoded.key_values[1] else { panic!("expected float") };
        assert_eq!(f.to_bits(), (-0.0f64).to_bits());

        let mut corrupt = derived[0].clone();
        corrupt.key.push(0x99);
        assert!(decode_projection_entry(&projection, &corrupt).is_none());
    }

    /// A total's group keeps the bits of each NaN. The ordered form has one NaN, and the word of another is damage there.
    #[test]
    fn a_total_gives_its_group_back_bit_for_bit_and_a_partition_holds_one_nan() {
        let total = |kind| Projection {
            kind: Kind::Ordered(kind), partitions: vec!["p".into()], filters: Vec::new(), sums: Vec::new(), typed_recipe: None,
        };
        let group_by = || vec!["g".to_owned()];
        let bits = [0x7fff_ffff_ffff_ffff, 0x7ff0_0000_0000_0001, u64::MAX, f64::NAN.to_bits(), 1 << 63, 0, 1.5_f64.to_bits()];
        for reading in bits {
            let value = OrderedField::Float64(f64::from_bits(reading));
            let row = TestRow {
                place: b"home".to_vec(), id: b"id-1".to_vec(),
                version: VersionId { iid: [1; 16], system_from: 10, version: 2, ordinal: 0 }, expires: None,
                fields: BTreeMap::from([("p".into(), value.clone()), ("g".into(), value)]),
            };
            let read = |kind| {
                let projection = total(kind);
                let target = IndexTarget::new(rtdb_storage_encoding::id::TableRef::new("app", "readings"), 0, projection.clone(), &[]);
                let mut entries = Vec::new();
                signed(&target, (2, 10), &row, Sign::Plus, &[(0, 100)], true, &mut entries);
                let decoded = decode_projection_entry(&projection, &entries[0]).expect("decodes a total's entry");
                let ([OrderedField::Float64(p)], [OrderedField::Float64(g)]) = (&decoded.partitions[..], &decoded.key_values[..])
                    else { panic!("expected floats") };
                (p.to_bits(), g.to_bits())
            };
            let one = if f64::from_bits(reading).is_nan() { f64::NAN.to_bits() } else { reading };
            assert_eq!(read(Ordered::Total { group_by: group_by() }), (one, reading));
            assert_eq!(read(Ordered::KeptTotal { group_by: group_by() }), (one, reading));
            assert_eq!(read(Ordered::ExpiryFoldedTotal { group_by: group_by(), keeps_erased: false }), (one, reading));
            assert_eq!(read(Ordered::SlicedRows { columns: group_by() }), (one, one));
        }
    }
}
