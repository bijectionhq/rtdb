//! Lossless ordered-index entry decoding and encoding fidelity helpers.

use rtdb_value::index_key::{OrderedField, split_ordered_field, split_ordered_place};
use sha2::{Digest, Sha256};

use crate::{
    derive::carries_valid_slices,
    projection::{Kind, Ordered, Projection, VersionId},
    section::{SignedEntry, ValidSlice},
};

pub(crate) fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (part, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(*part)
}

pub(crate) fn hash_field(digest: &mut Sha256, bytes: impl AsRef<[u8]>) {
    let bytes = bytes.as_ref();
    digest.update((bytes.len() as u64).to_be_bytes());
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

/// Returns `(partition_arity, key_arity, filter_arity, has_temporal_suffix)` when `projection`
/// encodes lossless row-exact ordered entries using `rtdb_value::index_key` scalar framing.
///
/// Returns `None` for non-row-exact or custom-codec projections (`Text`, `SqlText`, `Spatial`,
/// `Vector`, `Ordered::SqlRows`, `Ordered::TotalClearance`).
pub fn ordered_entry_layout(projection: &Projection) -> Option<(usize, usize, usize, bool)> {
    let Kind::Ordered(ordered) = &projection.kind else {
        return None;
    };
    let key_arity = match ordered {
        Ordered::Rows { columns } | Ordered::SlicedRows { columns } => columns.len(),
        Ordered::Total { group_by }
        | Ordered::KeptTotal { group_by }
        | Ordered::ExpiryFoldedTotal { group_by, .. } => group_by.len(),
        Ordered::SqlRows { .. } | Ordered::TotalClearance { .. } => return None,
    };
    Some((
        projection.partitions.len(),
        key_arity,
        projection.filters.len(),
        carries_valid_slices(projection),
    ))
}

/// Decodes the key bytes of an ordered index entry into `(place, partitions, key_values, id, temporal)`.
pub fn decode_ordered_key(
    key: &[u8],
    partition_arity: usize,
    key_arity: usize,
    has_temporal_suffix: bool,
) -> Option<DecodedOrderedKey> {
    let (logical_key, version, valid) = if has_temporal_suffix {
        let (prefix, slice) = ValidSlice::split(key)?;
        let version_start = prefix.len().checked_sub(VersionId::ENCODED)?;
        let version_bytes: &[u8; VersionId::ENCODED] = prefix[version_start..].try_into().ok()?;
        (
            &prefix[..version_start],
            Some(VersionId::decode(version_bytes)),
            Some(slice),
        )
    } else {
        (key, None, None)
    };

    let (place, mut rest) = split_ordered_place(logical_key)?;
    let mut partitions = Vec::with_capacity(partition_arity);
    for _ in 0..partition_arity {
        let (field, next) = split_ordered_field(rest)?;
        partitions.push(field);
        rest = next;
    }
    let mut key_values = Vec::with_capacity(key_arity);
    for _ in 0..key_arity {
        let (field, next) = split_ordered_field(rest)?;
        key_values.push(field);
        rest = next;
    }
    let (id, trailing) = split_ordered_place(rest)?;
    if !trailing.is_empty() {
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
    let (mut rest, expires) = if has_expiry_tail {
        let (prefix, tail) = payload.split_last_chunk::<8>()?;
        let raw = i64::from_be_bytes(*tail);
        (prefix, (raw < i64::MAX).then_some(raw))
    } else {
        (payload, None)
    };
    let mut filter_values = Vec::with_capacity(filter_arity);
    for _ in 0..filter_arity {
        let (field, next) = rtdb_value::index_key::split_retained_field(rest)?;
        filter_values.push(field);
        rest = next;
    }
    if !rest.is_empty() {
        return None;
    }
    Some((filter_values, expires))
}

/// Decodes a complete row-exact ordered [`SignedEntry`] into its lossless column components.
pub fn decode_ordered_entry(
    entry: &SignedEntry,
    partition_arity: usize,
    key_arity: usize,
    filter_arity: usize,
    has_temporal_suffix: bool,
) -> Option<DecodedOrderedEntry> {
    let key = decode_ordered_key(&entry.key, partition_arity, key_arity, has_temporal_suffix)?;
    if let Some(key_version) = key.version
        && key_version != entry.version
    {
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

/// Decodes a [`SignedEntry`] produced by `projection`, returning `None` if `projection` is not a
/// lossless ordered row projection or if `entry` is malformed.
pub fn decode_projection_entry(projection: &Projection, entry: &SignedEntry) -> Option<DecodedOrderedEntry> {
    let (partition_arity, key_arity, filter_arity, has_temporal_suffix) = ordered_entry_layout(projection)?;
    decode_ordered_entry(entry, partition_arity, key_arity, filter_arity, has_temporal_suffix)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_value::index_key::FieldValue;

    use crate::{
        derive::{IndexTarget, ProjectableImage, signed},
        projection::{FlatRouting, Kind, Ordered, Projection, RowImage, VersionId},
        section::Sign,
    };

    use super::*;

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
        let target = IndexTarget::unrouted(rtdb_value::id::TableRef::new("app", "orders"), 1, projection.clone());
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
}
