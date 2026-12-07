use std::{cell::OnceCell, sync::Arc};

use arrow_array::{
    Array, BinaryArray, FixedSizeBinaryArray, Int64Array, StringArray, StructArray,
    UInt8Array, UInt64Array,
};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use rtdb_budget::credit::Credit;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    FundedAllocation, FundedBatch, FundedBinaryBuilder, FundedColumn, FundedColumnBuilder,
    FundedFixedSizeBinaryBuilder, FundedInt64Builder, FundedStringBuilder, FundedUInt8Builder,
    FundedUInt64Builder,
};
use rtdb_value::{id::Iid, error::Result, timestamp::Timestamp};

use super::{
    format_error,
    key::{AtomRef, Bucket, arrow},
    postings::{KeyBatch, ProjectedKeys, Tuple},
    tree::{Address, AddressRef, IndexRevision, Key, KeyRef, Measure, MeasureDomain, Pointer},
};

type Reference = (Option<IndexRevision>, Option<Arc<Pointer>>);

struct FenceAddressBuffer {
    values: Buffer,
    _memory: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for FenceAddressBuffer {
    fn as_ref(&self) -> &[u8] {
        self.values.as_slice()
    }
}

fn fields(first: DataType, last: DataType) -> Vec<Field> {
    vec![
        Field::new("revision", DataType::Int64, true),
        Field::new("revision_transaction", DataType::Int64, true),
        Field::new("digest", DataType::Utf8, true),
        Field::new("generation", DataType::Int64, true),
        Field::new("size", DataType::UInt64, true),
        Field::new("entries", DataType::UInt64, true),
        Field::new("measure_count", DataType::UInt64, true),
        Field::new("measure_domain", DataType::FixedSizeBinary(3), true),
        Field::new("measure_sum", DataType::FixedSizeBinary(32), true),
        Field::new("first", first, false),
        Field::new("last", last, false),
    ]
}

fn fence_fields() -> Vec<Field> {
    vec![
        Field::new("key_kind", DataType::UInt8, false),
        Field::new("bucket_level", DataType::UInt8, true),
        Field::new("bucket_start", DataType::UInt64, true),
        Field::new("iid", DataType::FixedSizeBinary(16), true),
        Field::new("entity_key", DataType::Binary, true),
        Field::new("system_time", DataType::Int64, true),
        Field::new("fence_transaction", DataType::Int64, true),
    ]
}

pub(super) fn encode(
    references: &[(Option<IndexRevision>, Option<&Pointer>)],
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let width = references
        .iter()
        .filter_map(|(_, pointer)| *pointer)
        .flat_map(|pointer| [&pointer.first, &pointer.last])
        .filter_map(|key| match key.view() {
            KeyRef::Posting(_, tuple, _) => Some(tuple.len()),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    let rows = references.len();
    let credit = Credit::with_chunk(budget, 0);
    let mut revisions = FundedInt64Builder::with_capacity(&credit, rows)?;
    let mut revision_transactions = FundedInt64Builder::with_capacity(&credit, rows)?;
    let mut digests = FundedStringBuilder::with_capacity(&credit, rows, 64 * rows)?;
    let mut generations = FundedInt64Builder::with_capacity(&credit, rows)?;
    let mut sizes = FundedUInt64Builder::with_capacity(&credit, rows)?;
    let mut counts = FundedUInt64Builder::with_capacity(&credit, rows)?;
    let mut measure_counts = FundedUInt64Builder::with_capacity(&credit, rows)?;
    let mut measure_domains = FundedFixedSizeBinaryBuilder::with_capacity(&credit, rows, 3)?;
    let mut measure_sums = FundedFixedSizeBinaryBuilder::with_capacity(&credit, rows, 32)?;
    for &(revision, pointer) in references {
        revisions.append_option(revision.map(|revision| revision.time.0))?;
        revision_transactions.append_option(revision.map(|revision| revision.transaction))?;
        digests.append_option(pointer.map(|pointer| pointer.digest.as_str()))?;
        generations.append_option(pointer.map(|pointer| pointer.generation))?;
        sizes.append_option(pointer.map(|pointer| pointer.size as u64))?;
        counts.append_option(pointer.map(|pointer| pointer.entries))?;
        measure_counts.append_option(pointer.map(|pointer| pointer.measure.count))?;
        if let Some(pointer) = pointer {
            measure_domains.append_value(&measure_domain_bytes(pointer.measure.domain))?;
            measure_sums.append_value(&pointer.measure.sum)?;
        } else {
            measure_domains.append_null()?;
            measure_sums.append_null()?;
        }
    }
    let first = encode_fences(
        width,
        references.iter().map(|(_, pointer)| pointer.map(|p| p.first.view())),
        budget,
    )?;
    let last = encode_fences(
        width,
        references.iter().map(|(_, pointer)| pointer.map(|p| p.last.view())),
        budget,
    )?;
    let schema = Arc::new(Schema::new(fields(first.data_type().clone(), last.data_type().clone())));
    let columns = vec![
        revisions.finish()?,
        revision_transactions.finish()?,
        digests.finish()?,
        generations.finish()?,
        sizes.finish()?,
        counts.finish()?,
        measure_counts.finish()?,
        measure_domains.finish()?,
        measure_sums.finish()?,
        first,
        last,
    ];
    FundedBatch::from_columns(schema, columns, rows)
}

fn encode_fences<'a>(
    width: usize,
    fences: impl ExactSizeIterator<Item = Option<KeyRef<'a>>>,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let rows = fences.len();
    let credit = Credit::with_chunk(budget, 0);
    let mut kinds = FundedUInt8Builder::with_capacity(&credit, rows)?;
    let mut levels = FundedUInt8Builder::with_capacity(&credit, rows)?;
    let mut starts = FundedUInt64Builder::with_capacity(&credit, rows)?;
    let mut iids = FundedFixedSizeBinaryBuilder::with_capacity(&credit, rows, 16)?;
    let mut addresses = FundedBinaryBuilder::new(&credit);
    let mut times = FundedInt64Builder::with_capacity(&credit, rows)?;
    let mut transactions = FundedInt64Builder::with_capacity(&credit, rows)?;
    let mut keys = Vec::with_capacity(rows);
    for fence in fences {
        let (kind, level, start, address, time, tuple) = match fence {
            Some(KeyRef::Posting(bucket, tuple, iid)) => (
                0, Some(u8::try_from(bucket.level).map_err(format_error)?), Some(bucket.start),
                Some(iid), None, tuple,
            ),
            Some(KeyRef::Row(iid)) => (1, None, None, Some(iid), None, Tuple::Nulls(width)),
            Some(KeyRef::Revision(time)) => (2, None, None, None, Some(time), Tuple::Nulls(width)),
            None => (3, None, None, None, None, Tuple::Nulls(width)),
        };
        kinds.append_value(kind)?;
        levels.append_option(level)?;
        starts.append_option(start)?;
        if let Some(address) = address {
            iids.append_value(address.iid.as_bytes())?;
        } else {
            iids.append_null()?;
        }
        addresses.append_option(address.map(|address| address.key))?;
        times.append_option(time.map(|revision| revision.time.0))?;
        transactions.append_option(time.map(|revision| revision.transaction))?;
        keys.push(tuple);
    }
    let columns = vec![
        kinds.finish()?,
        levels.finish()?,
        starts.finish()?,
        iids.finish()?,
        addresses.finish()?,
        times.finish()?,
        transactions.finish()?,
    ];
    let batch = KeyBatch::build_with_prefix(&keys, fence_fields(), columns, budget)?.into_funded_batch();
    let fields = batch.schema().fields().clone();
    let child_cols = batch.columns().to_vec();
    FundedColumn::from_struct(fields, child_cols, None, rows)
}

#[cfg(test)]
fn decode(
    batch: FundedBatch,
    max: usize,
    memory: &Arc<MemoryReservation>,
) -> Result<Vec<Reference>> {
    decode_with_memory(batch, max, |keys, _| {
        if keys.retained_bytes() > memory.bytes() {
            return Err(invalid());
        }
        Ok(memory.clone())
    })
}

pub(super) fn decode_page(
    batch: FundedBatch,
    max: usize,
    backing_owner: Option<&Arc<FundedAllocation>>,
    opening: &mut MemoryReservation,
) -> Result<Vec<Reference>> {
    let mut references = decode_with_memory(batch, max, |keys, retains_batch| {
        let bytes = keys.bytes_excluding(backing_owner);
        if bytes > opening.bytes() {
            return Err(invalid());
        }
        let retained = if retains_batch {
            bytes.saturating_add(ProjectedKeys::allocation_bytes())
                .saturating_add(size_of::<FenceAddressBuffer>() + 2 * size_of::<usize>())
        } else {
            0
        };
        opening.split_off(retained)
    })?;
    for pointer in references.iter_mut().filter_map(|(_, pointer)| pointer.as_mut()) {
        let pointer = Arc::get_mut(pointer).expect("newly decoded pointers are unpublished");
        pointer._memory = Some(opening.split_off(pointer.owned_backing_bytes())?);
    }
    Ok(references)
}

fn revision_key(time: &Int64Array, transaction: &Int64Array, row: usize) -> Result<Option<IndexRevision>> {
    match (time.is_null(row), transaction.is_null(row)) {
        (true, true) => Ok(None),
        (false, false) => Ok(Some(IndexRevision {
            time: Timestamp(time.value(row)),
            transaction: transaction.value(row),
        })),
        _ => Err(invalid()),
    }
}

fn decode_with_memory(
    batch: FundedBatch,
    max: usize,
    mut reserve: impl FnMut(&KeyBatch, bool) -> Result<Arc<MemoryReservation>>,
) -> Result<Vec<Reference>> {
    let record = batch.as_record_batch();
    let columns = record.columns();
    if record.num_rows() == 0 || record.num_rows() > max || columns.len() != 11 {
        return Err(invalid());
    }
    let first_col = batch.column(9)?;
    let last_col = batch.column(10)?;
    let first = arrow::<StructArray>(first_col.array().as_ref())?;
    let last = arrow::<StructArray>(last_col.array().as_ref())?;
    let expected = fields(first.data_type().clone(), last.data_type().clone());
    if first.null_count() != 0 || last.null_count() != 0 || first.fields().len() != last.fields().len()
        || record.schema_ref().fields().iter().zip(expected).any(|(actual, expected)| actual.as_ref() != &expected)
    {
        return Err(invalid());
    }
    let first = decode_fences(first_col, &mut reserve)?;
    let last = decode_fences(last_col, &mut reserve)?;
    let revisions = arrow::<Int64Array>(columns[0].as_ref())?;
    let revision_transactions = arrow::<Int64Array>(columns[1].as_ref())?;
    let digests = arrow::<StringArray>(columns[2].as_ref())?;
    let generations = arrow::<Int64Array>(columns[3].as_ref())?;
    let sizes = arrow::<UInt64Array>(columns[4].as_ref())?;
    let counts = arrow::<UInt64Array>(columns[5].as_ref())?;
    let measure_counts = arrow::<UInt64Array>(columns[6].as_ref())?;
    let measure_domains = arrow::<FixedSizeBinaryArray>(columns[7].as_ref())?;
    let measure_sums = arrow::<FixedSizeBinaryArray>(columns[8].as_ref())?;
    let measure = |row| -> Result<_> {
        match (measure_counts.is_null(row), measure_domains.is_null(row), measure_sums.is_null(row)) {
            (true, true, true) => Ok(None),
            (false, false, false) => {
                let count = measure_counts.value(row);
                let domain = measure_domain(measure_domains.value(row))?;
                let sum = measure_sums.value(row).try_into().map_err(format_error)?;
                if (count == 0) != (domain == MeasureDomain::Empty)
                    || matches!(domain, MeasureDomain::Empty | MeasureDomain::Mixed) && sum != [0; 32]
                {
                    return Err(invalid());
                }
                Ok(Some(Measure { count, domain, sum }))
            }
            _ => Err(invalid()),
        }
    };
    let revision = |row| revision_key(revisions, revision_transactions, row);
    let identity = |row| -> Result<_> {
        Ok((
            (!digests.is_null(row)).then(|| digests.value(row)),
            (!generations.is_null(row)).then(|| generations.value(row)),
            (!sizes.is_null(row)).then(|| sizes.value(row)),
            (!counts.is_null(row)).then(|| counts.value(row)),
            measure(row)?,
        ))
    };
    first.into_iter().zip(last).enumerate().map(|(row, (first, last))| {
            let time = revision(row)?;
            let address = identity(row)?;
            match (address, first, last) {
                (
                    (Some(digest), Some(generation), Some(size), Some(entries), Some(measure)),
                    Some(first),
                    Some(last),
                ) if generation >= 0
                    && size > 0
                    && entries > 0
                    && measure.count <= entries
                    && first <= last
                    && digest.len() == 64
                    && digest
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) =>
                {
                    Ok((
                        time,
                        Some(Arc::new(Pointer {
                            digest: digest.to_owned(),
                            generation,
                            size: usize::try_from(size).map_err(format_error)?,
                            entries,
                            measure,
                            first,
                            last,
                            _memory: None,
                        })),
                    ))
                }
                ((None, None, None, None, None), None, None) => Ok((time, None)),
                _ => Err(invalid()),
            }
        })
        .collect()
}

fn decode_fences(
    rows: &FundedColumn,
    reserve: &mut impl FnMut(&KeyBatch, bool) -> Result<Arc<MemoryReservation>>,
) -> Result<Vec<Option<Key>>> {
    let keys = KeyBatch::from_funded_batch(rows.struct_into_batch()?, &fence_fields())?;
    let columns = keys.batch().columns().to_vec();
    let kinds = arrow::<UInt8Array>(columns[0].as_ref())?;
    let memory = reserve(&keys, kinds.values().contains(&0))?;
    let keys = ProjectedKeys::new(keys, memory.clone());
    let levels = arrow::<UInt8Array>(columns[1].as_ref())?;
    let starts = arrow::<UInt64Array>(columns[2].as_ref())?;
    let iids = arrow::<FixedSizeBinaryArray>(columns[3].as_ref())?;
    let addresses = arrow::<BinaryArray>(columns[4].as_ref())?;
    let times = arrow::<Int64Array>(columns[5].as_ref())?;
    let fence_transactions = arrow::<Int64Array>(columns[6].as_ref())?;
    let retained_addresses = OnceCell::new();
    (0..rows.len()).map(|row| -> Result<_> {
        let tuple = keys.row(row);
        let bucket = match (levels.is_null(row), starts.is_null(row)) {
            (true, true) => None,
            (false, false) => {
                let level = u32::from(levels.value(row));
                let start = starts.value(row);
                if level > 64 || super::domain::bucket_start(start.into(), level) != start {
                    return Err(invalid());
                }
                Some(Bucket { level, start })
            }
            _ => return Err(invalid()),
        };
        let iid = (!iids.is_null(row))
            .then(|| Iid::from_slice(iids.value(row)))
            .transpose()?;
        let address = match (iid, addresses.is_null(row)) {
            (Some(iid), false) => Some(AddressRef {
                iid,
                key: addresses.value(row),
            }),
            (None, true) => None,
            _ => return Err(invalid()),
        };
        let time = revision_key(times, fence_transactions, row)?;
        let empty = || tuple.view().iter().all(|cell| cell == AtomRef::Null);
        match (kinds.value(row), bucket, address, time) {
            (0, Some(bucket), Some(address), None) if tuple.view().len() != 0 => {
                // A posting fence already retains this batch through its tuple.
                let key = if address.key.is_empty() {
                    Bytes::new()
                } else {
                    retained_addresses
                        .get_or_init(|| {
                            Bytes::from_owner(FenceAddressBuffer {
                                values: addresses.values().clone(),
                                _memory: memory.clone(),
                            })
                        })
                        .slice_ref(address.key)
                };
                Ok(Some(Key::Posting {
                    bucket,
                    tuple,
                    address: Address::new(address.iid, key),
                }))
            }
            (1, None, Some(address), None) if empty() => Ok(Some(Key::Row(address.owned()))),
            (2, None, None, Some(time)) if empty() => Ok(Some(Key::Revision(time))),
            (3, None, None, None) if empty() => Ok(None),
            _ => Err(invalid()),
        }
    }).collect()
}

pub(super) fn measure_domain_bytes(domain: MeasureDomain) -> [u8; 3] {
    match domain {
        MeasureDomain::Empty => [0, 0, 0],
        MeasureDomain::Int64 => [1, 0, 0],
        MeasureDomain::Decimal128(precision, scale) => [2, precision, scale as u8],
        MeasureDomain::Mixed => [3, 0, 0],
    }
}

fn measure_domain(bytes: &[u8]) -> Result<MeasureDomain> {
    match bytes {
        [0, 0, 0] => Ok(MeasureDomain::Empty),
        [1, 0, 0] => Ok(MeasureDomain::Int64),
        [2, precision @ 1..=38, scale] => Ok(MeasureDomain::Decimal128(*precision, *scale as i8)),
        [3, 0, 0] => Ok(MeasureDomain::Mixed),
        _ => Err(invalid()),
    }
}

fn invalid() -> rtdb_value::error::Anomaly {
    format_error("Invalid ordered index page reference")
}

#[cfg(test)]
mod tests {
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_value::id::EntityId;

    use super::*;
    use crate::{ipc, key::Atom, postings::KeyRow};

    #[test]
    fn arrow_posting_fences_share_reserved_bytes_without_changing_full_identities() {
        let first = EntityId::String("entity".into());
        let iid = rtdb_testkit::keys::lineage_keys().table(&rtdb_value::id::TableRef::new("public", "docs")).of(&first);
        let last = EntityId::Uuid(iid.0);
        let first = Address::new(iid, first.handle_bytes().into());
        let last = Address::new(iid, last.handle_bytes().into());
        let fence = |address| Key::Posting {
            bucket: Bucket { level: 0, start: 0 },
            tuple: KeyRow::Fence(vec![Atom::Text("value".into())].into()),
            address,
        };
        let pointer = Pointer {
            digest: "01".repeat(32),
            generation: 3,
            size: 4096,
            entries: 2,
            measure: Measure {
                count: 2,
                domain: MeasureDomain::Decimal128(25, -3),
                sum: arrow_buffer::i256::from_i128(-123_456).to_be_bytes(),
            },
            first: fence(first.clone()),
            last: fence(last.clone()),
            _memory: None,
        };
        let rows = Pointer {
            digest: "02".repeat(32),
            measure: Measure::default(),
            first: Key::Row(first),
            last: Key::Row(last),
            ..pointer.clone()
        };
        let encode_budget = MemoryBudget::new(1 << 20);
        let encode_both = |posting: &Pointer, rows: &Pointer| {
            ipc::encode(encode(&[(None, Some(posting)), (None, Some(rows))], &encode_budget).unwrap().as_record_batch()).unwrap()
        };
        let encoded = Bytes::from(encode_both(&pointer, &rows));
        let batch = ipc::decode(encoded.clone(), 2, &encode_budget).unwrap();
        assert_eq!(batch.num_rows(), 2);
        let first = arrow::<StructArray>(batch.as_record_batch().column(9).as_ref()).unwrap();
        let last = arrow::<StructArray>(batch.as_record_batch().column(10).as_ref()).unwrap();
        let addresses = [first, last].map(|fence| arrow::<BinaryArray>(fence.column(4).as_ref()).unwrap().clone());
        let budget = MemoryBudget::new(1 << 20);
        let reservation = budget.reserve(64 << 10).unwrap();
        let mut decoded = decode(batch, 2, &reservation).unwrap();
        let posting = decoded[0].1.as_deref().unwrap();
        let row = decoded[1].1.as_deref().unwrap();
        assert_eq!(posting, &pointer);
        assert_eq!(row, &rows);
        for (offset, key) in [&posting.first, &posting.last].into_iter().enumerate() {
            let KeyRef::Posting(_, _, address) = key.view() else {
                panic!("Expected a posting fence");
            };
            assert_eq!(address.iid, iid);
            assert_eq!(address.key.as_ptr(), addresses[offset].value(0).as_ptr());
        }
        let KeyRef::Row(address) = row.first.view() else {
            panic!("Expected a row fence");
        };
        assert_ne!(address.key.as_ptr(), addresses[0].value(1).as_ptr());
        assert_eq!(encode_both(posting, row).as_slice(), encoded.as_ref());

        drop(addresses);
        drop(reservation);
        assert_eq!(budget.used_bytes(), 64 << 10);
        drop(decoded.remove(0));
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn an_absent_root_keeps_its_revision_in_one_reference_row() {
        let revision = IndexRevision { time: Timestamp(42), transaction: 104 };
        let budget = MemoryBudget::new(1 << 20);
        let encoded = encode(&[(Some(revision), None)], &budget).unwrap();
        assert_eq!(encoded.num_rows(), 1);
        let grant = budget.reserve(16 << 10).unwrap();
        assert_eq!(decode(encoded, 1, &grant).unwrap(), [(Some(revision), None)]);
    }
}
