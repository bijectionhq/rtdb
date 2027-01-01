//! A FlightData has a contiguous body. Let the IPC planner decide exactly which bytes it contains.
//! A whole value buffer can go straight to HTTP/2. Other spans go once into their final allocation.

use std::{io::{self, Write}, sync::Arc};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_flight::FlightData;
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{FundedAllocation, FundedBatch, ipc::framing::END_OF_STREAM};
use rtdb_ipc::{RecordSpans, funded::sole_grant};
use tonic::Status;

use super::{AnswerFrames, add, arrow_step::{self, BodyProbe}, encoded_bytes, retain, status};

/// Use the same V5 alignment as the Flight encoder's default write options.
const ALIGNMENT: usize = 64;

/// A ticket carries one IPC stream.
/// Grow its schema frame once and write the values directly after the record metadata.
pub(super) fn parameter_stream(
    batch: &RecordBatch, schema_bytes: usize, memory: &Arc<MemoryBudget>,
) -> Result<Option<Bytes>, Status> {
    let Some(spans) = RecordSpans::exact(batch, ALIGNMENT, memory).map_err(status)? else { return Ok(None) };
    let (header, length) = spans.framed_metadata().map_err(status)?;
    let mut charge = memory.reserve(schema_bytes).map_err(status)?;
    let options = rtdb_arrow_ipc::writer::IpcWriteOptions::default();
    let mut stream = rtdb_ipc::write_schema_message_with_options(batch.schema_ref(), &options).map_err(status)?;
    let additional = super::allocation(arrow_step::parameter_suffix(header.len(), length, END_OF_STREAM.len()))?;
    let peak = super::allocation(arrow_step::parameter_peak(
        stream.capacity(), stream.len(), additional, size_of::<FlightData>(),
    ))?;
    sole_grant(&mut charge).map_err(status)?.cover(peak).map_err(status)?;
    stream.try_reserve_exact(additional).map_err(|_| status(rtdb_columnar::size_error()))?;
    stream.extend_from_slice(&header);
    spans.write_body(&mut stream).map_err(|error| status(rtdb_ipc::invalid(error)))?;
    stream.extend_from_slice(&END_OF_STREAM);
    encoded_bytes(stream, charge).map(Some)
}

/// The caller checks the advertised flat layout and its required fields before planning.
pub(super) fn flat_record(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<AnswerFrames>, Status> {
    let record = batch.as_record_batch();
    // The span plan itself reserves a schema translation and several KiB per column.
    // Small pages cost less to encode directly with the answer's existing encoder.
    let bytes = record.get_array_memory_size();
    if !arrow_step::plan_spans(bytes, record.num_columns()) { return Ok(None); }
    let Some(spans) = RecordSpans::exact(record, ALIGNMENT, memory).map_err(status)? else { return Ok(None) };
    let (header, length) = spans.metadata().map_err(status)?;
    let descriptors = add(size_of::<FlightData>(), 256)?;
    let mut charge = memory.reserve(add(header.capacity(), descriptors)?).map_err(status)?;
    let body = match direct_body(batch, &spans, length, &charge)? {
        Some(body) => body,
        None => {
            sole_grant(&mut charge).map_err(status)?.extend(length).map_err(status)?;
            let mut body = Vec::new();
            body.try_reserve_exact(length).map_err(|_| status(rtdb_columnar::size_error()))?;
            spans.write_body(&mut body).map_err(|error| status(rtdb_ipc::invalid(error)))?;
            retain(body, Arc::clone(&charge))
        }
    };
    Ok(Some(AnswerFrames::record(retain(header, charge), body)))
}

struct ColumnBytes {
    values: Buffer,
    _allocation: Arc<FundedAllocation>,
    _descriptors: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for ColumnBytes {
    fn as_ref(&self) -> &[u8] { self.values.as_slice() }
}

fn direct_body(
    batch: &FundedBatch, spans: &RecordSpans, length: usize, charge: &Arc<MemoryReservation>,
) -> Result<Option<Bytes>, Status> {
    let [column] = batch.columns() else { return Ok(None) };
    let [owner] = column.owners() else { return Ok(None) };
    // A slow reader must not pin a read permit, an oversized parent page or an unrelated allowance.
    let grant = owner.reservation();
    if !arrow_step::lend_allocation(owner.custody().is_some(), !grant.backing().is_empty(), owner.charged_bytes(), length) {
        return Ok(None);
    }
    let budget = grant.budget();
    let same = Arc::ptr_eq(budget, charge.budget());
    let snapshot = !same && budget.snapshot_budget().is_some_and(|root| Arc::ptr_eq(root, charge.budget()));
    if !arrow_step::related_budget(same, snapshot) { return Ok(None); }
    let data = column.array().to_data();
    let [values] = data.buffers() else { return Ok(None) };
    if !arrow_step::whole_body(values.len(), length) { return Ok(None); }
    let mut probe = BodyProbe::Candidate(values.as_slice());
    spans.write_body(&mut probe).map_err(|error| status(rtdb_ipc::invalid(error)))?;
    if !matches!(probe, BodyProbe::Exact) { return Ok(None); }
    Ok(Some(Bytes::from_owner(ColumnBytes {
        values: values.clone(), _allocation: Arc::clone(owner), _descriptors: Arc::clone(charge),
    })))
}

impl Write for BodyProbe<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let same = matches!(self, Self::Candidate(expected) if std::ptr::eq(*expected, bytes));
        *self = arrow_step::observe_write(*self, bytes.len(), same);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use arrow_buffer::NullBuffer;

    use super::*;
    use super::super::{AnswerEncoder, Encoder, FrameSource, OwnedSchema, parameter_batch, parameter_ipc, schema_bound};

    fn numbers(rows: usize, memory: &Arc<MemoryBudget>) -> FundedBatch {
        let column = Arc::new(Int64Array::from(vec![37; rows])) as ArrayRef;
        FundedBatch::admit_raw(RecordBatch::try_from_iter([("v", column)]).unwrap(), memory).unwrap()
    }

    fn ordinary(page: &FundedBatch) -> FlightData {
        let memory = MemoryBudget::new(1 << 26);
        let mut encoder = Encoder::new(page.schema(), &memory).unwrap();
        encoder.batch(page.as_record_batch(), &memory).unwrap().pop().unwrap()
    }

    #[test]
    fn a_large_ticket_writes_one_stream_with_room_for_only_one_body() {
        let text = "a".repeat(256 << 10);
        let batch = RecordBatch::try_from_iter([("v", Arc::new(StringArray::from(vec![text.as_str()])) as ArrayRef)]).unwrap();
        let other = MemoryBudget::new(1 << 24);
        let expected = rtdb_ipc::write_arrow_stream(
            batch.schema_ref(), std::slice::from_ref(&batch), rtdb_arrow_ipc::writer::IpcWriteOptions::default(), &other,
        ).unwrap();
        let memory = MemoryBudget::new(448 << 10);
        let stream = parameter_ipc(&batch, &memory).unwrap().unwrap();
        assert_eq!(stream.as_ref(), expected);
        assert!((stream.len()..stream.len() + 1024).contains(&memory.used_bytes()));
        assert!(memory.peak_bytes() < 2 * stream.len());
        let decoded = parameter_batch(&stream, &other).unwrap();
        assert_eq!(decoded.as_record_batch(), &batch);
        drop((stream, decoded));
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(other.used_bytes(), 0);

        let short = MemoryBudget::new(text.len() - 1);
        assert_eq!(parameter_ipc(&batch, &short).unwrap_err().code(), tonic::Code::ResourceExhausted);
        assert_eq!(short.used_bytes(), 0);
    }

    #[test]
    fn empty_writes_and_flush_preserve_the_single_span() {
        let values = [37; 64];
        let mut probe = BodyProbe::Candidate(&values);
        assert_eq!(probe.write(&[]).unwrap(), 0);
        probe.flush().unwrap();
        assert_eq!(probe.write(&values).unwrap(), values.len());
        assert_eq!(probe.write(&[]).unwrap(), 0);
        probe.flush().unwrap();
        assert!(matches!(probe, BodyProbe::Exact));
    }

    #[test]
    fn neither_an_identical_copy_nor_a_shortened_span_with_padding_is_the_input() {
        let values = vec![37; 64];
        let mut copy = BodyProbe::Candidate(&values);
        copy.write_all(&values.clone()).unwrap();
        assert!(matches!(copy, BodyProbe::Other));
        let mut padded = BodyProbe::Candidate(&values);
        padded.write_all(&values[..56]).unwrap();
        padded.write_all(&[0; 8]).unwrap();
        assert!(matches!(padded, BodyProbe::Other));
        let mut extra = BodyProbe::Candidate(&values);
        extra.write_all(&values).unwrap();
        assert!(matches!(extra, BodyProbe::Exact));
        extra.write_all(&[0]).unwrap();
        assert!(matches!(extra, BodyProbe::Other));
    }

    #[test]
    fn a_whole_value_buffer_keeps_its_page_charge_through_the_last_http_slice() {
        for prefetched in [false, true] {
            let memory = MemoryBudget::new(512 * 1024);
            let query = memory.scope_of_read(usize::MAX);
            let page = numbers(32_768, &query);
            let address = page.columns()[0].array().to_data().buffers()[0].as_ptr();
            let input = query.used_bytes();
            let expected = ordinary(&page);
            let schema = OwnedSchema::build(schema_bound(page.schema()).unwrap(), &memory, || Ok(page.schema().as_ref().clone())).unwrap();
            let mut answer = AnswerEncoder::new(schema, memory.clone()).unwrap();
            let mut frames = if prefetched {
                answer.encode(Cow::Owned(page)).unwrap()
            } else {
                let frames = answer.encode(Cow::Borrowed(&page)).unwrap();
                drop(page);
                frames
            };
            assert!(matches!(&frames.0, FrameSource::Record(Some(_))));
            assert_eq!(frames.len(), 1);
            let frame = frames.next().unwrap();
            assert_eq!(frame, expected);
            assert_eq!(frames.len(), 0);
            assert!(frames.next().is_none());
            assert_eq!(frame.data_body.as_ptr(), address);
            let tail = frame.data_body.slice(128..);
            drop((frame, frames, answer));
            assert_eq!(query.used_bytes(), input);
            drop(tail);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn a_sliced_record_packs_its_cleared_values_offsets_and_padding_once() {
        let input = MemoryBudget::new(1 << 24);
        let memory = MemoryBudget::new(1 << 24);
        let rows = 16_384;
        let nulls = NullBuffer::from_iter((0..rows).map(|row| row % 3 != 1));
        let values = Int64Array::new(vec![77; rows].into(), Some(nulls));
        let names = StringArray::from(vec!["flight"; rows]);
        let batch = RecordBatch::try_from_iter([
            ("v", Arc::new(values) as ArrayRef), ("name", Arc::new(names) as ArrayRef),
        ]).unwrap().slice(1, rows - 3);
        let page = FundedBatch::admit_raw(batch, &input).unwrap();
        let frame = flat_record(&page, &memory).unwrap().unwrap().next().unwrap();
        assert_eq!(frame, ordinary(&page));
        assert_eq!(&frame.data_body[rows / 8..rows / 8 + 8], &[0; 8]);
        let record = page.as_record_batch();
        let ticket = parameter_ipc(record, &memory).unwrap().unwrap();
        let expected = rtdb_ipc::write_arrow_stream(
            record.schema_ref(), std::slice::from_ref(record), rtdb_arrow_ipc::writer::IpcWriteOptions::default(), &input,
        ).unwrap();
        assert_eq!(ticket.as_ref(), expected);
        drop(ticket);
        drop(page);
        assert_eq!(input.used_bytes(), 0);
        let payload = frame.data_header.len() + frame.data_body.len();
        assert!((payload..payload + 1024).contains(&memory.used_bytes()));
        drop(frame);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn padding_a_large_parent_and_a_separate_budget_each_prevent_lending() {
        let memory = MemoryBudget::new(1 << 22);
        let other = MemoryBudget::new(1 << 22);
        for page in [
            numbers(16_383, &memory),
            numbers(32_768, &memory).slice(0, 16_384).unwrap(),
            numbers(16_384, &other),
        ] {
            let frame = flat_record(&page, &memory).unwrap().unwrap().next().unwrap();
            assert_eq!(frame, ordinary(&page));
            assert_ne!(frame.data_body.as_ptr(), page.columns()[0].array().to_data().buffers()[0].as_ptr());
        }
        assert_eq!(other.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_refusal_to_pack_releases_both_the_plan_and_the_header() {
        let input = MemoryBudget::new(1 << 22);
        let memory = MemoryBudget::new(128 * 1024);
        let page = numbers(32_768, &input);
        let error = flat_record(&page, &memory).unwrap_err();
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
        assert_eq!(memory.used_bytes(), 0);
        assert!(flat_record(&numbers(16, &input), &memory).unwrap().is_none());
    }
}
