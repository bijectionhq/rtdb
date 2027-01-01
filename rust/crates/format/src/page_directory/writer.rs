//! Collect a directory while the canonical IPC writer emits a new file.

use std::{io::{self, Write}, ops::Range, sync::Arc};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::ipc::{DEEPEST_TYPE, schema_metrics};
use rtdb_ipc::{allocation_add, allocation_mul, arrow_tail::footer_in, canonical, funded::sole_grant};
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use crate::page_directory_step;
use super::{DIGEST_LEN, PageDirectory, allocation_bound, invalid};

/// A fresh, append-only Arrow file and the directory of the very same writes.
/// The caller owns the sink's storage and the source batches.
pub struct PageFileWriter<W> {
    file: canonical::FileWriter<Recording<W>>,
    frames: Vec<(Range<u64>, [u8; DIGEST_LEN])>,
    charge: Arc<MemoryReservation>,
    per_page: usize,
}

struct Recording<W> {
    sink: W,
    written: u64,
    capture: Capture,
}

enum Capture {
    Idle,
    Page(Sha256),
    Closing(Vec<u8>),
}

impl<W: Write> Write for Recording<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = self.sink.write(bytes)?;
        let accepted = bytes.get(..count).ok_or_else(|| io::Error::other("Arrow sink exceeded its input"))?;
        self.written = page_directory_step::file_offset(self.written, count).ok_or_else(|| io::Error::other("Arrow file length overflow"))?;
        match &mut self.capture {
            Capture::Idle => {}
            Capture::Page(hash) => hash.update(accepted),
            Capture::Closing(tail) => tail.extend_from_slice(accepted),
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> { self.sink.flush() }
}

impl<W: Write> PageFileWriter<W> {
    pub fn new(sink: W, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let (schema_bytes, dictionaries) = schema_metrics(schema, DEEPEST_TYPE)?;
        let charge = memory.reserve(schema_bytes)?;
        // The IPC file writer's 512 bytes per block cover the block vector and the
        // observed range and digest, including growth. Closing funds a second copy.
        let per_page = allocation_mul(allocation_add(dictionaries, 1)?, 512)?;
        let output = Recording { sink, written: 0, capture: Capture::Idle };
        let file = canonical::FileWriter::new(output, schema)?;
        Ok(Self { file, frames: Vec::new(), charge, per_page })
    }

    fn boundary(&mut self) -> Result<u64> {
        let position = self.file.position();
        let output = self.file.sink();
        let idle = matches!(&output.capture, Capture::Idle);
        if !page_directory_step::at_boundary(idle, position, output.written) {
            return Err(invalid("Arrow file has an incomplete page"));
        }
        Ok(position)
    }

    pub fn write(&mut self, page: &RecordBatch) -> Result<()> {
        let start = self.boundary()?;
        self.file.validate_batch(page)?;
        sole_grant(&mut self.charge)?.extend(self.per_page)?;
        self.file.sink().capture = Capture::Page(Sha256::new());
        self.file.write_batch(page, self.charge.budget())?;
        let output = self.file.sink();
        let Capture::Page(hash) = std::mem::replace(&mut output.capture, Capture::Idle) else {
            return Err(invalid("Arrow page digest is missing"));
        };
        self.frames.push((start..output.written, hash.finalize().into()));
        Ok(())
    }

    /// Validate the footer and every physical frame range before releasing either output.
    pub fn finish(mut self) -> Result<(W, PageDirectory)> {
        let end = self.boundary()?;
        let closing = self.charge.budget().reserve(self.charge.bytes())?;
        self.file.sink().capture = Capture::Closing(Vec::new());
        let output = self.file.finish()?;
        let Capture::Closing(footer) = output.capture else { return Err(invalid("Arrow file footer is missing")); };
        let place = footer_in(&footer).map_err(invalid)?;
        if footer.get(..place.start) != Some(canonical::EOS_MARKER.as_slice()) {
            return Err(invalid("Arrow file has an invalid end-of-stream marker"));
        }
        let start = page_directory_step::file_offset(end, place.start).ok_or_else(|| invalid("Arrow file length overflow"))?;
        let footer = Bytes::from(footer).slice(place);
        drop(closing);
        sole_grant(&mut self.charge)?.settle_to(allocation_bound(footer.len())?)?;
        let mut frames = self.frames.into_iter();
        let (directory, _) = PageDirectory::from_footer(start, footer, self.charge, |range| {
            let (observed, digest) = frames.next().ok_or_else(|| invalid("Arrow footer names an unwritten page"))?;
            if !page_directory_step::same_frame(observed.start, observed.end, range.start, range.end) {
                return Err(invalid("Arrow page differs from its footer range"));
            }
            Ok(digest)
        })?;
        if !page_directory_step::covers_file(frames.len(), directory.file_size(), output.written) {
            return Err(invalid("Arrow footer does not cover the written file"));
        }
        Ok((output.sink, directory))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array};

    fn page(rows: i64) -> RecordBatch {
        RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef)]).unwrap()
    }

    struct ShortWrites {
        bytes: Vec<u8>,
        limit: usize,
    }

    impl Write for ShortWrites {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            let count = input.len().min(3).min(self.limit - self.bytes.len());
            if count == 0 && !input.is_empty() { return Err(io::Error::other("sink full")); }
            self.bytes.extend_from_slice(&input[..count]);
            Ok(count)
        }

        fn flush(&mut self) -> io::Result<()> { Ok(()) }
    }

    #[test]
    fn short_writes_cover_the_same_frames_as_reading_the_finished_file() {
        let pages = [page(0), page(3), page(4097), page(3)];
        let memory = MemoryBudget::new(1 << 24);
        let schema = pages[0].schema();
        let expected = rtdb_ipc::write_file(&schema, &pages, &memory).unwrap();
        let sink = ShortWrites { bytes: Vec::new(), limit: expected.len() };
        let mut writer = PageFileWriter::new(sink, &schema, &memory).unwrap();
        for batch in &pages { writer.write(batch).unwrap(); }
        let (sink, directory) = writer.finish().unwrap();
        assert_eq!(sink.bytes, expected);
        assert_eq!(memory.used_bytes(), directory.reservation().bytes());
        let reread = PageDirectory::capture_bytes(&expected, &memory).unwrap();
        assert_eq!(directory.encode().unwrap(), reread.encode().unwrap());
        drop((reread, directory));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_partial_page_prevents_both_retry_and_completion() {
        let memory = MemoryBudget::new(1 << 24);
        let batch = page(7);
        let sink = ShortWrites { bytes: Vec::new(), limit: usize::MAX };
        let mut writer = PageFileWriter::new(sink, &batch.schema(), &memory).unwrap();
        let sink = &mut writer.file.sink().sink;
        sink.limit = sink.bytes.len() + 5;
        assert!(writer.write(&batch).is_err());
        writer.file.sink().sink.limit = usize::MAX;
        assert!(writer.write(&batch).is_err());
        assert!(writer.finish().is_err());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn an_unfunded_page_leaves_the_sink_at_the_previous_boundary() {
        let batch = page(1);
        let schema = batch.schema();
        let memory = MemoryBudget::new(schema_metrics(&schema, DEEPEST_TYPE).unwrap().0);
        let mut writer = PageFileWriter::new(Vec::new(), &schema, &memory).unwrap();
        let before = writer.boundary().unwrap();
        assert!(writer.write(&batch).is_err());
        assert_eq!(writer.boundary().unwrap(), before);
        drop(writer);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn the_footer_must_match_every_observed_range_in_order() {
        let memory = MemoryBudget::new(1 << 24);
        let batch = page(3);
        for change in 0..4 {
            let mut writer = PageFileWriter::new(Vec::new(), &batch.schema(), &memory).unwrap();
            writer.write(&batch).unwrap();
            match change {
                0 => writer.frames.clear(),
                1 => writer.frames[0].0.start += 1,
                2 => writer.frames[0].0.end -= 1,
                _ => writer.frames.push(writer.frames[0].clone()),
            }
            assert!(writer.finish().is_err());
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}
