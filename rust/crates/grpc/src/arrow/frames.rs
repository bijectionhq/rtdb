//! Arrow IPC stream messages as `rtdb.v1` reply frames (Pass N §2 `ArrowFrame`: Arrow rows travel as Arrow IPC in a
//! `bytes` field).
//!
//! Each frame holds one encapsulated Arrow IPC stream message, so the `arrow_ipc` frames of one reply concatenate to an
//! Arrow IPC stream: the schema first, then dictionary and record batches.

use std::sync::Arc;

use arrow_flight::FlightData;
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use tonic::Status;

/// Encapsulates a Flight message while retaining the output's allocation charge.
pub fn encapsulate(frame: FlightData, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
    rtdb_format::ipc::encapsulate(&frame.data_header, &frame.data_body, memory)
        .map_err(rtdb_wire::grpc::anomaly)
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_ipc::reader::StreamReader;

    use super::*;
    use crate::arrow as wire;

    fn concatenated(frames: Vec<FlightData>, memory: &Arc<MemoryBudget>) -> Vec<u8> {
        frames.into_iter().flat_map(|frame| encapsulate(frame, memory).unwrap().to_vec()).collect()
    }

    #[test]
    fn a_replys_frames_concatenate_to_an_arrow_ipc_stream_of_its_batches() {
        let memory = MemoryBudget::new(1 << 24);
        let batch = RecordBatch::try_from_iter([
            ("n", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
            ("word", Arc::new(StringArray::from(vec!["a", "bc", "def"])) as ArrayRef),
        ]).unwrap();
        let mut frames = vec![wire::schema_data(batch.schema_ref(), &memory).unwrap()];
        let mut encoder = wire::Encoder::new(batch.schema_ref(), &memory).unwrap();
        frames.extend(encoder.batch(&batch, &memory).unwrap());
        frames.extend(encoder.batch(&batch.slice(1, 2), &memory).unwrap());
        let stream = concatenated(frames, &memory);
        assert_eq!(stream.len() % 8, 0, "every encapsulated message keeps eight-byte alignment");
        let read = StreamReader::try_new(stream.as_slice(), None).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(read, vec![batch.clone(), batch.slice(1, 2)]);
    }

    #[test]
    fn an_encapsulated_message_holds_its_charge_until_it_is_dropped() {
        let schema_memory = MemoryBudget::new(1 << 20);
        let frame_memory = MemoryBudget::new(1 << 20);
        let batch = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![7])) as ArrayRef)]).unwrap();
        let header = wire::schema_data(batch.schema_ref(), &schema_memory).unwrap();
        let frame = encapsulate(header, &frame_memory).unwrap();
        assert!(frame_memory.used_bytes() >= frame.len());
        drop(frame);
        assert_eq!(frame_memory.used_bytes(), 0);
    }
}
