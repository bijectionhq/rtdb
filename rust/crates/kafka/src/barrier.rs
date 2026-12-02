use bytes::Bytes;
use rtdb_format::envelope::barrier::Barrier;
use rtdb_storage::{
    log::{LogMetadata, LogOffset, LogReplayTail},
    object_store::ReadReservation,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::KafkaLog;

impl KafkaLog {
    /// Acknowledges a barrier after the assigned broker offset returns its exact bytes.
    /// The caller must open a topic whose readers recognise the barrier frame.
    pub(super) async fn read_back_barrier_record(&self, barrier: Barrier) -> Result<LogMetadata> {
        let encoded = barrier.encode();
        let receipt = self
            .append_record(Bytes::copy_from_slice(&encoded))
            .await?
            .durable()
            .await?;
        let after = receipt
            .offset
            .0
            .checked_sub(1)
            .filter(|after| *after >= -1)
            .ok_or_else(|| failed("Kafka assigned an invalid barrier offset"))?;
        let mut tail = self.open_tail(LogOffset(after))?;
        let head = tail
            .poll_head(self.options.request_timeout)
            .await?
            .ok_or_else(|| failed("Kafka did not return the appended barrier"))?;
        if head.metadata.offset != receipt.offset || head.payload_len != encoded.len() {
            return Err(failed(
                "Kafka returned a different record at the barrier offset",
            ));
        }
        let allocation = self.memory.reserve(head.allocation_bound)?;
        let restored = tail
            .read_head(
                head,
                ReadReservation::new(head.allocation_bound, allocation),
            )
            .await?;
        if restored.metadata.offset != receipt.offset
            || restored.payload.as_ref() != encoded.as_slice()
        {
            return Err(failed("Kafka read-back did not match the appended barrier"));
        }
        if let Some(topic_id) = self.topic_id {
            self.verified_watermarks(topic_id).await?;
        }
        Ok(restored.metadata)
    }
}

fn failed(message: &'static str) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.kafka/barrier-readback",
        message,
    )
}
