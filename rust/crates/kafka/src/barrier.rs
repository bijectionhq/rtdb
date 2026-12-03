use bytes::Bytes;
use rtdb_fold::kafka::{BarrierIdentity, BarrierReadback, head_lin};
use rtdb_format::envelope::barrier::Barrier;
use rtdb_storage::{
    log::{LogMetadata, LogOffset, LogReplayTail, stored_frame_digest},
    object_store::ReadReservation,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result, kernel::Pos};

use crate::{AppendPurpose, KafkaLog};

impl KafkaLog {
    /// Acknowledges a barrier after the assigned broker offset returns its exact bytes.
    pub(super) async fn read_back_barrier_record(&self, barrier: Barrier) -> Result<LogMetadata> {
        if !self.replica_references {
            return Err(Anomaly::unsupported(
                "rtdb.kafka/barrier-log-role",
                "Only a replica journal can append a read barrier",
            ));
        }
        let encoded = barrier.encode();
        let (receipt, stored_frame) = self
            .append_inspecting(
                AppendPurpose::Barrier,
                Bytes::copy_from_slice(&encoded),
                stored_frame_digest,
            )
            .await?;
        let receipt = receipt.durable().await?;
        let at = record_position(receipt.offset)?;
        let mut tail = self.open_tail(LogOffset(receipt.offset.0 - 1))?;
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
            .read_stored_head(
                head,
                ReadReservation::new(head.allocation_bound, allocation),
            )
            .await?;
        let observed = Barrier::decode(&restored.record.payload)?
            .ok_or_else(|| failed("Kafka returned a different record at the barrier offset"))?;
        let appended = BarrierReadback {
            at,
            barrier: BarrierIdentity {
                term: barrier.term(),
                stored_frame,
            },
        };
        let observed = BarrierReadback {
            at: record_position(restored.record.metadata.offset)?,
            barrier: BarrierIdentity {
                term: observed.term(),
                stored_frame: restored.digest,
            },
        };
        if head_lin(appended, observed).is_none() {
            return Err(failed("Kafka read-back did not match the appended barrier"));
        }
        if let Some(topic_id) = self.topic_id {
            self.verified_watermarks(topic_id).await?;
        }
        Ok(restored.record.metadata)
    }
}

fn record_position(offset: LogOffset) -> Result<u64> {
    Pos::from_zero_based_offset(offset.0)
        .map(|position| position.0)
        .ok_or_else(|| failed("Kafka assigned an invalid barrier offset"))
}

fn failed(message: &'static str) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.kafka/barrier-readback",
        message,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kafka_barrier_position_is_one_based_and_refuses_the_empty_log_sentinel() {
        assert!(record_position(LogOffset(-1)).is_err());
        assert_eq!(record_position(LogOffset(0)).unwrap(), 1);
        assert_eq!(record_position(LogOffset(i64::MAX)).unwrap(), 1_u64 << 63);
    }
}
