use rdkafka::{
    Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions},
    client::DefaultClientContext,
};
use rtdb_storage::reclaim::ledger::{
    CommittedReplicaTrim, CommittedSourceTrim, InstalledEpoch, ReclamationLedger,
};
use rtdb_types::{
    Anomaly, Result, SourcePosition, StorageEpoch,
    kernel::{Coord, Pos, Src},
};

use super::{KafkaLog, Role, transport_error};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrefixTrimResult {
    Settled,
    RefreshLedger { broker_floor: i64 },
    ConfirmHead { observed_end: i64 },
}

enum CommittedPrefix<'a> {
    Replica(CommittedReplicaTrim),
    Source(&'a CommittedSourceTrim),
}

impl CommittedPrefix<'_> {
    async fn authorize(self, ledger: &ReclamationLedger, writer: &InstalledEpoch) -> Result<()> {
        let current = current_writer(ledger, writer).await?;
        let covered = match self {
            Self::Replica(committed) => {
                committed.database() == writer.database()
                    && committed.revision() <= current.revision()
                    && current
                        .committed_replica_trim()
                        .is_some_and(|floor| floor.through() >= committed.through())
            }
            Self::Source(committed) => {
                committed.database() == writer.database()
                    && committed.revision() <= current.revision()
                    && current
                        .committed_source_trim(committed.source())
                        .is_some_and(|floor| floor.through() >= committed.through())
            }
        };
        covered.then_some(()).ok_or_else(trim_identity)
    }
}

async fn current_writer(
    ledger: &ReclamationLedger,
    writer: &InstalledEpoch,
) -> Result<rtdb_storage::reclaim::ledger::ReclamationSnapshot> {
    if ledger.database() != writer.database() {
        return Err(trim_identity());
    }
    let current = ledger.read().await?;
    if current.state().epoch() != Some(writer.epoch()) || current.revision() < writer.revision() {
        return Err(Anomaly::incorrect(
            "rtdb.kafka/trim-writer",
            "The reclamation ledger no longer confirms the writer epoch",
        ));
    }
    Ok(current)
}

impl KafkaLog {
    /// Applies a committed replica trim floor to this incarnation's original topic.
    /// The attachment supplies the original topic ID and permanently reserves its name.
    pub async fn trim_replica_prefix(
        &self,
        ledger: &ReclamationLedger,
        writer: &InstalledEpoch,
        original_topic: [u8; 16],
        committed: CommittedReplicaTrim,
    ) -> Result<PrefixTrimResult> {
        if self.options.read_only || !self.replica_references {
            return Err(Anomaly::incorrect(
                "rtdb.kafka/trim-role",
                "Only a writable replica log can trim its prefix",
            ));
        }
        self.trim_prefix(
            original_topic,
            Pos(committed.through()),
            ledger,
            writer,
            CommittedPrefix::Replica(committed),
        )
        .await
    }

    /// Applies a committed native source floor to this incarnation's original source topic.
    /// The attachment supplies the original topic ID and the source journal epoch.
    pub async fn trim_source_prefix(
        &self,
        ledger: &ReclamationLedger,
        writer: &InstalledEpoch,
        original_topic: [u8; 16],
        source_epoch: StorageEpoch,
        committed: &CommittedSourceTrim,
    ) -> Result<PrefixTrimResult> {
        if self.options.read_only || self.replica_references {
            return Err(Anomaly::incorrect(
                "rtdb.kafka/trim-role",
                "Only a writable source log can trim its prefix",
            ));
        }
        let through =
            source_trim_position(source_epoch, committed.source(), committed.through().into())?;
        self.trim_prefix(
            original_topic,
            through,
            ledger,
            writer,
            CommittedPrefix::Source(committed),
        )
        .await
    }

    async fn trim_prefix(
        &self,
        original_topic: [u8; 16],
        through: Pos,
        ledger: &ReclamationLedger,
        writer: &InstalledEpoch,
        committed: CommittedPrefix<'_>,
    ) -> Result<PrefixTrimResult> {
        if self.topic_id != Some(original_topic) {
            return Err(trim_identity());
        }
        self.progress.check()?;
        committed.authorize(ledger, writer).await?;
        let (floor, end) = self.verified_watermarks(original_topic).await?;
        let delete_before = match plan(through, floor, end)? {
            TrimPlan::AlreadyTrimmed => return Ok(PrefixTrimResult::Settled),
            TrimPlan::RefreshLedger { broker_floor } => {
                return Ok(PrefixTrimResult::RefreshLedger { broker_floor });
            }
            TrimPlan::ConfirmHead { observed_end } => {
                return Ok(PrefixTrimResult::ConfirmHead { observed_end });
            }
            TrimPlan::DeleteBefore(offset) => offset,
        };
        let topic = &self.options.topic;
        let admin = self
            .configuration
            .prepare(Role::Admin)?
            .open(|configuration| configuration.create::<AdminClient<DefaultClientContext>>())
            .map_err(|error| transport_error(topic, error))?;
        let options = AdminOptions::new()
            .request_timeout(Some(self.options.request_timeout))
            .operation_timeout(Some(self.options.request_timeout));
        let identity = admin
            .topic_id(topic, &options)
            .await
            .map_err(|error| transport_error(topic, error))?;
        if identity != original_topic {
            return Err(Anomaly::incorrect(
                "rtdb.kafka/trim-identity",
                "Kafka changed the journal topic before trim",
            ));
        }
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset(topic, 0, Offset::Offset(delete_before))
            .map_err(|error| transport_error(topic, error))?;
        current_writer(ledger, writer).await?;
        let response = admin
            .delete_records(&offsets, &options)
            .await
            .map_err(|error| transport_error(topic, error))?;
        let result = trim_result(topic, delete_before, &response)?;
        let identity = admin
            .topic_id(topic, &options)
            .await
            .map_err(|error| transport_error(topic, error))?;
        if identity != original_topic {
            return Err(Anomaly::incorrect(
                "rtdb.kafka/trim-identity",
                "Kafka changed the journal topic during trim",
            ));
        }
        Ok(result)
    }
}

fn trim_identity() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.kafka/trim-identity",
        "The committed trim belongs to another journal",
    )
}

fn source_trim_position(epoch: StorageEpoch, source: &Src, coordinate: Coord) -> Result<Pos> {
    if source != &Src::Source || coordinate.t.0 != i64::from(epoch.0) {
        return Err(trim_identity());
    }
    let offset = i64::try_from(coordinate.ord).map_err(|_| trim_identity())?;
    SourcePosition::from_epoch_offset(epoch, offset)?;
    Pos::from_zero_based_offset(offset).ok_or_else(trim_identity)
}

fn trim_result(
    topic: &str,
    requested: i64,
    response: &TopicPartitionList,
) -> Result<PrefixTrimResult> {
    let invalid = || {
        Anomaly::fault(
            "rtdb.kafka/trim-reply",
            "Kafka did not confirm the requested journal floor",
        )
    };
    if response.count() != 1 {
        return Err(invalid());
    }
    let partition = response.find_partition(topic, 0).ok_or_else(invalid)?;
    partition
        .error()
        .map_err(|error| transport_error(topic, error))?;
    match partition.offset() {
        Offset::Offset(floor) if floor == requested => Ok(PrefixTrimResult::Settled),
        Offset::Offset(broker_floor) if broker_floor > requested => {
            Ok(PrefixTrimResult::RefreshLedger { broker_floor })
        }
        _ => Err(invalid()),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TrimPlan {
    AlreadyTrimmed,
    DeleteBefore(i64),
    RefreshLedger { broker_floor: i64 },
    ConfirmHead { observed_end: i64 },
}

/// Translates an authorized inclusive raw cut into Kafka's exclusive offset.
pub(super) fn plan(through: Pos, broker_floor: i64, broker_end: i64) -> Result<TrimPlan> {
    if broker_floor < 0 || broker_end < broker_floor {
        return Err(Anomaly::fault(
            "rtdb.kafka/invalid-watermarks",
            "Kafka returned an invalid retained interval",
        ));
    }
    let delete_before = i64::try_from(through.0).map_err(|_| {
        Anomaly::fault(
            "rtdb.kafka/invalid-trim-position",
            "The committed raw cut has no Kafka offset",
        )
    })?;
    Ok(if delete_before < broker_floor {
        TrimPlan::RefreshLedger { broker_floor }
    } else if delete_before == broker_floor {
        TrimPlan::AlreadyTrimmed
    } else if delete_before > broker_end {
        TrimPlan::ConfirmHead {
            observed_end: broker_end,
        }
    } else {
        TrimPlan::DeleteBefore(delete_before)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn trim_requires_an_epoch_still_installed_in_the_same_ledger() {
        use bytes::Bytes;
        use rtdb_storage::{reclaim::ledger::Ledger, sealing::cipher::Cipher};
        use rtdb_types::kernel::Incarnation;
        use std::sync::Arc;

        let open = |incarnation| {
            ReclamationLedger::new(
                Ledger::memory(),
                Incarnation([incarnation; 32]),
                Arc::new(Cipher::new(&[2; 32]).unwrap()),
            )
        };
        let ledger = open(1);
        let writer = ledger.initialize(1, Bytes::new()).await.unwrap();
        assert!(current_writer(&ledger, &writer).await.is_ok());

        let foreign = open(2);
        foreign.initialize(1, Bytes::new()).await.unwrap();
        assert!(current_writer(&foreign, &writer).await.is_err());

        let successor = ledger.install(2).await.unwrap();
        assert!(current_writer(&ledger, &writer).await.is_err());
        assert!(current_writer(&ledger, &successor).await.is_ok());
    }

    #[test]
    fn trim_checks_the_native_source_epoch_before_converting_its_inclusive_offset() {
        use rtdb_types::Timestamp;

        let epoch = StorageEpoch(5);
        let oldest = Coord {
            t: Timestamp(5),
            ord: 0,
        };
        assert_eq!(
            source_trim_position(epoch, &Src::Source, oldest).unwrap(),
            Pos(1)
        );
        let covered = Coord {
            ord: 8192,
            ..oldest
        };
        let through = source_trim_position(epoch, &Src::Source, covered).unwrap();
        assert_eq!(
            plan(through, 0, 9000).unwrap(),
            TrimPlan::DeleteBefore(8193)
        );
        let wrong_epoch = Coord {
            t: Timestamp(6),
            ..covered
        };
        assert!(source_trim_position(epoch, &Src::Source, wrong_epoch).is_err());
        assert!(source_trim_position(epoch, &Src::External("source".into()), covered).is_err());
        assert!(
            source_trim_position(
                epoch,
                &Src::Source,
                Coord {
                    ord: u64::MAX,
                    ..covered
                }
            )
            .is_err()
        );
    }

    #[test]
    fn trim_translates_the_inclusive_raw_cut_to_an_exclusive_broker_offset() {
        assert_eq!(plan(Pos(0), 0, 3).unwrap(), TrimPlan::AlreadyTrimmed);
        assert_eq!(plan(Pos(1), 0, 3).unwrap(), TrimPlan::DeleteBefore(1));
        assert_eq!(plan(Pos(3), 0, 3).unwrap(), TrimPlan::DeleteBefore(3));
        assert_eq!(
            plan(Pos(i64::MAX as u64), 0, i64::MAX).unwrap(),
            TrimPlan::DeleteBefore(i64::MAX),
        );
        assert!(plan(Pos(u64::MAX), 0, i64::MAX).is_err());
    }

    #[test]
    fn trim_requires_confirmation_for_the_original_partition_and_committed_floor() {
        let mut reply = TopicPartitionList::new();
        reply
            .add_partition_offset("original", 0, Offset::Offset(9))
            .unwrap();
        assert_eq!(
            trim_result("original", 9, &reply).unwrap(),
            PrefixTrimResult::Settled
        );
        assert_eq!(
            trim_result("original", 8, &reply).unwrap(),
            PrefixTrimResult::RefreshLedger { broker_floor: 9 }
        );
        assert!(trim_result("original", 10, &reply).is_err());
        assert!(trim_result("replacement", 9, &reply).is_err());
        reply
            .add_partition_offset("original", 1, Offset::Offset(9))
            .unwrap();
        assert!(trim_result("original", 9, &reply).is_err());
    }

    #[test]
    fn trim_rechecks_unexplained_floors_and_lower_observed_heads() {
        assert_eq!(plan(Pos(4), 4, 9).unwrap(), TrimPlan::AlreadyTrimmed);
        assert_eq!(
            plan(Pos(4), 5, 9).unwrap(),
            TrimPlan::RefreshLedger { broker_floor: 5 },
        );
        assert_eq!(
            plan(Pos(4), 0, 3).unwrap(),
            TrimPlan::ConfirmHead { observed_end: 3 },
        );
        assert!(plan(Pos(4), -1, 3).is_err());
        assert!(plan(Pos(4), 4, 3).is_err());
    }
}
