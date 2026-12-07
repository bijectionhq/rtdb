//! Passive [`KafkaSourceKind`] implementing `rtdb-source::SourceKind` (Pass F §2, §3.1, §3.4,
//! M9, M17, M18, M21, X7-r, X12'''/X12''''/X12-o).

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use rtdb_effects::Monotonic;
use rtdb_outbound::OutboundConnector;
use rtdb_record_decode::{DecodeContext, Decoder, primitive::KafkaRecordDecoder};
use rtdb_source::{
    KafkaErrorInput, LeaseReleaseOutcome, ProbeOutcome, SourceFault, SourceKind, TypedCredential,
    UpstreamOutage, UpstreamReader, classify_kafka, kafka_outage,
};
use rtdb_source_state::{
    Cursor, KafkaSite, Lane, LaneCursor, OwnedBinding, RtdbCheck, SourceKindId, UpstreamLease,
};

use crate::{
    KafkaSourceSettings,
    client::BrokerConnection,
    reader::{KafkaUpstreamReader, build_broker_oauth},
};

/// Passive Kafka source kind registered in `SourceKinds` under `SourceKindId::Kafka`.
#[derive(Clone, Copy, Debug, Default)]
pub struct KafkaSourceKind;

#[async_trait]
impl SourceKind for KafkaSourceKind {
    fn id(&self) -> SourceKindId {
        SourceKindId::Kafka
    }

    /// Kafka snapshots are resumable per partition by offset (M9).
    fn snapshot_resumable(&self) -> bool {
        true
    }

    fn validate_settings(&self, settings: &[u8]) -> Result<(), SourceFault> {
        KafkaSourceSettings::decode_and_validate(settings).map(|_| ())
    }

    fn build_decoder(&self, binding: &OwnedBinding) -> Result<Box<dyn Decoder>, SourceFault> {
        let settings = KafkaSourceSettings::decode_and_validate(&binding.settings)?;
        let ctx = DecodeContext::from_environment(&binding.decode_env).map_err(|_| {
            classify_kafka(
                KafkaSite::Metadata,
                KafkaErrorInput::Check(RtdbCheck::InvalidSettings),
            )
        })?;
        let decoder = KafkaRecordDecoder::new(
            ctx,
            settings.key_format.map(Into::into),
            settings.value_format.into(),
            None,
        )
        .map_err(|_| {
            classify_kafka(
                KafkaSite::Metadata,
                KafkaErrorInput::Check(RtdbCheck::InvalidSettings),
            )
        })?;
        Ok(Box::new(decoder))
    }

    async fn open(
        &self,
        _database_id: [u8; 16],
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &TypedCredential,
        connector: &OutboundConnector,
        clock: &Arc<dyn Monotonic>,
    ) -> Result<Box<dyn UpstreamReader>, SourceFault> {
        let TypedCredential::Kafka(kafka_cred) = credential else {
            return Err(classify_kafka(
                KafkaSite::Metadata,
                KafkaErrorInput::Check(RtdbCheck::InvalidCredential),
            ));
        };
        let reader =
            KafkaUpstreamReader::open(binding, cursor, kafka_cred, connector, clock).await?;
        Ok(Box::new(reader))
    }

    /// Stateless ListOffsets-based Kafka probe (Pass F §3.1, M21, X12''', X12'''', X12-o).
    ///
    /// - Compares `ListOffsets` latest high per lane against that lane's D5 seek target (with or
    ///   without a fixed frontier, so an empty topic answers `Quiet`).
    /// - ANY lane showing owed work (`high > seek_target`) answers `Ok(ProbeOutcome::Pending)`
    ///   WHATEVER another lane met (X12'''')!
    /// - Fails the due attempt with `Err(UpstreamOutage)` ONLY when no lane shows owed work and
    ///   some lane (or bootstrap/metadata) met `kafka_outage` (including `KAFKA_STORAGE_ERROR`).
    /// - Every other non-outage refusal answers `Ok(ProbeOutcome::Pending)`.
    async fn probe(
        &self,
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &TypedCredential,
        connector: &OutboundConnector,
        clock: &Arc<dyn Monotonic>,
    ) -> std::result::Result<ProbeOutcome, UpstreamOutage> {
        let TypedCredential::Kafka(kafka_cred) = credential else {
            return Ok(ProbeOutcome::Pending);
        };
        let Ok(settings) = KafkaSourceSettings::decode_and_validate(&binding.settings) else {
            return Ok(ProbeOutcome::Pending);
        };
        let oauth = match build_broker_oauth(&kafka_cred.sasl, connector, clock) {
            Ok(o) => o,
            Err(_) => return Ok(ProbeOutcome::Pending),
        };

        let mut bootstrap = None;
        let mut last_outage: Option<UpstreamOutage> = None;
        for (host, port) in &kafka_cred.bootstrap_servers {
            match BrokerConnection::connect(
                host,
                *port,
                &kafka_cred.transport,
                &kafka_cred.sasl,
                oauth.as_deref(),
                connector,
                kafka_cred.connect_timeout,
                kafka_cred.request_timeout,
            )
            .await
            {
                Ok(conn) => {
                    bootstrap = Some(conn);
                    break;
                }
                Err(err) => {
                    if let Some(outage) = kafka_outage(err.site, err.input) {
                        last_outage = Some(outage);
                    } else {
                        return Ok(ProbeOutcome::Pending);
                    }
                }
            }
        }
        let Some(mut bootstrap) = bootstrap else {
            return match last_outage {
                Some(outage) => Err(outage),
                None => Ok(ProbeOutcome::Pending),
            };
        };

        let metadata = match bootstrap.metadata(&settings.topic).await {
            Ok(m) => m,
            Err(err) => {
                bootstrap.close().await;
                return match kafka_outage(err.site, err.input) {
                    Some(outage) => Err(outage),
                    None => Ok(ProbeOutcome::Pending),
                };
            }
        };
        bootstrap.close().await;

        let mut leader_conns: BTreeMap<i32, BrokerConnection> = BTreeMap::new();
        let mut first_outage: Option<UpstreamOutage> = None;
        let mut non_outage_refusal = false;

        for part in &metadata.partitions {
            if part.error_code != 0 {
                if let Some(outage) = kafka_outage(
                    KafkaSite::Metadata,
                    KafkaErrorInput::BrokerCode(part.error_code),
                ) {
                    first_outage.get_or_insert(outage);
                } else {
                    non_outage_refusal = true;
                }
                continue;
            }
            let Ok(lane) = Lane::partition(part.partition_id) else {
                non_outage_refusal = true;
                continue;
            };
            let seek_target = cursor
                .map(|c| c.lane(lane))
                .unwrap_or(LaneCursor::Unread)
                .kafka_seek_offset(binding.frontier.as_ref().and_then(|f| f.lanes.get(&lane)));

            if !leader_conns.contains_key(&part.leader_id) {
                let Some(broker) = metadata.brokers.get(&part.leader_id) else {
                    first_outage.get_or_insert_with(|| {
                        kafka_outage(KafkaSite::Metadata, KafkaErrorInput::BrokerCode(5)).unwrap()
                    });
                    continue;
                };
                match BrokerConnection::connect(
                    &broker.host,
                    broker.port,
                    &kafka_cred.transport,
                    &kafka_cred.sasl,
                    oauth.as_deref(),
                    connector,
                    kafka_cred.connect_timeout,
                    kafka_cred.request_timeout,
                )
                .await
                {
                    Ok(conn) => {
                        leader_conns.insert(part.leader_id, conn);
                    }
                    Err(err) => {
                        if let Some(outage) = kafka_outage(err.site, err.input) {
                            first_outage.get_or_insert(outage);
                        } else {
                            non_outage_refusal = true;
                        }
                        continue;
                    }
                }
            }
            let conn = leader_conns.get_mut(&part.leader_id).expect("connected");
            match conn.list_offset(&settings.topic, part.partition_id, -1).await {
                Ok(latest_raw) => {
                    if let Ok(high) = u64::try_from(latest_raw) {
                        if high > seek_target {
                            // X12'''': ANY lane showing owed work answers Pending immediately,
                            // whatever another lane met!
                            for (_, c) in leader_conns {
                                c.close().await;
                            }
                            return Ok(ProbeOutcome::Pending);
                        }
                    } else {
                        non_outage_refusal = true;
                    }
                }
                Err(err) => {
                    if let Some(outage) = kafka_outage(err.site, err.input) {
                        first_outage.get_or_insert(outage);
                    } else {
                        non_outage_refusal = true;
                    }
                }
            }
        }

        for (_, c) in leader_conns {
            c.close().await;
        }
        if non_outage_refusal {
            Ok(ProbeOutcome::Pending)
        } else if let Some(outage) = first_outage {
            Err(outage)
        } else {
            Ok(ProbeOutcome::Quiet)
        }
    }

    async fn release(
        &self,
        _lease: &UpstreamLease,
        _credential: &TypedCredential,
        _connector: &OutboundConnector,
    ) -> std::result::Result<LeaseReleaseOutcome, UpstreamOutage> {
        // Kafka holds no upstream lease (M17, X7-r).
        Ok(LeaseReleaseOutcome::AlreadyGone)
    }
}

/// Pure lane-outcome combiner tested directly for X12'''' probe semantics.
pub fn combine_kafka_probe_lanes(
    lanes: &[std::result::Result<bool, Option<UpstreamOutage>>],
) -> std::result::Result<ProbeOutcome, UpstreamOutage> {
    let mut first_outage = None;
    let mut saw_non_outage = false;
    for outcome in lanes {
        match outcome {
            Ok(true) => return Ok(ProbeOutcome::Pending),
            Ok(false) => {}
            Err(Some(outage)) => {
                first_outage.get_or_insert(*outage);
            }
            Err(None) => saw_non_outage = true,
        }
    }
    if saw_non_outage {
        Ok(ProbeOutcome::Pending)
    } else if let Some(outage) = first_outage {
        Err(outage)
    } else {
        Ok(ProbeOutcome::Quiet)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kafka_probe_answers_pending_if_any_lane_owes_work_even_when_another_hits_storage_error() {
        let storage_err = kafka_outage(KafkaSite::ListOffsets, KafkaErrorInput::BrokerCode(56)).unwrap();
        // Lane 0 has KAFKA_STORAGE_ERROR, lane 1 owes work -> Pending (X12'''')!
        assert_eq!(
            combine_kafka_probe_lanes(&[Err(Some(storage_err)), Ok(true)]),
            Ok(ProbeOutcome::Pending)
        );
        // Lane 0 has KAFKA_STORAGE_ERROR, lane 1 is quiet -> Err(storage_err) (X12'''')!
        assert_eq!(
            combine_kafka_probe_lanes(&[Err(Some(storage_err)), Ok(false)]),
            Err(storage_err)
        );
        // All lanes quiet -> Quiet (empty topic stays cold, X12''').
        assert_eq!(
            combine_kafka_probe_lanes(&[Ok(false), Ok(false)]),
            Ok(ProbeOutcome::Quiet)
        );
        // Non-outage refusal (e.g. 29 TOPIC_AUTHORIZATION_FAILED) -> Pending so supervisor halts it.
        assert_eq!(
            combine_kafka_probe_lanes(&[Err(None), Ok(false)]),
            Ok(ProbeOutcome::Pending)
        );
    }
}
