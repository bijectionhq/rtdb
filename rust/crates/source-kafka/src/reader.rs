//! Kafka [`UpstreamReader`] over the pure-Rust fetch-only wire client and immutable-id Schema
//! Registry client (Pass F §3.1, §3.4, M5, M10, M17, M18, M22, D1, D2, D5).
//!
//! Manual assignment of EVERY partition discovered in Metadata (no consumer group).

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

use async_trait::async_trait;
use rtdb_effects::Monotonic;
use rtdb_outbound::{HttpClient, OAuthClientConfig, OutboundConnector, TokenSource};
use rtdb_record_decode::{RawRecord, RecordOrigin, ResolvedSchema};
use rtdb_source::{
    CommittedThrough, KafkaCredential, KafkaErrorInput, KafkaSasl, SourceFault, UpstreamEvent,
    UpstreamReader, classify_kafka,
};
use rtdb_source_state::{
    Cursor, Frontier, FrontierFixed, KafkaSite, Lane, LaneFrontier, Mark, OwnedBinding, Position,
    RtdbCheck, UpstreamId,
};
use rtdb_value::timestamp::Timestamp;

use crate::{
    KafkaSourceSettings,
    client::{BrokerConnection, TopicMetadata},
    registry::{SchemaRegistryClient, strip_confluent_wire_header},
    settings::KafkaPayloadFormat,
};

/// Passive Kafka reader owned by one `SourceSupervisor`. Holds no clock and no retry loop.
pub struct KafkaUpstreamReader {
    settings: KafkaSourceSettings,
    credential: KafkaCredential,
    connector: OutboundConnector,
    oauth: Option<Arc<TokenSource>>,
    registry: Option<SchemaRegistryClient>,
    upstream: UpstreamId,
    frontier_fixed: Option<FrontierFixed>,
    metadata: TopicMetadata,
    /// Per-partition next fetch offset computed strictly by D5 seek rules.
    next_offsets: BTreeMap<i32, u64>,
    leader_conns: BTreeMap<i32, BrokerConnection>,
    queued: VecDeque<UpstreamEvent>,
    round_robin_index: usize,
}

impl KafkaUpstreamReader {
    pub async fn open(
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &KafkaCredential,
        connector: &OutboundConnector,
        clock: &Arc<dyn Monotonic>,
    ) -> Result<Self, SourceFault> {
        let settings = KafkaSourceSettings::decode_and_validate(&binding.settings)?;
        let oauth = build_broker_oauth(&credential.sasl, connector, clock)?;
        let mut bootstrap = connect_any_bootstrap(credential, oauth.as_deref(), connector).await?;
        let metadata = bootstrap
            .metadata(&settings.topic)
            .await
            .map_err(|e| classify_kafka(e.site, e.input))?;
        bootstrap.close().await;

        let upstream = UpstreamId::kafka(&metadata.cluster_id, &metadata.topic_id).map_err(|_| {
            classify_kafka(
                KafkaSite::Metadata,
                KafkaErrorInput::Check(RtdbCheck::InvalidWireFrame),
            )
        })?;
        if let Some(expected) = &binding.upstream
            && expected != &upstream
        {
            return Err(classify_kafka(
                KafkaSite::Metadata,
                KafkaErrorInput::Check(RtdbCheck::UpstreamIdChanged),
            ));
        }

        let mut leader_conns: BTreeMap<i32, BrokerConnection> = BTreeMap::new();
        let mut frontier_lanes: BTreeMap<Lane, LaneFrontier> = BTreeMap::new();
        let mut next_offsets: BTreeMap<i32, u64> = BTreeMap::new();

        for part in &metadata.partitions {
            if part.error_code != 0 {
                return Err(classify_kafka(
                    KafkaSite::Metadata,
                    KafkaErrorInput::BrokerCode(part.error_code),
                ));
            }
            let lane = Lane::partition(part.partition_id).map_err(|_| {
                classify_kafka(
                    KafkaSite::Metadata,
                    KafkaErrorInput::Check(RtdbCheck::NegativeKafkaPartition),
                )
            })?;
            let conn = ensure_leader_conn(
                part.leader_id,
                &metadata,
                credential,
                oauth.as_deref(),
                connector,
                &mut leader_conns,
            )
            .await?;

            let earliest_raw = conn
                .list_offset(&settings.topic, part.partition_id, -2)
                .await
                .map_err(|e| classify_kafka(e.site, e.input))?;
            let latest_raw = conn
                .list_offset(&settings.topic, part.partition_id, -1)
                .await
                .map_err(|e| classify_kafka(e.site, e.input))?;
            let earliest = Mark::kafka_offset(earliest_raw).map_err(|_| {
                classify_kafka(
                    KafkaSite::ListOffsets,
                    KafkaErrorInput::Check(RtdbCheck::NegativeKafkaOffset),
                )
            })?;
            let latest = Mark::kafka_offset(latest_raw).map_err(|_| {
                classify_kafka(
                    KafkaSite::ListOffsets,
                    KafkaErrorInput::Check(RtdbCheck::NegativeKafkaOffset),
                )
            })?;
            frontier_lanes.insert(
                lane,
                LaneFrontier {
                    accepted_start: earliest,
                    high_water: latest,
                },
            );

            // D5 seek rules: Through(m) -> m.at + 1, Unread in frontier -> accepted_start, Unread absent -> 0.
            let folded_frontier_lane = binding
                .frontier
                .as_ref()
                .and_then(|f| f.lanes.get(&lane))
                .or_else(|| frontier_lanes.get(&lane));
            let lane_cursor = cursor
                .map(|c| c.lane(lane))
                .unwrap_or(rtdb_source_state::LaneCursor::Unread);
            let seek_target = lane_cursor.kafka_seek_offset(folded_frontier_lane);

            // D5: retained low above seek target is UpstreamBehind, which halts.
            if earliest.at > seek_target {
                return Err(classify_kafka(
                    KafkaSite::ListOffsets,
                    KafkaErrorInput::Check(RtdbCheck::RetainedLowAboveSeekTarget),
                ));
            }
            next_offsets.insert(part.partition_id, seek_target);
        }

        let frontier_fixed = if binding.frontier.is_none() {
            let frontier = Frontier::new(upstream.clone(), frontier_lanes);
            Some(FrontierFixed::new(upstream.clone(), frontier).map_err(|_| {
                classify_kafka(
                    KafkaSite::Metadata,
                    KafkaErrorInput::Check(RtdbCheck::InvalidWireFrame),
                )
            })?)
        } else {
            None
        };

        let registry = credential
            .registry
            .as_ref()
            .map(|r| SchemaRegistryClient::new(r.clone(), connector.clone(), Arc::clone(clock), Arc::new(kafka_http(connector))))
            .transpose()?;

        let mut queued = VecDeque::new();
        if let Some(ff) = &frontier_fixed {
            queued.push_back(UpstreamEvent::FrontierReady(ff.clone()));
        }

        Ok(Self {
            settings,
            credential: credential.clone(),
            connector: connector.clone(),
            oauth,
            registry,
            upstream,
            frontier_fixed,
            metadata,
            next_offsets,
            leader_conns,
            queued,
            round_robin_index: 0,
        })
    }

    async fn resolve_payload_schema(
        &mut self,
        format: KafkaPayloadFormat,
        raw: Option<Vec<u8>>,
    ) -> Result<(Option<Vec<u8>>, Option<ResolvedSchema>), SourceFault> {
        let Some(bytes) = raw else {
            return Ok((None, None));
        };
        if matches!(format, KafkaPayloadFormat::Avro | KafkaPayloadFormat::Protobuf)
            && let Some(registry) = self.registry.as_mut()
            && let Some((schema_id, body)) = strip_confluent_wire_header(&bytes)
        {
            let schema = registry.fetch_by_id(schema_id).await?;
            return Ok((Some(body.to_vec()), Some(schema)));
        }
        Ok((Some(bytes), None))
    }
}

#[async_trait]
impl UpstreamReader for KafkaUpstreamReader {
    fn frontier_fixed(&self) -> Option<FrontierFixed> {
        self.frontier_fixed.clone()
    }

    async fn next(&mut self) -> Result<UpstreamEvent, SourceFault> {
        loop {
            if let Some(ev) = self.queued.pop_front() {
                return Ok(ev);
            }
            if self.metadata.partitions.is_empty() {
                return Ok(UpstreamEvent::Keepalive { upstream_time: None });
            }
            let part_idx = self.round_robin_index % self.metadata.partitions.len();
            self.round_robin_index = self.round_robin_index.wrapping_add(1);
            let part = self.metadata.partitions[part_idx].clone();
            let offset_u64 = *self.next_offsets.get(&part.partition_id).unwrap_or(&0);
            let fetch_offset = i64::try_from(offset_u64).map_err(|_| {
                classify_kafka(
                    KafkaSite::Fetch,
                    KafkaErrorInput::Check(RtdbCheck::NegativeKafkaOffset),
                )
            })?;
            let conn = ensure_leader_conn(
                part.leader_id,
                &self.metadata,
                &self.credential,
                self.oauth.as_deref(),
                &self.connector,
                &mut self.leader_conns,
            )
            .await?;
            let records = conn
                .fetch(
                    &self.settings.topic,
                    part.partition_id,
                    fetch_offset,
                    self.settings.max_fetch_bytes,
                    self.settings.fetch_max_wait_ms,
                )
                .await
                .map_err(|e| classify_kafka(e.site, e.input))?;

            if records.is_empty() {
                return Ok(UpstreamEvent::Keepalive { upstream_time: None });
            }

            let key_fmt = self.settings.key_format;
            let val_fmt = self.settings.value_format;
            for rec in records {
                let mark = Mark::kafka_offset(rec.offset).map_err(|_| {
                    classify_kafka(
                        KafkaSite::Fetch,
                        KafkaErrorInput::Check(RtdbCheck::NegativeKafkaOffset),
                    )
                })?;
                let lane = Lane::partition(rec.partition).map_err(|_| {
                    classify_kafka(
                        KafkaSite::Fetch,
                        KafkaErrorInput::Check(RtdbCheck::NegativeKafkaPartition),
                    )
                })?;
                let (key, key_schema) = match key_fmt {
                    Some(fmt) => self.resolve_payload_schema(fmt, rec.key).await?,
                    None => (rec.key, None),
                };
                let (value, value_schema) = self.resolve_payload_schema(val_fmt, rec.value).await?;
                let timestamp = (rec.timestamp_ms >= 0)
                    .then(|| Timestamp(rec.timestamp_ms.saturating_mul(1_000)));
                let is_delete = value.is_none();
                self.next_offsets.insert(rec.partition, mark.at.saturating_add(1));
                self.queued.push_back(UpstreamEvent::Record(RawRecord {
                    position: Position {
                        upstream: self.upstream.clone(),
                        lane,
                        mark,
                    },
                    origin: RecordOrigin::Kafka {
                        topic: self.settings.topic.clone(),
                        partition: rec.partition,
                    },
                    timestamp,
                    key,
                    value,
                    key_schema,
                    value_schema,
                    headers: rec.headers,
                    is_delete,
                }));
            }
        }
    }

    async fn acknowledge(&mut self, _through: &CommittedThrough) -> Result<(), SourceFault> {
        // Kafka uses manual partition assignment with NO consumer group (M17, I10-30).
        // Committed cursor lives solely in RTDB's fold.
        Ok(())
    }

    async fn close(self: Box<Self>) {
        for (_, conn) in self.leader_conns {
            conn.close().await;
        }
    }
}

fn kafka_http(connector: &OutboundConnector) -> HttpClient {
    HttpClient::new(connector.clone(), rtdb_budget::memory::MemoryBudget::new(8 << 20))
}

pub(crate) fn build_broker_oauth(
    sasl: &KafkaSasl,
    connector: &OutboundConnector,
    clock: &Arc<dyn Monotonic>,
) -> Result<Option<Arc<TokenSource>>, SourceFault> {
    let KafkaSasl::OAuthBearer {
        token_endpoint,
        transport,
        client_id,
        client_secret,
        scope,
        timeout,
    } = sasl
    else {
        return Ok(None);
    };
    let dest = connector.policy().admit_url(token_endpoint).map_err(|_| {
        classify_kafka(
            KafkaSite::Sasl,
            KafkaErrorInput::Check(RtdbCheck::EgressDenied),
        )
    })?;
    let source = TokenSource::new(
        OAuthClientConfig {
            token_endpoint: dest,
            security: transport.clone(),
            client_id: client_id.clone(),
            client_secret: client_secret.clone(),
            scope: scope.clone(),
            timeout: *timeout,
            refresh_margin: std::time::Duration::from_secs(30),
        },
        Arc::new(kafka_http(connector)),
        Arc::clone(clock),
    )
    .map_err(|_| {
        classify_kafka(
            KafkaSite::Sasl,
            KafkaErrorInput::Check(RtdbCheck::InvalidCredential),
        )
    })?;
    Ok(Some(Arc::new(source)))
}

pub(crate) async fn connect_any_bootstrap(
    credential: &KafkaCredential,
    oauth: Option<&TokenSource>,
    connector: &OutboundConnector,
) -> Result<BrokerConnection, SourceFault> {
    let mut last_err = None;
    for (host, port) in &credential.bootstrap_servers {
        match BrokerConnection::connect(
            host,
            *port,
            &credential.transport,
            &credential.sasl,
            oauth,
            connector,
            credential.connect_timeout,
            credential.request_timeout,
        )
        .await
        {
            Ok(conn) => return Ok(conn),
            Err(err) => last_err = Some(err),
        }
    }
    let err = last_err.unwrap_or_else(|| {
        crate::client::wire::KafkaWireError::check(
            KafkaSite::Metadata,
            RtdbCheck::InvalidCredential,
            "No Kafka bootstrap servers configured",
        )
    });
    Err(classify_kafka(err.site, err.input))
}

pub(crate) async fn ensure_leader_conn<'a>(
    leader_id: i32,
    metadata: &TopicMetadata,
    credential: &KafkaCredential,
    oauth: Option<&TokenSource>,
    connector: &OutboundConnector,
    pool: &'a mut BTreeMap<i32, BrokerConnection>,
) -> Result<&'a mut BrokerConnection, SourceFault> {
    if !pool.contains_key(&leader_id) {
        let broker = metadata.brokers.get(&leader_id).ok_or_else(|| {
            classify_kafka(
                KafkaSite::Metadata,
                KafkaErrorInput::BrokerCode(5), // LEADER_NOT_AVAILABLE
            )
        })?;
        // M22: Metadata-advertised broker passes EgressPolicy inside BrokerConnection::connect!
        let conn = BrokerConnection::connect(
            &broker.host,
            broker.port,
            &credential.transport,
            &credential.sasl,
            oauth,
            connector,
            credential.connect_timeout,
            credential.request_timeout,
        )
        .await
        .map_err(|e| classify_kafka(e.site, e.input))?;
        pool.insert(leader_id, conn);
    }
    Ok(pool.get_mut(&leader_id).expect("inserted"))
}
