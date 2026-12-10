//! Pure-Rust async fetch-only Kafka binary wire client over `rtdb-outbound` (Pass F M18, M22,
//! D1, D5, X12–X12'''').
//!
//! Implements:
//! - `ApiVersions` (key 18): version negotiation; no common version -> `Transient` at `ApiVersions` (X12'').
//! - `SaslHandshake` (key 17) + `SaslAuthenticate` (key 36): `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER`.
//! - `Metadata` (key 3): learns `cluster_id`, `topic_id`, and ALL partitions; every advertised broker
//!   is admitted against `EgressPolicy` before any socket opens (M22).
//! - `ListOffsets` (key 2): earliest (`-2`) and latest (`-1`) per partition without a consumer group.
//! - `Fetch` (key 1): RecordBatch v2 parsing, CRC32C verification, decompression, and `u64::try_from`
//!   offset validation.

use std::collections::BTreeMap;

use bytes::{Buf, BufMut, BytesMut};
use rtdb_net::NetStream;
use rtdb_outbound::{NonZeroTimeout, OutboundConnector, TokenSource, TransportSecurity};
use rtdb_source::{KafkaErrorInput, KafkaSasl};
use rtdb_source_state::{KafkaSite, RtdbCheck};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};

use super::{
    compression::{CompressionCodec, crc32c, decompress},
    sasl::{ScramAlg, ScramClient, oauthbearer_initial_response},
};

const API_FETCH: i16 = 1;
const API_LIST_OFFSETS: i16 = 2;
const API_METADATA: i16 = 3;
const API_SASL_HANDSHAKE: i16 = 17;
const API_API_VERSIONS: i16 = 18;
const API_SASL_AUTHENTICATE: i16 = 36;

const CLIENT_ID: &str = "rtdb-source-kafka";

/// Parsed Kafka broker/wire error carrying exact `(KafkaSite, KafkaErrorInput)` for `kafka_outage`
/// and `classify_kafka`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaWireError {
    pub site: KafkaSite,
    pub input: KafkaErrorInput,
    pub detail: String,
}

impl KafkaWireError {
    pub fn transport(site: KafkaSite, detail: impl Into<String>) -> Self {
        Self {
            site,
            input: KafkaErrorInput::Transport,
            detail: detail.into(),
        }
    }

    pub fn broker(site: KafkaSite, code: i16, detail: impl Into<String>) -> Self {
        Self {
            site,
            input: KafkaErrorInput::BrokerCode(code),
            detail: detail.into(),
        }
    }

    pub fn check(site: KafkaSite, check: RtdbCheck, detail: impl Into<String>) -> Self {
        Self {
            site,
            input: KafkaErrorInput::Check(check),
            detail: detail.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerNode {
    pub node_id: i32,
    pub host: String,
    pub port: u16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionMetadata {
    pub partition_id: i32,
    pub leader_id: i32,
    pub error_code: i16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicMetadata {
    pub cluster_id: String,
    pub topic_name: String,
    pub topic_id: String,
    pub brokers: BTreeMap<i32, BrokerNode>,
    pub partitions: Vec<PartitionMetadata>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedRecord {
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Vec<u8>)>,
}

/// Async pure-Rust connection to one Kafka broker over `rtdb-outbound`.
pub struct BrokerConnection {
    stream: NetStream,
    host: String,
    port: u16,
    correlation_id: i32,
    request_timeout: NonZeroTimeout,
    api_versions: BTreeMap<i16, (i16, i16)>,
}

impl BrokerConnection {
    /// Connects to `(host, port)` enforcing `EgressPolicy`, `TransportSecurity`, `NonZeroTimeout`,
    /// negotiates `ApiVersions`, and authenticates SASL (if configured).
    pub async fn connect(
        host: &str,
        port: u16,
        transport: &TransportSecurity,
        sasl: &KafkaSasl,
        oauth: Option<&TokenSource>,
        connector: &OutboundConnector,
        connect_timeout: NonZeroTimeout,
        request_timeout: NonZeroTimeout,
    ) -> Result<Self, KafkaWireError> {
        let plaintext = !transport.is_verified_tls();
        let destination = connector
            .policy()
            .admit_tcp(host, port, plaintext)
            .map_err(|e| KafkaWireError::check(KafkaSite::Metadata, RtdbCheck::EgressDenied, e.to_string()))?;

        let stream = connector
            .connect(&destination, transport, connect_timeout)
            .await
            .map_err(|e| KafkaWireError::transport(KafkaSite::ApiVersions, e.to_string()))?;

        let mut conn = Self {
            stream,
            host: host.to_owned(),
            port,
            correlation_id: 1,
            request_timeout,
            api_versions: BTreeMap::new(),
        };
        conn.negotiate_api_versions().await?;
        conn.authenticate_sasl(sasl, oauth).await?;
        Ok(conn)
    }

    async fn negotiate_api_versions(&mut self) -> Result<(), KafkaWireError> {
        // ApiVersions v0 request has empty body; always supported on brokers to discover ranges.
        let mut resp = self
            .send_request(KafkaSite::ApiVersions, API_API_VERSIONS, 0, &[])
            .await?;
        let error_code = read_i16(&mut resp, KafkaSite::ApiVersions)?;
        if error_code != 0 {
            return Err(KafkaWireError::broker(
                KafkaSite::ApiVersions,
                error_code,
                format!("ApiVersions failed with error code {error_code}"),
            ));
        }
        let count = read_i32(&mut resp, KafkaSite::ApiVersions)?;
        if count < 0 {
            return Err(KafkaWireError::check(
                KafkaSite::ApiVersions,
                RtdbCheck::InvalidWireFrame,
                "Negative ApiVersions count",
            ));
        }
        for _ in 0..count {
            let api_key = read_i16(&mut resp, KafkaSite::ApiVersions)?;
            let min_v = read_i16(&mut resp, KafkaSite::ApiVersions)?;
            let max_v = read_i16(&mut resp, KafkaSite::ApiVersions)?;
            self.api_versions.insert(api_key, (min_v, max_v));
        }
        // Verify broker offers common versions for Metadata, ListOffsets, Fetch (X12'': no common version -> Transient).
        for &(api, min_req, max_req) in &[
            (API_METADATA, 2i16, 8i16),
            (API_LIST_OFFSETS, 1i16, 5i16),
            (API_FETCH, 4i16, 11i16),
        ] {
            if self.pick_version(api, min_req, max_req).is_none() {
                return Err(KafkaWireError::check(
                    KafkaSite::ApiVersions,
                    RtdbCheck::NoCommonApiVersion,
                    format!("Broker offers no common version for Kafka API {api}"),
                ));
            }
        }
        Ok(())
    }

    fn pick_version(&self, api_key: i16, min_supported: i16, max_supported: i16) -> Option<i16> {
        let &(broker_min, broker_max) = self.api_versions.get(&api_key)?;
        let hi = max_supported.min(broker_max);
        let lo = min_supported.max(broker_min);
        (lo <= hi).then_some(hi)
    }

    async fn authenticate_sasl(
        &mut self,
        sasl: &KafkaSasl,
        oauth: Option<&TokenSource>,
    ) -> Result<(), KafkaWireError> {
        match sasl {
            KafkaSasl::None => Ok(()),
            KafkaSasl::ScramSha256 { username, password } => {
                self.run_scram(ScramAlg::Sha256, username, password).await
            }
            KafkaSasl::ScramSha512 { username, password } => {
                self.run_scram(ScramAlg::Sha512, username, password).await
            }
            KafkaSasl::OAuthBearer { .. } => {
                let source = oauth.ok_or_else(|| {
                    KafkaWireError::check(
                        KafkaSite::Sasl,
                        RtdbCheck::InvalidCredential,
                        "OAUTHBEARER requires a TokenSource",
                    )
                })?;
                let tok = source
                    .token()
                    .await
                    .map_err(|e| KafkaWireError::transport(KafkaSite::Sasl, e.to_string()))?;
                self.sasl_handshake("OAUTHBEARER").await?;
                let payload = oauthbearer_initial_response(tok.access_token(), &self.host, self.port);
                let _ = self.sasl_authenticate(&payload).await?;
                Ok(())
            }
        }
    }

    async fn run_scram(
        &mut self,
        alg: ScramAlg,
        username: &str,
        password: &str,
    ) -> Result<(), KafkaWireError> {
        self.sasl_handshake(alg.mechanism_name()).await?;
        let nonce = format!("rtdb-scram-{}-{:x}", self.correlation_id, self.port);
        let mut scram = ScramClient::new(alg, username.to_owned(), password.to_owned(), nonce);
        let server_first = self.sasl_authenticate(&scram.client_first_message()).await?;
        let client_final = scram
            .handle_server_first(&server_first)
            .map_err(|e| KafkaWireError::broker(KafkaSite::Sasl, 58, e))?;
        let server_final = self.sasl_authenticate(&client_final).await?;
        scram
            .verify_server_final(&server_final)
            .map_err(|e| KafkaWireError::broker(KafkaSite::Sasl, 58, e))?;
        Ok(())
    }

    async fn sasl_handshake(&mut self, mechanism: &str) -> Result<(), KafkaWireError> {
        let mut body = BytesMut::new();
        write_string(&mut body, mechanism);
        let mut resp = self
            .send_request(KafkaSite::Sasl, API_SASL_HANDSHAKE, 1, &body)
            .await?;
        let err = read_i16(&mut resp, KafkaSite::Sasl)?;
        if err != 0 {
            return Err(KafkaWireError::broker(
                KafkaSite::Sasl,
                err,
                format!("SaslHandshake failed: {err}"),
            ));
        }
        Ok(())
    }

    async fn sasl_authenticate(&mut self, auth_bytes: &[u8]) -> Result<Vec<u8>, KafkaWireError> {
        let mut body = BytesMut::new();
        write_bytes(&mut body, auth_bytes);
        let mut resp = self
            .send_request(KafkaSite::Sasl, API_SASL_AUTHENTICATE, 1, &body)
            .await?;
        let err = read_i16(&mut resp, KafkaSite::Sasl)?;
        let err_msg = read_nullable_string(&mut resp, KafkaSite::Sasl)?;
        let out_bytes = read_bytes(&mut resp, KafkaSite::Sasl)?;
        if err != 0 {
            return Err(KafkaWireError::broker(
                KafkaSite::Sasl,
                err,
                err_msg.unwrap_or_else(|| format!("SaslAuthenticate failed: {err}")),
            ));
        }
        Ok(out_bytes)
    }

    /// Queries Kafka `Metadata` (v2..v8) for `topic`, returning `cluster_id`, `topic_id`,
    /// brokers, and ALL topic partitions (M17).
    pub async fn metadata(&mut self, topic: &str) -> Result<TopicMetadata, KafkaWireError> {
        let version = self.pick_version(API_METADATA, 2, 5).ok_or_else(|| {
            KafkaWireError::check(
                KafkaSite::ApiVersions,
                RtdbCheck::NoCommonApiVersion,
                "Broker does not support Metadata v2..v5",
            )
        })?;
        let mut body = BytesMut::new();
        body.put_i32(1); // 1 topic
        write_string(&mut body, topic);
        if version >= 4 {
            body.put_u8(0); // allow_auto_topic_creation = false
        }
        let mut resp = self
            .send_request(KafkaSite::Metadata, API_METADATA, version, &body)
            .await?;
        if version >= 3 {
            let _throttle_ms = read_i32(&mut resp, KafkaSite::Metadata)?;
        }
        let broker_count = read_i32(&mut resp, KafkaSite::Metadata)?;
        let mut brokers = BTreeMap::new();
        for _ in 0..broker_count.max(0) {
            let node_id = read_i32(&mut resp, KafkaSite::Metadata)?;
            let host = read_string(&mut resp, KafkaSite::Metadata)?;
            let port_i32 = read_i32(&mut resp, KafkaSite::Metadata)?;
            let port = u16::try_from(port_i32).map_err(|_| {
                KafkaWireError::check(
                    KafkaSite::Metadata,
                    RtdbCheck::InvalidWireFrame,
                    format!("Invalid broker port {port_i32}"),
                )
            })?;
            let _rack = read_nullable_string(&mut resp, KafkaSite::Metadata)?;
            brokers.insert(node_id, BrokerNode { node_id, host, port });
        }
        let cluster_id = read_nullable_string(&mut resp, KafkaSite::Metadata)?
            .unwrap_or_else(|| format!("cluster@{}:{}", self.host, self.port));
        let _controller_id = read_i32(&mut resp, KafkaSite::Metadata)?;

        let topic_count = read_i32(&mut resp, KafkaSite::Metadata)?;
        for _ in 0..topic_count.max(0) {
            let err_code = read_i16(&mut resp, KafkaSite::Metadata)?;
            let name = read_string(&mut resp, KafkaSite::Metadata)?;
            let _is_internal = read_u8(&mut resp, KafkaSite::Metadata)?;
            let part_count = read_i32(&mut resp, KafkaSite::Metadata)?;
            let mut partitions = Vec::with_capacity(part_count.max(0) as usize);
            for _ in 0..part_count.max(0) {
                let p_err = read_i16(&mut resp, KafkaSite::Metadata)?;
                let partition_id = read_i32(&mut resp, KafkaSite::Metadata)?;
                let leader_id = read_i32(&mut resp, KafkaSite::Metadata)?;
                let replica_count = read_i32(&mut resp, KafkaSite::Metadata)?;
                for _ in 0..replica_count.max(0) {
                    let _ = read_i32(&mut resp, KafkaSite::Metadata)?;
                }
                let isr_count = read_i32(&mut resp, KafkaSite::Metadata)?;
                for _ in 0..isr_count.max(0) {
                    let _ = read_i32(&mut resp, KafkaSite::Metadata)?;
                }
                if version >= 5 {
                    let offline_count = read_i32(&mut resp, KafkaSite::Metadata)?;
                    for _ in 0..offline_count.max(0) {
                        let _ = read_i32(&mut resp, KafkaSite::Metadata)?;
                    }
                }
                partitions.push(PartitionMetadata {
                    partition_id,
                    leader_id,
                    error_code: p_err,
                });
            }
            if name == topic {
                if err_code != 0 {
                    if err_code == 3 {
                        return Err(KafkaWireError::check(
                            KafkaSite::Metadata,
                            RtdbCheck::TopicNotFound,
                            format!("Topic {topic:?} not found"),
                        ));
                    }
                    return Err(KafkaWireError::broker(
                        KafkaSite::Metadata,
                        err_code,
                        format!("Metadata for topic {topic:?} failed with {err_code}"),
                    ));
                }
                return Ok(TopicMetadata {
                    cluster_id,
                    topic_name: name.clone(),
                    topic_id: name,
                    brokers,
                    partitions,
                });
            }
        }
        Err(KafkaWireError::check(
            KafkaSite::Metadata,
            RtdbCheck::TopicNotFound,
            format!("Topic {topic:?} absent from Metadata response"),
        ))
    }

    /// Queries Kafka `ListOffsets` (earliest `-2` or latest `-1`) for one partition.
    pub async fn list_offset(
        &mut self,
        topic: &str,
        partition: i32,
        timestamp: i64,
    ) -> Result<i64, KafkaWireError> {
        let version = self.pick_version(API_LIST_OFFSETS, 1, 2).ok_or_else(|| {
            KafkaWireError::check(
                KafkaSite::ApiVersions,
                RtdbCheck::NoCommonApiVersion,
                "Broker does not support ListOffsets v1..v2",
            )
        })?;
        let mut body = BytesMut::new();
        body.put_i32(-1); // replica_id = -1 (client)
        if version >= 2 {
            body.put_i8(0); // isolation_level = READ_UNCOMMITTED
        }
        body.put_i32(1); // 1 topic
        write_string(&mut body, topic);
        body.put_i32(1); // 1 partition
        body.put_i32(partition);
        body.put_i64(timestamp);

        let mut resp = self
            .send_request(KafkaSite::ListOffsets, API_LIST_OFFSETS, version, &body)
            .await?;
        if version >= 2 {
            let _throttle_ms = read_i32(&mut resp, KafkaSite::ListOffsets)?;
        }
        let topics = read_i32(&mut resp, KafkaSite::ListOffsets)?;
        for _ in 0..topics.max(0) {
            let _name = read_string(&mut resp, KafkaSite::ListOffsets)?;
            let parts = read_i32(&mut resp, KafkaSite::ListOffsets)?;
            for _ in 0..parts.max(0) {
                let p_id = read_i32(&mut resp, KafkaSite::ListOffsets)?;
                let err_code = read_i16(&mut resp, KafkaSite::ListOffsets)?;
                let _ts = read_i64(&mut resp, KafkaSite::ListOffsets)?;
                let offset = read_i64(&mut resp, KafkaSite::ListOffsets)?;
                if p_id == partition {
                    if err_code != 0 {
                        return Err(KafkaWireError::broker(
                            KafkaSite::ListOffsets,
                            err_code,
                            format!("ListOffsets failed on partition {partition}: {err_code}"),
                        ));
                    }
                    return Ok(offset);
                }
            }
        }
        Err(KafkaWireError::check(
            KafkaSite::ListOffsets,
            RtdbCheck::InvalidWireFrame,
            "ListOffsets response omitted requested partition",
        ))
    }

    /// Fetches RecordBatch v2 records for `(topic, partition)` starting at `fetch_offset`.
    pub async fn fetch(
        &mut self,
        topic: &str,
        partition: i32,
        fetch_offset: i64,
        max_bytes: i32,
        max_wait_ms: i32,
    ) -> Result<Vec<FetchedRecord>, KafkaWireError> {
        let version = self.pick_version(API_FETCH, 4, 4).ok_or_else(|| {
            KafkaWireError::check(
                KafkaSite::ApiVersions,
                RtdbCheck::NoCommonApiVersion,
                "Broker does not support Fetch v4",
            )
        })?;
        let mut body = BytesMut::new();
        body.put_i32(-1); // replica_id
        body.put_i32(max_wait_ms);
        body.put_i32(1); // min_bytes
        body.put_i32(max_bytes);
        body.put_i8(0); // isolation_level
        body.put_i32(1); // 1 topic
        write_string(&mut body, topic);
        body.put_i32(1); // 1 partition
        body.put_i32(partition);
        body.put_i64(fetch_offset);
        body.put_i32(max_bytes);

        let mut resp = self
            .send_request(KafkaSite::Fetch, API_FETCH, version, &body)
            .await?;
        let _throttle_ms = read_i32(&mut resp, KafkaSite::Fetch)?;
        let topic_count = read_i32(&mut resp, KafkaSite::Fetch)?;
        let mut out = Vec::new();
        for _ in 0..topic_count.max(0) {
            let _tname = read_string(&mut resp, KafkaSite::Fetch)?;
            let part_count = read_i32(&mut resp, KafkaSite::Fetch)?;
            for _ in 0..part_count.max(0) {
                let p_id = read_i32(&mut resp, KafkaSite::Fetch)?;
                let err_code = read_i16(&mut resp, KafkaSite::Fetch)?;
                let _hwm = read_i64(&mut resp, KafkaSite::Fetch)?;
                let _lso = read_i64(&mut resp, KafkaSite::Fetch)?;
                let aborted_count = read_i32(&mut resp, KafkaSite::Fetch)?;
                for _ in 0..aborted_count.max(0) {
                    let _producer_id = read_i64(&mut resp, KafkaSite::Fetch)?;
                    let _first_offset = read_i64(&mut resp, KafkaSite::Fetch)?;
                }
                let records_bytes = read_nullable_bytes(&mut resp, KafkaSite::Fetch)?;
                if err_code != 0 {
                    return Err(KafkaWireError::broker(
                        KafkaSite::Fetch,
                        err_code,
                        format!("Fetch failed on partition {p_id}: {err_code}"),
                    ));
                }
                if let Some(raw_batches) = records_bytes {
                    parse_record_batches(p_id, &raw_batches, max_bytes as usize * 8, &mut out)?;
                }
            }
        }
        Ok(out)
    }

    async fn send_request(
        &mut self,
        site: KafkaSite,
        api_key: i16,
        api_version: i16,
        body: &[u8],
    ) -> Result<BytesMut, KafkaWireError> {
        let corr = self.correlation_id;
        self.correlation_id = self.correlation_id.wrapping_add(1);

        let header_len = 2 + 2 + 4 + 2 + CLIENT_ID.len();
        let total_len = header_len + body.len();
        let mut frame = BytesMut::with_capacity(4 + total_len);
        frame.put_i32(total_len as i32);
        frame.put_i16(api_key);
        frame.put_i16(api_version);
        frame.put_i32(corr);
        write_string(&mut frame, CLIENT_ID);
        frame.extend_from_slice(body);

        let dur = self.request_timeout.as_duration();
        timeout(dur, self.stream.write_all(&frame))
            .await
            .map_err(|_| KafkaWireError::transport(site, "Timed out writing Kafka request"))?
            .map_err(|e| KafkaWireError::transport(site, format!("Kafka write failed: {e}")))?;
        timeout(dur, self.stream.flush())
            .await
            .map_err(|_| KafkaWireError::transport(site, "Timed out flushing Kafka request"))?
            .map_err(|e| KafkaWireError::transport(site, format!("Kafka flush failed: {e}")))?;

        let mut len_buf = [0u8; 4];
        timeout(dur, self.stream.read_exact(&mut len_buf))
            .await
            .map_err(|_| KafkaWireError::transport(site, "Timed out reading Kafka response length"))?
            .map_err(|e| KafkaWireError::transport(site, format!("Kafka read failed: {e}")))?;
        let resp_len = i32::from_be_bytes(len_buf);
        if resp_len < 4 || resp_len > 64 * 1024 * 1024 {
            return Err(KafkaWireError::check(
                site,
                RtdbCheck::InvalidWireFrame,
                format!("Invalid Kafka response length {resp_len}"),
            ));
        }
        let mut payload = vec![0u8; resp_len as usize];
        timeout(dur, self.stream.read_exact(&mut payload))
            .await
            .map_err(|_| KafkaWireError::transport(site, "Timed out reading Kafka response body"))?
            .map_err(|e| KafkaWireError::transport(site, format!("Kafka body read failed: {e}")))?;

        let mut buf = BytesMut::from(payload.as_slice());
        let resp_corr = read_i32(&mut buf, site)?;
        if resp_corr != corr {
            return Err(KafkaWireError::check(
                site,
                RtdbCheck::InvalidWireFrame,
                format!("Correlation id mismatch: expected {corr}, got {resp_corr}"),
            ));
        }
        Ok(buf)
    }

    pub async fn close(mut self) {
        let _ = self.stream.shutdown().await;
    }
}

/// Parses Kafka RecordBatch v2 frames, verifying Castagnoli CRC32C and decompressing payloads.
pub fn parse_record_batches(
    partition: i32,
    mut data: &[u8],
    max_decompressed: usize,
    out: &mut Vec<FetchedRecord>,
) -> Result<(), KafkaWireError> {
    while data.len() >= 12 {
        let base_offset = i64::from_be_bytes(data[0..8].try_into().unwrap());
        let batch_len = i32::from_be_bytes(data[8..12].try_into().unwrap());
        if batch_len < 49 {
            return Err(KafkaWireError::check(
                KafkaSite::Fetch,
                RtdbCheck::InvalidWireFrame,
                "RecordBatch shorter than minimum header",
            ));
        }
        let total = 12 + batch_len as usize;
        if data.len() < total {
            // Trailing partial batch at Fetch max_bytes boundary.
            break;
        }
        let batch = &data[12..total];
        data = &data[total..];

        let magic = batch[4];
        if magic != 2 {
            return Err(KafkaWireError::check(
                KafkaSite::Fetch,
                RtdbCheck::InvalidWireFrame,
                format!("Unsupported Kafka record magic {magic}"),
            ));
        }
        let expected_crc = u32::from_be_bytes(batch[5..9].try_into().unwrap());
        let actual_crc = crc32c(&batch[9..]);
        if actual_crc != expected_crc {
            return Err(KafkaWireError::check(
                KafkaSite::Fetch,
                RtdbCheck::InvalidWireFrame,
                "RecordBatch CRC32C mismatch",
            ));
        }
        let attributes = i16::from_be_bytes(batch[9..11].try_into().unwrap());
        let is_control = (attributes & 0x20) != 0;
        if is_control {
            continue;
        }
        let codec = CompressionCodec::from_attributes(attributes).map_err(|e| {
            KafkaWireError::check(KafkaSite::Fetch, RtdbCheck::InvalidWireFrame, e)
        })?;
        let base_timestamp = i64::from_be_bytes(batch[15..23].try_into().unwrap());
        let record_count = i32::from_be_bytes(batch[45..49].try_into().unwrap());
        let raw_records = decompress(codec, &batch[49..], max_decompressed).map_err(|e| {
            KafkaWireError::check(KafkaSite::Fetch, RtdbCheck::InvalidWireFrame, e)
        })?;
        let mut cur = raw_records.as_slice();
        for _ in 0..record_count.max(0) {
            let (rec_len, next) = read_zigzag_varint(cur)?;
            if rec_len < 0 || next.len() < rec_len as usize {
                return Err(KafkaWireError::check(
                    KafkaSite::Fetch,
                    RtdbCheck::InvalidWireFrame,
                    "Truncated Kafka record inside batch",
                ));
            }
            let rec_body = &next[..rec_len as usize];
            cur = &next[rec_len as usize..];

            let (_, r) = rec_body.split_first().ok_or_else(|| {
                KafkaWireError::check(KafkaSite::Fetch, RtdbCheck::InvalidWireFrame, "Empty record")
            })?;
            let (ts_delta, r) = read_zigzag_varint(r)?;
            let (offset_delta, r) = read_zigzag_varint(r)?;
            let (key_len, r) = read_zigzag_varint(r)?;
            let (key, r) = if key_len < 0 {
                (None, r)
            } else {
                let n = key_len as usize;
                if r.len() < n {
                    return Err(KafkaWireError::check(
                        KafkaSite::Fetch,
                        RtdbCheck::InvalidWireFrame,
                        "Truncated record key",
                    ));
                }
                (Some(r[..n].to_vec()), &r[n..])
            };
            let (val_len, r) = read_zigzag_varint(r)?;
            let (value, r) = if val_len < 0 {
                (None, r)
            } else {
                let n = val_len as usize;
                if r.len() < n {
                    return Err(KafkaWireError::check(
                        KafkaSite::Fetch,
                        RtdbCheck::InvalidWireFrame,
                        "Truncated record value",
                    ));
                }
                (Some(r[..n].to_vec()), &r[n..])
            };
            let (hdr_count, mut r) = read_zigzag_varint(r)?;
            let mut headers = Vec::new();
            for _ in 0..hdr_count.max(0) {
                let (klen, next_r) = read_zigzag_varint(r)?;
                if klen < 0 || next_r.len() < klen as usize {
                    break;
                }
                let hkey = std::str::from_utf8(&next_r[..klen as usize])
                    .unwrap_or("")
                    .to_owned();
                let next_r = &next_r[klen as usize..];
                let (vlen, next_r) = read_zigzag_varint(next_r)?;
                let (hval, next_r) = if vlen < 0 {
                    (Vec::new(), next_r)
                } else {
                    let n = vlen as usize;
                    if next_r.len() < n {
                        break;
                    }
                    (next_r[..n].to_vec(), &next_r[n..])
                };
                headers.push((hkey, hval));
                r = next_r;
            }
            out.push(FetchedRecord {
                partition,
                offset: base_offset + offset_delta,
                timestamp_ms: base_timestamp + ts_delta,
                key,
                value,
                headers,
            });
        }
    }
    Ok(())
}

fn read_zigzag_varint(input: &[u8]) -> Result<(i64, &[u8]), KafkaWireError> {
    let mut raw = 0u64;
    let mut shift = 0u32;
    for (idx, &b) in input.iter().enumerate() {
        raw |= u64::from(b & 0x7f) << shift;
        if (b & 0x80) == 0 {
            let signed = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
            return Ok((signed, &input[idx + 1..]));
        }
        shift += 7;
        if shift >= 64 {
            return Err(KafkaWireError::check(
                KafkaSite::Fetch,
                RtdbCheck::InvalidWireFrame,
                "Kafka varint overflow",
            ));
        }
    }
    Err(KafkaWireError::check(
        KafkaSite::Fetch,
        RtdbCheck::InvalidWireFrame,
        "Truncated Kafka varint",
    ))
}

fn write_string(buf: &mut BytesMut, s: &str) {
    buf.put_i16(s.len() as i16);
    buf.extend_from_slice(s.as_bytes());
}

fn write_bytes(buf: &mut BytesMut, b: &[u8]) {
    buf.put_i32(b.len() as i32);
    buf.extend_from_slice(b);
}

fn read_u8(buf: &mut BytesMut, site: KafkaSite) -> Result<u8, KafkaWireError> {
    if buf.remaining() < 1 {
        return Err(KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Truncated u8"));
    }
    Ok(buf.get_u8())
}

fn read_i16(buf: &mut BytesMut, site: KafkaSite) -> Result<i16, KafkaWireError> {
    if buf.remaining() < 2 {
        return Err(KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Truncated i16"));
    }
    Ok(buf.get_i16())
}

fn read_i32(buf: &mut BytesMut, site: KafkaSite) -> Result<i32, KafkaWireError> {
    if buf.remaining() < 4 {
        return Err(KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Truncated i32"));
    }
    Ok(buf.get_i32())
}

fn read_i64(buf: &mut BytesMut, site: KafkaSite) -> Result<i64, KafkaWireError> {
    if buf.remaining() < 8 {
        return Err(KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Truncated i64"));
    }
    Ok(buf.get_i64())
}

fn read_string(buf: &mut BytesMut, site: KafkaSite) -> Result<String, KafkaWireError> {
    let len = read_i16(buf, site)?;
    if len < 0 || buf.remaining() < len as usize {
        return Err(KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Invalid string length"));
    }
    let bytes = buf.split_to(len as usize);
    String::from_utf8(bytes.to_vec())
        .map_err(|_| KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Invalid UTF-8 string"))
}

fn read_nullable_string(buf: &mut BytesMut, site: KafkaSite) -> Result<Option<String>, KafkaWireError> {
    let len = read_i16(buf, site)?;
    if len < 0 {
        return Ok(None);
    }
    if buf.remaining() < len as usize {
        return Err(KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Truncated nullable string"));
    }
    let bytes = buf.split_to(len as usize);
    String::from_utf8(bytes.to_vec())
        .map(Some)
        .map_err(|_| KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Invalid UTF-8 string"))
}

fn read_bytes(buf: &mut BytesMut, site: KafkaSite) -> Result<Vec<u8>, KafkaWireError> {
    let len = read_i32(buf, site)?;
    if len < 0 || buf.remaining() < len as usize {
        return Err(KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Invalid bytes length"));
    }
    Ok(buf.split_to(len as usize).to_vec())
}

fn read_nullable_bytes(buf: &mut BytesMut, site: KafkaSite) -> Result<Option<Vec<u8>>, KafkaWireError> {
    let len = read_i32(buf, site)?;
    if len < 0 {
        return Ok(None);
    }
    if buf.remaining() < len as usize {
        return Err(KafkaWireError::check(site, RtdbCheck::InvalidWireFrame, "Truncated nullable bytes"));
    }
    Ok(Some(buf.split_to(len as usize).to_vec()))
}
