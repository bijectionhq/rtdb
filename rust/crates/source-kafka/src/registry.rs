//! Schema Registry HTTP client over `rtdb-outbound` (`HttpClient` + `TokenSource`) fetching
//! strictly by immutable schema id or pinned `(subject, version)` (Pass F §3.2, M11, M13, X12''',
//! X12'''', I10-11, I10-13, I10-39).
//!
//! No `LatestCache`, no `Selection::{Latest, Metadata}`, no `reqwest`, no OpenSSL.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_effects::Monotonic;
use rtdb_outbound::{
    HttpAuth, HttpExchange, HttpMethod, HttpRequest, OAuthClientConfig, OutboundConnector,
    TokenSource,
};
use rtdb_record_decode::ResolvedSchema;
use rtdb_source::{
    KafkaErrorInput, RegistryAuth, SchemaRegistryCredential, SourceFault, classify_kafka,
};
use rtdb_source_state::{KafkaSite, RtdbCheck};
use serde::Deserialize;

/// Strips the Confluent 5-byte wire header (`0x00` magic byte + big-endian `i32` immutable schema id).
pub fn strip_confluent_wire_header(bytes: &[u8]) -> Option<(i32, &[u8])> {
    if bytes.len() < 5 || bytes[0] != 0x00 {
        return None;
    }
    let id = i32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
    (id > 0).then_some((id, &bytes[5..]))
}

/// Passive Schema Registry client owned by one `KafkaUpstreamReader`, caching schemas strictly by
/// immutable numeric schema ID (never by mutable subject/latest!).
pub struct SchemaRegistryClient {
    credential: SchemaRegistryCredential,
    connector: OutboundConnector,
    http: Arc<dyn HttpExchange>,
    oauth: Option<Arc<TokenSource>>,
    cache: BTreeMap<i32, ResolvedSchema>,
}

impl SchemaRegistryClient {
    pub fn new(
        credential: SchemaRegistryCredential,
        connector: OutboundConnector,
        clock: Arc<dyn Monotonic>,
        http: Arc<dyn HttpExchange>,
    ) -> Result<Self, SourceFault> {
        let oauth = match &credential.auth {
            RegistryAuth::OAuthBearer {
                token_endpoint,
                transport,
                client_id,
                client_secret,
                scope,
                timeout,
            } => {
                let dest = connector
                    .policy()
                    .admit_url(token_endpoint)
                    .map_err(|_| {
                        classify_kafka(
                            KafkaSite::RegistryFetch,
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
                    http.clone(),
                    clock,
                )
                .map_err(|_| {
                    classify_kafka(
                        KafkaSite::RegistryFetch,
                        KafkaErrorInput::Check(RtdbCheck::InvalidCredential),
                    )
                })?;
                Some(Arc::new(source))
            }
            _ => None,
        };
        Ok(Self {
            credential,
            connector,
            http,
            oauth,
            cache: BTreeMap::new(),
        })
    }

    /// Fetches a schema by its immutable global schema ID (`GET /schemas/ids/{id}`).
    /// HTTP `401` and `403` classify as `Unauthorized` (X12''', X12'''').
    pub async fn fetch_by_id(&mut self, id: i32) -> Result<ResolvedSchema, SourceFault> {
        if let Some(cached) = self.cache.get(&id) {
            return Ok(cached.clone());
        }
        let base = self.credential.url.trim_end_matches('/');
        let url = format!("{base}/schemas/ids/{id}");
        let body = self.get_json(&url).await?;

        #[derive(Deserialize)]
        struct SchemaReply {
            schema: String,
            #[serde(rename = "schemaType")]
            schema_type: Option<String>,
        }
        let reply: SchemaReply = serde_json::from_slice(&body).map_err(|_| {
            classify_kafka(
                KafkaSite::RegistryFetch,
                KafkaErrorInput::Check(RtdbCheck::InvalidWireFrame),
            )
        })?;
        let resolved = match reply.schema_type.as_deref().unwrap_or("AVRO") {
            "AVRO" => ResolvedSchema::Avro {
                id,
                schema_json: reply.schema,
            },
            "JSON" => ResolvedSchema::JsonSchema {
                id,
                schema_json: reply.schema,
            },
            "PROTOBUF" => ResolvedSchema::Protobuf {
                id,
                descriptor_set: reply.schema.into_bytes(),
                message_name: String::new(),
            },
            _ => {
                return Err(classify_kafka(
                    KafkaSite::RegistryFetch,
                    KafkaErrorInput::Check(RtdbCheck::InvalidWireFrame),
                ));
            }
        };
        self.cache.insert(id, resolved.clone());
        Ok(resolved)
    }

    /// Fetches an immutable pinned `(subject, version)` schema coordinate (`GET /subjects/{s}/versions/{v}`).
    pub async fn fetch_pinned(&mut self, subject: &str, version: i32) -> Result<ResolvedSchema, SourceFault> {
        let base = self.credential.url.trim_end_matches('/');
        let url = format!("{base}/subjects/{subject}/versions/{version}");
        let body = self.get_json(&url).await?;

        #[derive(Deserialize)]
        struct VersionReply {
            id: i32,
            schema: String,
            #[serde(rename = "schemaType")]
            schema_type: Option<String>,
        }
        let reply: VersionReply = serde_json::from_slice(&body).map_err(|_| {
            classify_kafka(
                KafkaSite::RegistryFetch,
                KafkaErrorInput::Check(RtdbCheck::InvalidWireFrame),
            )
        })?;
        let resolved = match reply.schema_type.as_deref().unwrap_or("AVRO") {
            "AVRO" => ResolvedSchema::Avro {
                id: reply.id,
                schema_json: reply.schema,
            },
            "JSON" => ResolvedSchema::JsonSchema {
                id: reply.id,
                schema_json: reply.schema,
            },
            "PROTOBUF" => ResolvedSchema::Protobuf {
                id: reply.id,
                descriptor_set: reply.schema.into_bytes(),
                message_name: String::new(),
            },
            _ => {
                return Err(classify_kafka(
                    KafkaSite::RegistryFetch,
                    KafkaErrorInput::Check(RtdbCheck::InvalidWireFrame),
                ));
            }
        };
        self.cache.insert(reply.id, resolved.clone());
        Ok(resolved)
    }

    async fn get_json(&self, url: &str) -> Result<Bytes, SourceFault> {
        let destination = self
            .connector
            .policy()
            .admit_url(url)
            .map_err(|_| {
                classify_kafka(
                    KafkaSite::RegistryFetch,
                    KafkaErrorInput::Check(RtdbCheck::EgressDenied),
                )
            })?;
        let auth = match &self.credential.auth {
            RegistryAuth::None => HttpAuth::None,
            RegistryAuth::Basic { username, password } => HttpAuth::Basic {
                username: username.clone(),
                password: password.clone(),
            },
            RegistryAuth::OAuthBearer { .. } => {
                let source = self.oauth.as_ref().expect("initialized above");
                let tok = source.token().await.map_err(|e| {
                    if matches!(e.kind, rtdb_value::error::Kind::Forbidden(_)) {
                        classify_kafka(KafkaSite::RegistryFetch, KafkaErrorInput::HttpStatus(401))
                    } else {
                        classify_kafka(KafkaSite::RegistryFetch, KafkaErrorInput::Transport)
                    }
                })?;
                HttpAuth::Bearer(zeroize::Zeroizing::new(tok.access_token().to_owned()))
            }
        };
        let resp = self
            .http
            .execute(HttpRequest {
                method: HttpMethod::Get,
                destination,
                security: self.credential.transport.clone(),
                headers: vec![(
                    "accept".into(),
                    "application/vnd.schemaregistry.v1+json, application/json".into(),
                )],
                body: Bytes::new(),
                auth,
                timeout: self.credential.timeout,
                maximum_response_bytes: std::num::NonZeroUsize::new(4 << 20).unwrap(),
            })
            .await
            .map_err(|_| classify_kafka(KafkaSite::RegistryFetch, KafkaErrorInput::Transport))?;

        if !(200..300).contains(&resp.status) {
            return Err(classify_kafka(
                KafkaSite::RegistryFetch,
                KafkaErrorInput::HttpStatus(resp.status),
            ));
        }
        Ok(resp.body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confluent_wire_header_parses_immutable_schema_id() {
        let raw = [0x00, 0x00, 0x00, 0x00, 0x2a, b'h', b'i'];
        let (id, payload) = strip_confluent_wire_header(&raw).unwrap();
        assert_eq!(id, 42);
        assert_eq!(payload, b"hi");
        assert!(strip_confluent_wire_header(&[0x01, 0, 0, 0, 1]).is_none());
        assert!(strip_confluent_wire_header(&[0x00, 0, 0, 0, 0]).is_none());
    }
}
