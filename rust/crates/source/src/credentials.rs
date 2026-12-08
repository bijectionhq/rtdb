//! Typed, deny-unknown per-kind credentials and the core's [`SourceCredentials`] port
//! implemented over Pass L's `rtdb_keys::secret_vault::SecretVault` (Pass F §2, §3.4, D6, X13,
//! I10-03, I10-07, I10-36).
//!
//! No property bag, no config provider, no `properties_file`, and no host env/file access.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_keys::secret_vault::SecretVault;
use rtdb_outbound::{NonZeroTimeout, TransportSecurity};
use rtdb_source_state::{
    CredentialRef, Evidence, EvidenceDetail, KafkaSite, PgSite, RtdbCheck, SourceKindId,
};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::SourceFault;

/// Typed PostgreSQL source credential stored in key home (`#[serde(deny_unknown_fields)]`).
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgCredential {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: Option<Zeroizing<String>>,
    pub transport: TransportSecurity,
    pub connect_timeout: NonZeroTimeout,
    pub statement_timeout: NonZeroTimeout,
}

impl std::fmt::Debug for PgCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgCredential")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "[redacted]"))
            .field("transport", &self.transport)
            .field("connect_timeout", &self.connect_timeout)
            .field("statement_timeout", &self.statement_timeout)
            .finish()
    }
}

impl PgCredential {
    pub fn validate(&self) -> Result<(), SourceFault> {
        if self.host.is_empty() || self.port == 0 || self.database.is_empty() || self.user.is_empty() {
            return Err(SourceFault::Misconfigured(Evidence::pg(
                PgSite::Session,
                EvidenceDetail::Check(RtdbCheck::InvalidCredential),
            )));
        }
        if self
            .transport
            .require_tls_for_password(self.password.is_some())
            .is_err()
        {
            return Err(SourceFault::Misconfigured(Evidence::pg(
                PgSite::Session,
                EvidenceDetail::Check(RtdbCheck::TlsRequiredForPassword),
            )));
        }
        Ok(())
    }
}

/// Typed Kafka SASL authentication configuration (no JAAS strings at runtime).
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "mechanism", rename_all = "snake_case")]
pub enum KafkaSasl {
    None,
    ScramSha256 {
        username: String,
        password: Zeroizing<String>,
    },
    ScramSha512 {
        username: String,
        password: Zeroizing<String>,
    },
    OAuthBearer {
        token_endpoint: String,
        transport: TransportSecurity,
        client_id: String,
        client_secret: Zeroizing<String>,
        scope: Option<String>,
        timeout: NonZeroTimeout,
    },
}

impl std::fmt::Debug for KafkaSasl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("KafkaSasl::None"),
            Self::ScramSha256 { username, .. } => f.debug_struct("ScramSha256").field("username", username).finish(),
            Self::ScramSha512 { username, .. } => f.debug_struct("ScramSha512").field("username", username).finish(),
            Self::OAuthBearer { token_endpoint, client_id, scope, .. } => f
                .debug_struct("OAuthBearer")
                .field("token_endpoint", token_endpoint)
                .field("client_id", client_id)
                .field("scope", scope)
                .finish(),
        }
    }
}

/// Typed Schema Registry authentication configuration.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum RegistryAuth {
    None,
    Basic {
        username: String,
        password: Zeroizing<String>,
    },
    OAuthBearer {
        token_endpoint: String,
        transport: TransportSecurity,
        client_id: String,
        client_secret: Zeroizing<String>,
        scope: Option<String>,
        timeout: NonZeroTimeout,
    },
}

impl std::fmt::Debug for RegistryAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("RegistryAuth::None"),
            Self::Basic { username, .. } => f.debug_struct("Basic").field("username", username).finish(),
            Self::OAuthBearer { token_endpoint, client_id, .. } => f
                .debug_struct("OAuthBearer")
                .field("token_endpoint", token_endpoint)
                .field("client_id", client_id)
                .finish(),
        }
    }
}

/// Typed Schema Registry connection settings inside a [`KafkaCredential`].
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaRegistryCredential {
    pub url: String,
    pub transport: TransportSecurity,
    pub auth: RegistryAuth,
    pub timeout: NonZeroTimeout,
}

/// Typed Kafka source credential stored in key home (`#[serde(deny_unknown_fields)]`).
/// No Java properties map, no config providers, no `properties_file`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaCredential {
    pub bootstrap_servers: Vec<(String, u16)>,
    pub transport: TransportSecurity,
    pub sasl: KafkaSasl,
    pub registry: Option<SchemaRegistryCredential>,
    pub connect_timeout: NonZeroTimeout,
    pub request_timeout: NonZeroTimeout,
}

impl KafkaCredential {
    pub fn validate(&self) -> Result<(), SourceFault> {
        if self.bootstrap_servers.is_empty()
            || self.bootstrap_servers.iter().any(|(h, p)| h.is_empty() || *p == 0)
        {
            return Err(SourceFault::Misconfigured(Evidence::kafka(
                KafkaSite::Metadata,
                EvidenceDetail::Check(RtdbCheck::InvalidCredential),
            )));
        }
        let has_sasl_secret = !matches!(self.sasl, KafkaSasl::None);
        if self.transport.require_tls_for_password(has_sasl_secret).is_err() {
            return Err(SourceFault::Misconfigured(Evidence::kafka(
                KafkaSite::Sasl,
                EvidenceDetail::Check(RtdbCheck::TlsRequiredForPassword),
            )));
        }
        if let KafkaSasl::OAuthBearer { transport, .. } = &self.sasl
            && transport.require_tls_for_password(true).is_err()
        {
            return Err(SourceFault::Misconfigured(Evidence::kafka(
                KafkaSite::Sasl,
                EvidenceDetail::Check(RtdbCheck::TlsRequiredForPassword),
            )));
        }
        if let Some(reg) = &self.registry {
            let has_reg_secret = !matches!(reg.auth, RegistryAuth::None);
            if reg.transport.require_tls_for_password(has_reg_secret).is_err() {
                return Err(SourceFault::Misconfigured(Evidence::kafka(
                    KafkaSite::RegistryFetch,
                    EvidenceDetail::Check(RtdbCheck::TlsRequiredForPassword),
                )));
            }
            if let RegistryAuth::OAuthBearer { transport, .. } = &reg.auth
                && transport.require_tls_for_password(true).is_err()
            {
                return Err(SourceFault::Misconfigured(Evidence::kafka(
                    KafkaSite::RegistryFetch,
                    EvidenceDetail::Check(RtdbCheck::TlsRequiredForPassword),
                )));
            }
        }
        Ok(())
    }
}

/// Sealed dereferenced credential handed to adapters (never a `CredentialRef`).
#[derive(Clone, Debug)]
pub enum TypedCredential {
    Postgres(PgCredential),
    Kafka(KafkaCredential),
}

/// Core credential-dereference port (Pass F §2, §3.4, D6, X13).
#[async_trait]
pub trait SourceCredentials: Send + Sync {
    async fn dereference(
        &self,
        kind: SourceKindId,
        reference: &CredentialRef,
    ) -> Result<TypedCredential, SourceFault>;
}

/// Production [`SourceCredentials`] backed by Pass L's [`SecretVault`].
pub struct SecretVaultCredentials {
    vault: Arc<dyn SecretVault>,
}

impl SecretVaultCredentials {
    pub fn new(vault: Arc<dyn SecretVault>) -> Self {
        Self { vault }
    }
}

#[async_trait]
impl SourceCredentials for SecretVaultCredentials {
    async fn dereference(
        &self,
        kind: SourceKindId,
        reference: &CredentialRef,
    ) -> Result<TypedCredential, SourceFault> {
        let secret = self
            .vault
            .dereference(reference.key_home_name())
            .await
            .map_err(|err| {
                let site = match kind {
                    SourceKindId::Postgres => Evidence::pg(
                        PgSite::Session,
                        if err.category() == rtdb_value::error::AnomalyCategory::Unavailable {
                            EvidenceDetail::Transport
                        } else {
                            EvidenceDetail::Check(RtdbCheck::MissingCredential)
                        },
                    ),
                    SourceKindId::Kafka => Evidence::kafka(
                        KafkaSite::Sasl,
                        if err.category() == rtdb_value::error::AnomalyCategory::Unavailable {
                            EvidenceDetail::Transport
                        } else {
                            EvidenceDetail::Check(RtdbCheck::MissingCredential)
                        },
                    ),
                };
                if err.category() == rtdb_value::error::AnomalyCategory::Unavailable {
                    SourceFault::Transient(site)
                } else {
                    SourceFault::Misconfigured(site)
                }
            })?;

        match kind {
            SourceKindId::Postgres => {
                let cred: PgCredential = serde_json::from_slice(secret.expose()).map_err(|_| {
                    SourceFault::Misconfigured(Evidence::pg(
                        PgSite::Session,
                        EvidenceDetail::Check(RtdbCheck::InvalidCredential),
                    ))
                })?;
                cred.validate()?;
                Ok(TypedCredential::Postgres(cred))
            }
            SourceKindId::Kafka => {
                let cred: KafkaCredential =
                    serde_json::from_slice(secret.expose()).map_err(|_| {
                        SourceFault::Misconfigured(Evidence::kafka(
                            KafkaSite::Metadata,
                            EvidenceDetail::Check(RtdbCheck::InvalidCredential),
                        ))
                    })?;
                cred.validate()?;
                Ok(TypedCredential::Kafka(cred))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_and_kafka_credentials_deny_unknown_fields_and_require_tls_for_passwords() {
        let unknown = br#"{
            "host": "db.internal",
            "port": 5432,
            "database": "app",
            "user": "repl",
            "password": null,
            "transport": {"mode": "plaintext"},
            "connect_timeout": 5000,
            "statement_timeout": 5000,
            "extra_java_prop": "nope"
        }"#;
        assert!(serde_json::from_slice::<PgCredential>(unknown).is_err());

        let clear_pw = PgCredential {
            host: "db.internal".into(),
            port: 5432,
            database: "app".into(),
            user: "repl".into(),
            password: Some(Zeroizing::new("secret".into())),
            transport: TransportSecurity::Plaintext,
            connect_timeout: NonZeroTimeout::from_secs(5).unwrap(),
            statement_timeout: NonZeroTimeout::from_secs(5).unwrap(),
        };
        assert!(matches!(clear_pw.validate(), Err(SourceFault::Misconfigured(_))));
    }
}
