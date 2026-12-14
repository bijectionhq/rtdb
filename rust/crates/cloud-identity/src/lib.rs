//! Root-only cloud credential implementations for `rtdb-s3`, `rtdb-gcs`, and `rtdb-azure` (Pass L §3.5).
//!
//! Provider adapters hold no identity logic, read no environment, run no subprocesses, and contact no IMDS.
//! Production credential sources (AWS default chain, Azure managed identity & workload federation, Google metadata, static)
//! and developer token-file sources live here, using an injected [`rtdb_effects::WallClock`].

mod aws;
mod azure;
mod gcp;
mod refresh;
pub mod errors;

pub use aws::{AwsDefaultChainSource, AwsTokenFileSource, StaticAwsCredentials};
pub use azure::{
    AzureManagedIdentitySource, AzureTokenFileSource, AzureWorkloadFederationSource,
    StaticAzureCredentials,
};
pub use gcp::{GcpMetadataSource, GcpTokenFileSource, StaticGcsCredentials};

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use aws_credential_types::{
        Credentials,
        provider::{ProvideCredentials, SharedCredentialsProvider, future},
    };
    use rtdb_azure::credential_port::{AzureAuth, AzureCredentialPort};
    use rtdb_effects::{WallClock, deterministic::{DeterministicEffects, FaultPlan, Seed}};
    use rtdb_gcs::credential_port::GcsCredentialPort;
    use rtdb_s3::credential_port::S3CredentialPort;

    use super::*;

    struct RotatingAws {
        calls: Arc<AtomicUsize>,
        wall: Arc<dyn WallClock>,
    }

    impl std::fmt::Debug for RotatingAws {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("RotatingAws")
        }
    }

    impl ProvideCredentials for RotatingAws {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            future::ProvideCredentials::new(async move {
                let n = self.calls.fetch_add(1, Ordering::SeqCst);
                let ttl = if n == 0 { 30 } else { 3600 };
                let expiry = self
                    .wall
                    .now()
                    .saturating_add(Duration::from_secs(ttl))
                    .to_system_time()
                    .unwrap();
                Ok(Credentials::new(
                    format!("AKIA{n}"),
                    format!("secret-{n}"),
                    Some(format!("tok-{n}")),
                    Some(expiry),
                    "test",
                ))
            })
        }
    }

    #[test]
    fn aws_monitor_refreshes_expiring_credentials_and_caches_fresh_ones() {
        let det = DeterministicEffects::new(Seed(11), FaultPlan::empty()).unwrap();
        let wall = Arc::clone(det.effects().wall());
        det.block_on(async move {
            let calls = Arc::new(AtomicUsize::new(0));
            let source = AwsDefaultChainSource::from_provider(
                SharedCredentialsProvider::new(RotatingAws {
                    calls: Arc::clone(&calls),
                    wall: Arc::clone(&wall),
                }),
                wall,
            );
            let first = source.credential().await.unwrap();
            assert_eq!(first.access_key_id, "AKIA0");
            // First expires within refresh margin (30s < 60s), so second call refreshes.
            let second = source.credential().await.unwrap();
            assert_eq!(second.access_key_id, "AKIA1");
            // Second has 3600s TTL, so third call serves from Monitor cache without calling provider.
            let third = source.credential().await.unwrap();
            assert_eq!(third.access_key_id, "AKIA1");
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        });
    }

    #[test]
    fn developer_token_file_sources_load_and_refuse_empty_files() {
        let det = DeterministicEffects::new(Seed(12), FaultPlan::empty()).unwrap();
        let wall = Arc::clone(det.effects().wall());
        det.block_on(async move {
            let dir = tempfile::tempdir().unwrap();
            let aws_path = dir.path().join("aws.json");
            std::fs::write(
                &aws_path,
                r#"{"access_key_id":"AKIA","secret_access_key":"SEC","session_token":"TOK"}"#,
            )
            .unwrap();
            let aws = AwsTokenFileSource::new(aws_path, Arc::clone(&wall));
            let c = aws.credential().await.unwrap();
            assert_eq!(c.access_key_id, "AKIA");
            assert_eq!(c.session_token.as_deref(), Some("TOK"));

            let az_path = dir.path().join("azure.tok");
            std::fs::write(&az_path, "  az-bearer-123 \n").unwrap();
            let az = AzureTokenFileSource::new(az_path, Arc::clone(&wall), Duration::from_secs(60));
            assert_eq!(az.credential().await.unwrap().auth, AzureAuth::BearerToken("az-bearer-123".into()));

            let empty_path = dir.path().join("empty.tok");
            std::fs::write(&empty_path, "   \n").unwrap();
            let gcp = GcpTokenFileSource::new(empty_path, Some("proj".into()), wall, Duration::from_secs(60));
            assert!(gcp.credential().await.is_err());
        });
    }
}
