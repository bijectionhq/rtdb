use std::{
    num::NonZeroU64,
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
use logkeeper_contract::effects::WallClock;
use rtdb_effects::{deterministic::DeterministicEffects, deterministic::FaultPlan, deterministic::Seed};
use rtdb_s3::credential_port::S3CredentialPort;

use super::{AwsBoundCredentials, AwsTokenFileSource};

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
        let source = AwsBoundCredentials::from_provider(
            SharedCredentialsProvider::new(RotatingAws {
                calls: Arc::clone(&calls),
                wall: Arc::clone(&wall),
            }),
            wall,
        );
        let first = source.credential().await.unwrap();
        assert_eq!(first.access_key_id, "AKIA0");
        let second = source.credential().await.unwrap();
        assert_eq!(second.access_key_id, "AKIA1");
        let third = source.credential().await.unwrap();
        assert_eq!(third.access_key_id, "AKIA1");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn aws_token_file_loads_credentials_and_refuses_an_empty_file() {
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
        let ttl = NonZeroU64::new(3_600).unwrap();
        let aws = AwsTokenFileSource::new(aws_path, Arc::clone(&wall), ttl);
        let c = aws.credential().await.unwrap();
        assert_eq!(c.access_key_id, "AKIA");
        assert_eq!(c.session_token.as_deref(), Some("TOK"));

        let empty_path = dir.path().join("empty.json");
        std::fs::write(&empty_path, "").unwrap();
        let empty = AwsTokenFileSource::new(empty_path, wall, ttl);
        assert_eq!(empty.credential().await.unwrap_err().code, crate::errors::TOKEN_FILE);
    });
}
