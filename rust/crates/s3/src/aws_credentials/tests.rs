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
use logkeeper_effects::WallClock;
use rtdb_effects::{deterministic::DeterministicEffects, deterministic::FaultPlan, deterministic::Seed};
use rtdb_s3::credential_port::S3CredentialPort;

use super::AwsBoundCredentials;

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
