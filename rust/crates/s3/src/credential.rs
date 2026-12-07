use std::sync::Arc;
use std::time::Duration;
use async_trait::async_trait;
use aws_credential_types::{Credentials, provider::{ProvideCredentials, SharedCredentialsProvider}};
use object_store::{CredentialProvider, aws::AwsCredential};
use rtdb_effects::{WallClock, WallTime};
use tokio::sync::Mutex;

pub(crate) struct CredentialBridge {
    provider: SharedCredentialsProvider,
    wall: Arc<dyn WallClock>,
    cached: Mutex<Option<Credentials>>,
}

impl std::fmt::Debug for CredentialBridge {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("AwsCredentialBridge") }
}

impl CredentialBridge {
    pub fn new(provider: SharedCredentialsProvider, wall: Arc<dyn WallClock>) -> Self {
        Self { provider, wall, cached: Mutex::new(None) }
    }
}

#[async_trait]
impl CredentialProvider for CredentialBridge {
    type Credential = AwsCredential;
    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let mut cached = self.cached.lock().await;
        let fresh_until = self.wall.now().saturating_add(Duration::from_secs(60));
        if cached.as_ref().is_none_or(|credentials| {
            credentials.expiry().is_some_and(|expiry| WallTime::from_system_time(expiry) <= fresh_until)
        }) {
            *cached = Some(self.provider.provide_credentials().await.map_err(|source| object_store::Error::Generic { store: "S3", source: Box::new(source) })?);
        }
        let credentials = cached.as_ref().ok_or_else(|| object_store::Error::Generic { store: "S3", source: "AWS provider returned no credentials".into() })?;
        Ok(Arc::new(AwsCredential { key_id: credentials.access_key_id().into(), secret_key: credentials.secret_access_key().into(), token: credentials.session_token().map(str::to_owned) }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use aws_credential_types::provider::future;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    struct Rotating {
        calls: Arc<AtomicUsize>,
        wall: Arc<dyn WallClock>,
    }

    impl std::fmt::Debug for Rotating {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("Rotating")
        }
    }

    impl ProvideCredentials for Rotating {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a> where Self: 'a {
            future::ProvideCredentials::new(async move {
                let call = self.calls.fetch_add(1, Ordering::SeqCst);
                let expiry = self
                    .wall
                    .now()
                    .saturating_add(Duration::from_secs(if call == 0 { 30 } else { 3600 }))
                    .to_system_time()
                    .expect("valid system time");
                Ok(Credentials::new(format!("key-{call}"), "secret", Some(format!("token-{call}")), Some(expiry), "test"))
            })
        }
    }

    #[test]
    fn expiring_credentials_refresh_and_unexpired_credentials_share_the_cache() {
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let wall = Arc::clone(det.effects().wall());
        det.block_on(async move {
            let calls = Arc::new(AtomicUsize::new(0));
            let bridge = CredentialBridge::new(
                SharedCredentialsProvider::new(Rotating { calls: Arc::clone(&calls), wall: Arc::clone(&wall) }),
                wall,
            );
            assert_eq!(bridge.get_credential().await.unwrap().token.as_deref(), Some("token-0"));
            assert_eq!(bridge.get_credential().await.unwrap().token.as_deref(), Some("token-1"));
            assert_eq!(bridge.get_credential().await.unwrap().key_id, "key-1");
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert!(!format!("{bridge:?}").contains("secret"));
        });
    }
}
