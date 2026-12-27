use std::{path::PathBuf, sync::Arc, time::Duration};
use bijection_effects::WallClock;
use rtdb_outbound::refresh::Refreshing;
use rtdb_azure::credential_port::{AzureAuth, AzureCredential, AzureCredentialPort};
use rtdb_gcs::credential_port::{GcsCredential, GcsCredentialPort};
use rtdb_value::error::{Anomaly, Result};
use tokio::io::AsyncReadExt;
use zeroize::Zeroizing;

/// A workload agent rotates this access token by atomically replacing the file.
pub(super) struct ObjectToken {
    path: PathBuf,
    cache: Refreshing<Zeroizing<String>>,
}

const TOKEN_REUSE: Duration = Duration::from_secs(30);

impl ObjectToken {
    pub(super) fn new(path: PathBuf, wall: Arc<dyn WallClock>) -> Self {
        Self { path, cache: Refreshing::new(wall, Duration::ZERO) }
    }

    async fn read(&self) -> Result<String> {
        let token = self.cache.get_or_refresh(|| async {
            let value = self.load().await?;
            let lifetime = self.cache.read_again_after(TOKEN_REUSE)
                .ok_or_else(|| crate::deployment::invalid("Object token refresh exceeds the clock range"))?;
            Ok((value, lifetime))
        }).await?;
        Ok(token.as_str().to_owned())
    }

    async fn load(&self) -> Result<Zeroizing<String>> {
        let unavailable = |_| Anomaly::from_code(crate::errors::SECRET_FILE_UNREADABLE, "Object access token unavailable");
        let file = tokio::fs::File::open(&self.path).await.map_err(unavailable)?;
        let mut token = Zeroizing::new(String::new());
        file.take(65537).read_to_string(&mut token).await.map_err(unavailable)?;
        let value = token.trim_end_matches(['\r', '\n']);
        if token.len() > 65536 || value.is_empty() || !value.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(crate::deployment::invalid("Expected one bounded bearer access token"));
        }
        Ok(Zeroizing::new(value.to_owned()))
    }
}

#[async_trait::async_trait]
impl AzureCredentialPort for ObjectToken {
    async fn credential(&self) -> Result<AzureCredential> {
        Ok(AzureCredential { auth: AzureAuth::BearerToken(self.read().await?), expires_at: None })
    }
}

#[async_trait::async_trait]
impl GcsCredentialPort for ObjectToken {
    async fn credential(&self) -> Result<GcsCredential> {
        Ok(GcsCredential { bearer_token: self.read().await?, user_project: None, expires_at: None })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicI64, Ordering};
    use bijection_effects::WallTime;

    #[derive(Default)]
    struct Clock(AtomicI64);
    impl WallClock for Clock {
        fn now(&self) -> WallTime { WallTime::from_micros(self.0.load(Ordering::Relaxed)) }
    }

    #[tokio::test]
    async fn cloud_objects_reread_rotated_tokens_and_refuse_invalid_material() {
        let directory = tempfile::tempdir().unwrap();
        let clock = Arc::new(Clock::default());
        let token = ObjectToken::new(directory.path().join("token"), clock.clone());
        assert!(token.read().await.is_err());
        std::fs::write(&token.path, "first\n").unwrap();
        let first = AzureCredentialPort::credential(&token).await.unwrap();
        assert_eq!(first.auth, AzureAuth::BearerToken("first".into()));
        std::fs::write(&token.path, "second\r\n").unwrap();
        assert_eq!(GcsCredentialPort::credential(&token).await.unwrap().bearer_token, "first");
        clock.0.store(30_000_000, Ordering::Relaxed);
        let second = GcsCredentialPort::credential(&token).await.unwrap();
        assert_eq!(second.bearer_token, "second");
        clock.0.store(60_000_000, Ordering::Relaxed);
        for value in [String::new(), "token\nheader".into(), "x".repeat(65537)] {
            std::fs::write(&token.path, value).unwrap();
            assert!(token.read().await.is_err());
        }
    }
}
