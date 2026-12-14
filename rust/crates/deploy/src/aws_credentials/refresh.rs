use std::{future::Future, sync::Arc, time::Duration};

use rtdb_effects::{WallClock, WallTime};
use rtdb_value::error::{Kind, Result};
use tokio::sync::Mutex;

#[derive(Clone, Copy)]
pub(crate) enum CredentialLifetime {
    Unbounded,
    ExpiresAt(WallTime),
    ReadAgainAt(WallTime),
}

impl From<Option<WallTime>> for CredentialLifetime {
    fn from(expiry: Option<WallTime>) -> Self {
        match expiry {
            Some(expiry) => Self::ExpiresAt(expiry),
            None => Self::Unbounded,
        }
    }
}

impl CredentialLifetime {
    fn can_reuse(self, now: WallTime, margin: Duration) -> bool {
        match self {
            Self::Unbounded => true,
            Self::ExpiresAt(expiry) => now.saturating_add(margin) < expiry,
            Self::ReadAgainAt(deadline) => now < deadline,
        }
    }
}

/// Monitor Object: caches a resolved cloud credential until `margin` before its expiry on the
/// injected [`WallClock`], serializing concurrent refreshes under an async mutex (Pass L §3.5).
pub(crate) struct Refreshing<C> {
    wall: Arc<dyn WallClock>,
    margin: Duration,
    cached: Mutex<Option<(C, CredentialLifetime)>>,
}

impl<C: Clone> Refreshing<C> {
    pub(crate) fn new(wall: Arc<dyn WallClock>, margin: Duration) -> Self {
        Self { wall, margin, cached: Mutex::new(None) }
    }

    pub(crate) async fn get_or_refresh<F, Fut>(&self, fetch: F) -> Result<C>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(C, CredentialLifetime)>>,
    {
        let mut slot = self.cached.lock().await;
        if let Some((cred, lifetime)) = slot.as_ref()
            && lifetime.can_reuse(self.wall.now(), self.margin)
        {
            return Ok(cred.clone());
        }
        match fetch().await {
            Ok((cred, expiry)) => {
                *slot = Some((cred.clone(), expiry));
                Ok(cred)
            }
            Err(error) => {
                if matches!(error.code.kind, Kind::Unavailable(_))
                    && let Some((cred, CredentialLifetime::ExpiresAt(expiry))) = slot.as_ref()
                    && self.wall.now() < *expiry
                {
                    tracing::warn!(code = %error.code.name, "Cloud credential refresh failed; using cached credential");
                    return Ok(cred.clone());
                }
                Err(error)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{future::ready, sync::atomic::{AtomicI64, Ordering}};
    use rtdb_value::error::Anomaly;

    #[derive(Default)]
    struct Clock(AtomicI64);

    impl WallClock for Clock {
        fn now(&self) -> WallTime {
            WallTime::from_micros(self.0.load(Ordering::Relaxed))
        }
    }

    #[tokio::test]
    async fn only_transient_refresh_failure_can_use_a_still_live_credential() {
        let clock = Arc::new(Clock::default());
        let cache = Refreshing::new(clock.clone(), Duration::from_secs(60));
        let expires_at = WallTime::from_secs(120).unwrap();
        let unavailable = crate::errors::AWS_CREDENTIALS;
        let invalid = crate::errors::TOKEN_FILE;
        let failure = |code| ready(Err(Anomaly::from_code(code, "failed to refresh")));
        assert_eq!(cache.get_or_refresh(|| ready(Ok(("first", CredentialLifetime::ExpiresAt(expires_at))))).await.unwrap(), "first");

        clock.0.store(70_000_000, Ordering::Relaxed);
        assert_eq!(cache.get_or_refresh(|| failure(unavailable)).await.unwrap(), "first");
        assert_eq!(cache.get_or_refresh(|| failure(invalid)).await.unwrap_err().code, invalid);

        assert_eq!(cache.get_or_refresh(|| {
            clock.0.store(expires_at.as_micros(), Ordering::Relaxed);
            failure(unavailable)
        }).await.unwrap_err().code, unavailable);
    }
}
