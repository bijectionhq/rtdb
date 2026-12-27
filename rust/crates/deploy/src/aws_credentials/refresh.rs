#[path = "refresh_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refresh_step;

use std::{future::Future, sync::Arc, time::Duration};

use logkeeper_effects::{WallClock, WallTime};
use rtdb_value::error::{Kind, Result};
use tokio::sync::Mutex;

use super::life_step::{self, CredentialLifetime};

impl From<Option<WallTime>> for CredentialLifetime {
    fn from(expiry: Option<WallTime>) -> Self {
        refresh_step::lifetime(expiry.map(|end| end.as_micros()))
    }
}

/// `duration` in microseconds, for the instants of [`super::life_step`].
pub(super) fn micros(duration: Duration) -> u64 { refresh_step::margin_micros(duration.as_micros()) }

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
            && let Some(hit) = refresh_step::cached(cred, *lifetime, self.wall.now().as_micros(), micros(self.margin))
        {
            return Ok(hit.clone());
        }
        match fetch().await {
            Ok((cred, expiry)) => {
                *slot = refresh_step::replacement(cred.clone(), expiry);
                Ok(cred)
            }
            Err(error) => {
                if let Some((cred, lifetime)) = slot.as_ref()
                    && let Some(backup) = refresh_step::fallback(
                        cred, *lifetime, matches!(error.code.kind, Kind::Unavailable(_)), self.wall.now().as_micros(),
                    )
                {
                    tracing::warn!(code = %error.code.name, "Cloud credential refresh failed; using cached credential");
                    return Ok(backup.clone());
                }
                Err(error)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::{AWS_CREDENTIALS, TOKEN_FILE};
    use std::{future::ready, sync::atomic::{AtomicI64, Ordering}};
    use rtdb_value::error::Anomaly;

    #[derive(Default)]
    struct Clock(AtomicI64);

    #[test]
    fn an_oversized_margin_never_wraps() {
        assert_eq!(micros(Duration::from_micros(u64::MAX)), u64::MAX);
        assert_eq!(micros(Duration::MAX), u64::MAX);
    }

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
        let failure = |code| ready(Err(Anomaly::from_code(code, "failed to refresh")));
        assert_eq!(cache.get_or_refresh(|| ready(Ok(("first", CredentialLifetime::ExpiresAt(expires_at.as_micros()))))).await.unwrap(), "first");

        clock.0.store(70_000_000, Ordering::Relaxed);
        assert_eq!(cache.get_or_refresh(|| failure(AWS_CREDENTIALS)).await.unwrap(), "first");
        assert_eq!(cache.get_or_refresh(|| failure(TOKEN_FILE)).await.unwrap_err().code, TOKEN_FILE);

        assert_eq!(cache.get_or_refresh(|| {
            clock.0.store(expires_at.as_micros(), Ordering::Relaxed);
            failure(AWS_CREDENTIALS)
        }).await.unwrap_err().code, AWS_CREDENTIALS);
    }
}
