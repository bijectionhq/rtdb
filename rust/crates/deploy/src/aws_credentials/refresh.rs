use std::{future::Future, sync::Arc, time::Duration};

use rtdb_effects::{WallClock, WallTime};
use rtdb_value::error::Result;
use tokio::sync::Mutex;

/// Monitor Object: caches a resolved cloud credential until `margin` before its expiry on the
/// injected [`WallClock`], serializing concurrent refreshes under an async mutex (Pass L §3.5).
pub(crate) struct Refreshing<C> {
    wall: Arc<dyn WallClock>,
    margin: Duration,
    cached: Mutex<Option<(C, Option<WallTime>)>>,
}

impl<C: Clone> Refreshing<C> {
    pub(crate) fn new(wall: Arc<dyn WallClock>, margin: Duration) -> Self {
        Self { wall, margin, cached: Mutex::new(None) }
    }

    pub(crate) async fn get_or_refresh<F, Fut>(&self, fetch: F) -> Result<C>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(C, Option<WallTime>)>>,
    {
        let mut slot = self.cached.lock().await;
        let fresh_until = self.wall.now().saturating_add(self.margin);
        if let Some((cred, expiry)) = slot.as_ref()
            && expiry.is_none_or(|exp| exp > fresh_until)
        {
            return Ok(cred.clone());
        }
        let (cred, expiry) = fetch().await?;
        *slot = Some((cred.clone(), expiry));
        Ok(cred)
    }
}
