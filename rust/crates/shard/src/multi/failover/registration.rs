use std::{sync::Arc, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::error::Result;

use crate::port::ShardPort;
use super::{ShardReader, ShardReads, not_running};

/// A follower's or a feed's registration with home (SHARD-v2 §3), opened through a [`ShardPort`], so that it reaches
/// a home on another pool node wherever the port does. While it lives, home writes the backstop Mark whenever some grant
/// is unaccounted for, which a reader that sees only logs cannot otherwise advance past. It renews itself every third
/// of the lease home answers (one small call that appends nothing); a renewal that fails is tried again at the next, and
/// the lease lapsing at home is what ends it: when the handle drops, or the node cannot reach home, home stops writing.
#[derive(Debug)]
pub struct HomeRegistration {
    renewing: tokio::task::JoinHandle<()>,
}

impl HomeRegistration {
    /// Registers through `port` now, then renews in the background.
    pub async fn open(port: Arc<dyn ShardPort>) -> Result<Self> {
        let first = port.register(None).await?;
        let period = (first.ttl / 3).clamp(Duration::from_millis(1), Duration::from_secs(3600));
        let renewing = tokio::spawn(async move {
            let mut held = first.id;
            loop {
                tokio::time::sleep(period).await;
                match port.register(Some(held)).await {
                    Ok(renewed) => held = renewed.id,
                    Err(error) => tracing::debug!(%error, "A registration with home was not renewed"),
                }
            }
        });
        Ok(Self { renewing })
    }
}

impl Drop for HomeRegistration {
    fn drop(&mut self) { self.renewing.abort(); }
}

impl ShardReads {
    /// Registers the feed or follower reading through these readers with home (SHARD-v2 §3), through the port of a
    /// writer running here: home writes its backstop Mark while the registration lives. Refused Busy
    /// ([`SHARD_INCOMPLETE`](super::SHARD_INCOMPLETE)) where no writer runs here to reach home through.
    pub async fn attach(&self) -> Result<HomeRegistration> {
        let reader = self.readers.values().next().ok_or_else(|| not_running(ShardId::HOME))?;
        reader.attach().await
    }
}

impl ShardReader {
    /// Registers a follower or a feed that reads through this reader with home (SHARD-v2 §3), through the port the
    /// shard writer reaches home by, and keeps the registration alive until the handle drops.
    pub async fn attach(&self) -> Result<HomeRegistration> { HomeRegistration::open(Arc::clone(&self.port)).await }
}
