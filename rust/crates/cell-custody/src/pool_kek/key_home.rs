//! The adapter from Control's pool KEK requests to the key home that this node seals its segments with.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_keys::custody::{LogPoolKeks, PoolRotation};
use rtdb_register_schema::pool_kek::{PoolKekAnswer, PoolKekRequest, PoolKeks};
use rtdb_register_schema::register::Pool;
use rtdb_value::error::Result;

/// Control may inspect and advance a generation. It cannot open, list or retire keys.
#[async_trait]
pub trait PoolKeyGenerations: Send + Sync {
    async fn newest(&self, pool: &str) -> Result<u32>;
    async fn rotate(&self, pool: &str, from: u32) -> Result<PoolRotation>;
}

#[async_trait]
impl PoolKeyGenerations for Arc<LogPoolKeks> {
    async fn newest(&self, pool: &str) -> Result<u32> { LogPoolKeks::newest(self, pool).await }
    async fn rotate(&self, pool: &str, from: u32) -> Result<PoolRotation> { LogPoolKeks::rotate(self, pool, from).await }
}

pub struct KeyHomePoolKeks<G>(pub G);

#[async_trait]
impl<G: PoolKeyGenerations> PoolKeks for KeyHomePoolKeks<G> {
    async fn answer(&self, pool: &Pool, request: PoolKekRequest) -> Result<PoolKekAnswer> {
        match request {
            PoolKekRequest::Newest => {
                let generation = self.0.newest(pool.as_str()).await?;
                Ok(PoolKekAnswer::Newest { generation })
            }
            PoolKekRequest::Replace { from } => match self.0.rotate(pool.as_str(), from).await? {
                PoolRotation::Replaced { by } => Ok(PoolKekAnswer::Replaced { by }),
                PoolRotation::Other { newest } => Ok(PoolKekAnswer::Other { newest }),
            },
        }
    }
}
