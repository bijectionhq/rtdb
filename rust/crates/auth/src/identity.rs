//! The session's view of a caller: who is asking and what database access they hold.

use async_trait::async_trait;
use rtdb_value::{error::Result, timestamp::Timestamp};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatabaseAccess { Read, Write }

#[async_trait]
pub trait SessionIdentity: Send + Sync {
    fn user(&self) -> Option<&str>;
    async fn revalidate(&self, now: Timestamp) -> Result<()>;
    fn authorize_database(&self, database: &str, access: DatabaseAccess) -> Result<()>;
    /// Whether another party may re-establish this identity from its name alone: true of a password or trusted principal, false of one whose tokens must keep being revalidated.
    fn delegable(&self) -> bool { false }
}
