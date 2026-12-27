//! The time that a domain's removal job is judged on, from the keepers of its pool.

use rtdb_log::{KeeperTime, PoolLog};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

/// The keepers' time witness the removal job judges its windows and projection by (SHARD-v2 §5.1 K11, X20): a database's
/// bounded witnessed interval, read through the pool's log, never this node's wall clock.
pub struct KeeperErasureTime {
    pool: PoolLog,
    witnesses: std::sync::Mutex<std::collections::BTreeMap<Uuid, KeeperTime>>,
}

impl KeeperErasureTime {
    pub fn over(pool: PoolLog) -> Self { Self { pool, witnesses: std::sync::Mutex::default() } }
}

#[async_trait::async_trait]
impl rtdb_maintenance::jobs::ErasureTime for KeeperErasureTime {
    async fn witnessed_lower(&self, db: Uuid) -> Option<Timestamp> {
        let witness = self.witnesses.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(db).or_insert_with(|| KeeperTime::new(&self.pool.database(db))).clone();
        match witness.witness().await {
            Ok(witnessed) => Some(witnessed.lower()),
            Err(error) => {
                tracing::debug!(database = %db, code = %error.code.name, "No keeper witness for the physical removal; it judges nothing this pass");
                None
            }
        }
    }
}
