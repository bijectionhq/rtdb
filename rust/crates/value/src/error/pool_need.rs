use serde::{Deserialize, Serialize};

use super::Anomaly;

#[path = "pool_need_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_need_step;

const POOL_NEED: &str = "pool-need";

/// The kinds of work that only a node of a pool does. While one is left the pool cannot retire.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PoolWork {
    /// The route of a database names the pool.
    Route,
    /// The attach of a fork that was prepared in the pool is open.
    Attach,
    /// A timer is armed in the pool.
    Timer,
    /// A database that left the pool still has segments on its keepers.
    Segments,
}

/// The first work that was found left in a pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolNeed {
    pub work: PoolWork,
    /// The database that the work is for. Only a caller that may list the databases of the cell is told.
    pub database: Option<[u8; 16]>,
    /// When the timer that was found fires next, in microseconds of the epoch.
    pub next_at_micros: Option<i64>,
    /// Whether the pool drains. It then takes nothing new and never opens again.
    pub draining: bool,
}

impl Anomaly {
    pub fn with_pool_need(self, need: PoolNeed) -> Self {
        match pool_need_step::context_entry(POOL_NEED, serde_json::to_value(need)) {
            Some((key, value)) => self.with_context(key, value),
            None => self,
        }
    }

    pub fn pool_need(&self) -> Option<PoolNeed> {
        pool_need_step::decoded(self.context.get(POOL_NEED).map(PoolNeed::deserialize))
    }

    /// The same refusal for a caller that may not learn which database needs the pool.
    pub fn without_pool_database(self) -> Self {
        let fields = self.pool_need().map(|need| (need.work, need.database, need.next_at_micros, need.draining));
        match pool_need_step::redacted(fields) {
            Some((work, database, next_at_micros, draining)) => {
                self.with_pool_need(PoolNeed { work, database, next_at_micros, draining })
            }
            None => self,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{ConflictKind, Kind};

    #[test]
    fn a_pool_need_crosses_between_control_processes_and_loses_only_its_database() {
        let refusal = Anomaly::from_code(Kind::Conflict(ConflictKind::PoolNotEmpty).code(), "refused");
        assert_eq!(refusal.pool_need(), None);
        assert_eq!(refusal.clone().without_pool_database(), refusal);
        for work in [PoolWork::Route, PoolWork::Attach, PoolWork::Timer, PoolWork::Segments] {
            let need = PoolNeed { work, database: Some([7; 16]), next_at_micros: Some(9), draining: true };
            let sent = serde_json::to_vec(&refusal.clone().with_pool_need(need)).unwrap();
            let received: Anomaly = serde_json::from_slice(&sent).unwrap();
            assert_eq!(received.pool_need(), Some(need));
            assert_eq!(received.without_pool_database().pool_need(), Some(PoolNeed { database: None, ..need }));
        }
    }
}
