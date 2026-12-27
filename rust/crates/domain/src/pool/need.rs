//! What still needs a pool that is asked to retire, carried in the context of its refusal.

use serde::{Deserialize, Serialize};

use rtdb_value::error::Anomaly;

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

impl PoolNeed {
    /// `refusal`, carrying this need.
    pub fn on(self, refusal: Anomaly) -> Anomaly {
        match pool_need_step::context_entry(POOL_NEED, serde_json::to_value(self)) {
            Some((key, value)) => refusal.with_context(key, value),
            None => refusal,
        }
    }

    /// The need that `refusal` carries.
    pub fn of(refusal: &Anomaly) -> Option<Self> {
        pool_need_step::decoded(refusal.context.get(POOL_NEED).map(Self::deserialize))
    }

    /// The same refusal for a caller that may not learn which database needs the pool.
    pub fn without_database(refusal: Anomaly) -> Anomaly {
        let fields = Self::of(&refusal).map(|need| (need.work, need.database, need.next_at_micros, need.draining));
        match pool_need_step::redacted(fields) {
            Some((work, database, next_at_micros, draining)) => {
                Self { work, database, next_at_micros, draining }.on(refusal)
            }
            None => refusal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{ConflictKind, Kind};

    #[test]
    fn a_pool_need_crosses_between_control_processes_and_loses_only_its_database() {
        let refusal = Anomaly::from_code(Kind::Conflict(ConflictKind::PoolNotEmpty).code(), "refused");
        assert_eq!(PoolNeed::of(&refusal), None);
        assert_eq!(PoolNeed::without_database(refusal.clone()), refusal);
        for work in [PoolWork::Route, PoolWork::Attach, PoolWork::Timer, PoolWork::Segments] {
            let need = PoolNeed { work, database: Some([7; 16]), next_at_micros: Some(9), draining: true };
            let sent = serde_json::to_vec(&need.on(refusal.clone())).unwrap();
            let received: Anomaly = serde_json::from_slice(&sent).unwrap();
            assert_eq!(PoolNeed::of(&received), Some(need));
            assert_eq!(PoolNeed::of(&PoolNeed::without_database(received)), Some(PoolNeed { database: None, ..need }));
        }
    }
}
