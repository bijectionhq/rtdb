//! The session's view of a caller and of time: who is asking, what database access they hold, and the clock that judges their credentials.

use async_trait::async_trait;
use rtdb_value::{error::Result, timestamp::Timestamp};

pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
    /// Supplies an exact query-clock reading; the default lifts the durable microsecond clock.
    fn query_instant(&self) -> rtdb_value::instant_text::Instant { self.now().into() }
    /// Microseconds on a clock that never steps back, counted from an arbitrary origin in this process.
    /// Read leases and the collector's wait measure durations on it, so they assume a bounded rate drift between nodes rather than synchronized clocks.
    fn monotonic_micros(&self) -> i64 { process_monotonic_micros() }
}

pub fn process_monotonic_micros() -> i64 {
    static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    i64::try_from(ORIGIN.get_or_init(std::time::Instant::now).elapsed().as_micros()).unwrap_or(i64::MAX)
}
impl Clock for &dyn rtdb_budget::runtime::HostClock {
    fn now(&self) -> Timestamp {
        Timestamp(chrono::DateTime::<chrono::Utc>::from(self.wall_now()).timestamp_micros())
    }

    fn query_instant(&self) -> rtdb_value::instant_text::Instant {
        let now = chrono::DateTime::<chrono::Utc>::from(self.wall_now());
        rtdb_value::instant_text::Instant::new(now.timestamp(), now.timestamp_subsec_nanos()).expect("system clock has normalized nanoseconds")
    }
}

pub struct SystemClock;
impl Clock for SystemClock {
    fn now(&self) -> Timestamp { Timestamp(chrono::Utc::now().timestamp_micros()) }
    fn query_instant(&self) -> rtdb_value::instant_text::Instant {
        let now = chrono::Utc::now();
        rtdb_value::instant_text::Instant::new(now.timestamp(), now.timestamp_subsec_nanos()).expect("system clock has normalized nanoseconds")
    }
}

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
