//! Clock conversions and bounds shared by cell records and their consumers.

use std::time::Duration;

use rtdb_store::register::Millis;

pub const RETRY_FOR: Duration = Duration::from_secs(24 * 3600);
pub const ACT_TIMEOUT: Duration = Duration::from_secs(120);

pub fn wall_millis(wall: &dyn rtdb_effects::WallClock) -> i64 {
    wall.now().as_millis().max(0)
}

pub fn millis(duration: Duration) -> Millis {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}
