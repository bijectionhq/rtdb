use std::num::NonZeroU32;
use std::sync::atomic::{AtomicI64, Ordering};

use rtdb_value::instant_text::Instant as QueryInstant;
use rtdb_value::timestamp::Timestamp;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClockReading {
    pub wall: Timestamp,
    pub monotonic_micros: i64,
}

pub struct VirtualClock {
    boot: Instant,
    wall_at_boot: Timestamp,
    rate_ppm: NonZeroU32,
    wall_offset_micros: AtomicI64,
}

impl VirtualClock {
    pub fn new(
        boot: Instant,
        wall_at_boot: Timestamp,
        rate_ppm: NonZeroU32,
        wall_offset_micros: i64,
    ) -> Self {
        Self {
            boot,
            wall_at_boot,
            rate_ppm,
            wall_offset_micros: AtomicI64::new(wall_offset_micros),
        }
    }

    pub fn set_wall_offset(&self, offset_micros: i64) {
        self.wall_offset_micros
            .store(offset_micros, Ordering::Relaxed);
    }

    pub fn sample(&self) -> ClockReading {
        self.sample_at(Instant::now())
    }

    pub fn sample_at(&self, instant: Instant) -> ClockReading {
        let elapsed = self.elapsed_nanos(instant);
        ClockReading {
            wall: Timestamp(self.wall_nanos(elapsed).div_euclid(1_000) as i64),
            monotonic_micros: i64::try_from(elapsed / 1_000).unwrap_or(i64::MAX),
        }
    }

    pub fn query_at(&self, instant: Instant) -> QueryInstant {
        let wall = self.wall_nanos(self.elapsed_nanos(instant));
        QueryInstant::new(
            wall.div_euclid(1_000_000_000) as i64,
            wall.rem_euclid(1_000_000_000) as u32,
        )
        .expect("virtual clock query instant has normalized nanoseconds")
    }

    fn elapsed_nanos(&self, instant: Instant) -> i128 {
        let elapsed = instant.saturating_duration_since(self.boot).as_nanos() as i128;
        elapsed * i128::from(self.rate_ppm.get()) / 1_000_000
    }

    fn wall_nanos(&self, elapsed: i128) -> i128 {
        let offset = self.wall_offset_micros.load(Ordering::Relaxed);
        let wall = (i128::from(self.wall_at_boot.0) + i128::from(offset)) * 1_000 + elapsed;
        wall.clamp(i128::from(i64::MIN) * 1_000, i128::from(i64::MAX) * 1_000)
    }
}
