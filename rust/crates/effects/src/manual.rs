//! Wall clocks whose reading a test sets explicitly.

use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};

use bijection_effects::{WallClock, WallTime};

/// A wall clock that always reads the same instant.
pub struct FixedWall(WallTime);

impl FixedWall {
    pub fn at_micros(micros: i64) -> Arc<dyn WallClock> {
        Arc::new(Self(WallTime::from_micros(micros)))
    }
}

impl WallClock for FixedWall {
    fn now(&self) -> WallTime {
        self.0
    }
}

/// A wall clock that reads microseconds from a cell its owner advances.
pub struct SharedWall(Arc<AtomicI64>);

impl SharedWall {
    pub fn over(micros: Arc<AtomicI64>) -> Arc<dyn WallClock> {
        Arc::new(Self(micros))
    }
}

impl WallClock for SharedWall {
    fn now(&self) -> WallTime {
        WallTime::from_micros(self.0.load(Ordering::SeqCst))
    }
}

/// A test clock reading a timestamp supplied by the fixture.
#[cfg(any(test, feature = "test-support"))]
pub struct ClosureWall(Arc<dyn Fn() -> rtdb_value::timestamp::Timestamp + Send + Sync>);

#[cfg(any(test, feature = "test-support"))]
impl ClosureWall {
    pub fn over(clock: Arc<dyn Fn() -> rtdb_value::timestamp::Timestamp + Send + Sync>) -> Arc<dyn WallClock> {
        Arc::new(Self(clock))
    }
}

#[cfg(any(test, feature = "test-support"))]
impl WallClock for ClosureWall {
    fn now(&self) -> WallTime {
        WallTime::from_micros((self.0)().0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_wall_follows_its_cell_and_fixed_wall_does_not_move() {
        let micros = Arc::new(AtomicI64::new(5));
        let shared = SharedWall::over(Arc::clone(&micros));
        let source = Arc::clone(&micros);
        let closure = ClosureWall::over(Arc::new(move || rtdb_value::timestamp::Timestamp(source.load(Ordering::SeqCst))));
        let fixed = FixedWall::at_micros(9);
        micros.store(7, Ordering::SeqCst);
        assert_eq!(shared.now(), WallTime::from_micros(7));
        assert_eq!(closure.now(), shared.now());
        assert_eq!(fixed.now(), WallTime::from_micros(9));
    }
}
