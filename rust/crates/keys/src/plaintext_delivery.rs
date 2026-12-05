use std::{future::Future, pin::Pin, sync::Arc, time::Instant};

use {rtdb_budget::runtime::HostClock, rtdb_value::error::Result};

/// The authority that still owns plaintext at delivery.
pub trait PlaintextReleaseCheck: Send + Sync {
    fn require_current(&self) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>;
}

/// Holds an admitted read through the next transport handoff.
pub struct ReleasePermit {
    deadline: Instant,
    hold: Arc<dyn Send + Sync>,
    clock: &'static dyn HostClock,
}

impl ReleasePermit {
    pub fn new(deadline: Instant, hold: impl Send + Sync + 'static, clock: &'static dyn HostClock) -> Self {
        Self { deadline, hold: Arc::new(hold), clock }
    }

    pub fn into_parts(self) -> (Instant, Arc<dyn Send + Sync>, &'static dyn HostClock) {
        (self.deadline, self.hold, self.clock)
    }
}

#[cfg(test)]
#[test]
fn the_release_permit_preserves_the_original_deadline_and_retains_its_hold() {
    struct Clock;
    impl HostClock for Clock {
        fn runtime_now(&self) -> Instant { panic!("a permit carries the admitted cutoff") }
        fn steady_now(&self) -> Instant { panic!("a permit carries the admitted cutoff") }
        fn wall_now(&self) -> std::time::SystemTime { panic!("a permit carries the admitted cutoff") }
    }

    let hold = Arc::new(());
    let retained = Arc::downgrade(&hold);
    let deadline = Instant::now();
    let permit = ReleasePermit::new(deadline, hold, &Clock);
    let (observed, held, _) = permit.into_parts();
    assert_eq!(observed, deadline);
    assert!(retained.upgrade().is_some());
    drop(held);
    assert!(retained.upgrade().is_none());
}

pub fn erased_under_view() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::new(
        rtdb_value::error::AnomalyCategory::NotFound,
        "rtdb/erased-under-view",
        "The view requires an erased key generation",
    )
}
