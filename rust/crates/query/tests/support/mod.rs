use std::{future::Future, time::{Duration, Instant}};

#[track_caller]
pub fn assert_spill_released(retained: impl Fn() -> u64) -> impl Future<Output = ()> {
    let caller = std::panic::Location::caller();
    async move {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let bytes = retained();
            if bytes == 0 { return; }
            assert!(Instant::now() < deadline, "{caller}: spill files still hold {bytes} bytes");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}
