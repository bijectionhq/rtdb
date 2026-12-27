//! Synchronous byte storage that a row lookup reuses.

use std::cell::Cell;

#[path = "scratch_w44_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scratch_w44_step;

const MAX_RETAINED: usize = 128 * 1024;

thread_local! {
    static BYTES: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

// Take the buffer out so a nested lookup gets independent storage. A panic
// drops the active buffer, and a call during TLS teardown uses a local one.
pub(crate) fn with_bytes<R>(use_bytes: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    let mut bytes = BYTES.try_with(Cell::take).unwrap_or_default();
    let result = use_bytes(&mut bytes);
    if scratch_w44_step::retain_buffer(bytes.capacity(), MAX_RETAINED) {
        bytes.clear();
        let _ = BYTES.try_with(|slot| slot.set(bytes));
    }
    result
}

#[test]
fn reuse_clears_errors_and_releases_spikes() {
    let failed = with_bytes(|bytes| {
        bytes.extend_from_slice(b"partial");
        Err::<(), _>(())
    });
    assert!(failed.is_err());
    with_bytes(|bytes| {
        assert!(bytes.is_empty());
        assert!(bytes.capacity() >= 7);
        bytes.reserve(MAX_RETAINED + 1);
    });
    with_bytes(|bytes| assert_eq!(bytes.capacity(), 0));
}
