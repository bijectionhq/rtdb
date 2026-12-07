#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == current || observed as int + 1 == current as int),
))]
pub fn supported_codec(current: u64, observed: u64) -> bool {
    observed == current || (observed < current && current - observed == 1)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn supported_codec_window_accepts_current_and_previous_versions() {
        assert!(supported_codec(2, 1));
        assert!(supported_codec(2, 2));
        assert!(!supported_codec(2, 0));
        assert!(!supported_codec(2, 3));
        assert!(supported_codec(0, 0));
        assert!(!supported_codec(0, u64::MAX));
    }
}
