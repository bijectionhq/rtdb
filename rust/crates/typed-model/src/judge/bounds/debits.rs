#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_client_declares_each_rise_and_an_engine_write_is_never_refused() {
        assert_eq!(rule(-1, true, false), Some(false));
        assert_eq!(rule(1, true, true), Some(true));
        assert_eq!(rule(1, true, false), None);
        assert_eq!(rule(1, false, false), Some(false));
    }
}
