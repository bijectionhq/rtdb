//! The wall reading of a host at which the time may have reached the end of a certificate.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `end` less how far a host may be behind, where the clock can show that reading.
pub open spec fn cutoff(end: i64, behind: u64) -> Option<i64> {
    if end - behind >= i64::MIN { Some((end - behind) as i64) } else { None }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cutoff(end, behind)))]
pub(super) fn earlier(end: i64, behind: u64) -> Option<i64> {
    let at = end as i128 - behind as i128;
    if at >= i64::MIN as i128 { Some(at as i64) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_reading_before_the_first_one_does_not_exist() {
        assert_eq!(earlier(0, 5), Some(-5));
        assert_eq!(earlier(i64::MIN + 5, 5), Some(i64::MIN));
        assert_eq!(earlier(i64::MIN + 4, 5), None);
        assert_eq!(earlier(i64::MAX, u64::MAX), Some(i64::MIN));
        assert_eq!(earlier(0, u64::MAX), None);
    }
}
