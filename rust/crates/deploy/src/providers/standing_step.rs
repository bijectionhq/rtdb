//! Where a certificate that nobody renews stands, and when that changes next.
//!
//! All instants are microseconds since the Unix epoch. Verus area `fixed_certificate`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Phase {
    Serving,
    /// The holdings are handed off.
    Expiring,
    Expired,
}

/// The hand-off starts `lead` before the certificate ends, and not before it begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if not_after - lead >= not_before { not_after - lead } else { not_before as int },
))]
pub(super) fn hand_off_at(not_before: i64, not_after: i64, lead: u64) -> i64 {
    let led = not_after as i128 - lead as i128;
    if led >= not_before as i128 { led as i64 } else { not_before }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Expired <==> now >= not_after,
    out is Expiring <==> hand_off <= now < not_after,
))]
pub(super) fn phase(now: i64, hand_off: i64, not_after: i64) -> Phase {
    if now >= not_after { Phase::Expired } else if now >= hand_off { Phase::Expiring } else { Phase::Serving }
}

/// When to look again: at the next change of the phase, and `None` once the certificate has ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None ==> now >= not_after,
    out matches Some(next) ==> now < next && (next == hand_off || (next == not_after && hand_off <= now)),
))]
pub(super) fn next_change(now: i64, hand_off: i64, not_after: i64) -> Option<i64> {
    if now < hand_off { Some(hand_off) } else if now < not_after { Some(not_after) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_certificate_is_handed_off_before_it_ends() {
        let hand_off = hand_off_at(0, 100, 30);
        assert_eq!(hand_off, 70);
        assert_eq!(hand_off_at(90, 100, 30), 90);
        for (now, reached, next) in [
            (69, Phase::Serving, Some(70)), (70, Phase::Expiring, Some(100)), (99, Phase::Expiring, Some(100)), (100, Phase::Expired, None),
        ] {
            assert_eq!((phase(now, hand_off, 100), next_change(now, hand_off, 100)), (reached, next), "{now}");
        }
    }
}
