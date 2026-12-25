//! Whether the removal of closed units ends in time, by what a scan found and what it could not read. Verus area
//! `removal_standing`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A file that must be rewritten: the bytes that this reads, and the legal deadline in microseconds.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) struct Owed {
    pub(crate) bytes: u64,
    pub(crate) erase_by: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of the first `n` files.
pub(crate) open spec fn total(order: Seq<Owed>, n: int) -> int
    decreases n,
{
    if n <= 0 { 0 } else { total(order, n - 1) + order[n - 1].bytes }
}

pub(crate) open spec fn pace_of(rate: u64) -> int { if rate == 0 { 1 } else { rate as int } }

/// When the rewrite of file `i` ends, if the files are rewritten one after the other from `now` on.
pub(crate) open spec fn ends(order: Seq<Owed>, now: i64, rate: u64, i: int) -> int {
    now + total(order, i + 1) * 1_000_000 / pace_of(rate)
}

/// File `i` ends too late, or the bytes up to it are more than any time could take.
pub(crate) open spec fn late(order: Seq<Owed>, now: i64, rate: u64, i: int) -> bool {
    ends(order, now, rate, i) > order[i].erase_by || total(order, i + 1) * 1_000_000 > u128::MAX
}

}

/// Whether every file of `order` is rewritten by its own deadline, at `rate` bytes a second and in this order. A file waits
/// for the bytes of all files before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> forall|i: int| 0 <= i < order@.len() ==> #[trigger] ends(order@, now, rate, i) <= order@[i].erase_by,
        !out ==> exists|i: int| 0 <= i < order@.len() && #[trigger] late(order@, now, rate, i),
))]
pub(crate) fn all_in_time(order: &[Owed], now: i64, rate: u64) -> bool {
    let pace: u128 = if rate == 0 { 1 } else { rate as u128 };
    let mut bytes: u128 = 0;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= order@.len(), pace == pace_of(rate), pace > 0,
            bytes == total(order@, at as int), bytes <= at * 0x1_0000_0000_0000_0000,
            forall|i: int| 0 <= i < at ==> #[trigger] ends(order@, now, rate, i) <= order@[i].erase_by,
        decreases order@.len() - at,
    ))]
    while at < order.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(total(order@, at + 1) == total(order@, at as int) + order@[at as int].bytes); }
        bytes += order[at].bytes as u128;
        let scaled = match bytes.checked_mul(1_000_000) {
            Some(scaled) => scaled,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(late(order@, now, rate, at as int)); }
                return false;
            }
        };
        let micros = scaled / pace;
        if micros > u64::MAX as u128 || now as i128 + micros as i128 > order[at].erase_by as i128 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(ends(order@, now, rate, at as int) == now + micros);
                assert(late(order@, now, rate, at as int));
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(ends(order@, now, rate, at as int) == now + micros); }
        at += 1;
    }
    true
}

/// The rate in bytes for each second of a removal that took `micros` for `removed` bytes, rounded down, so that it is never told
/// as faster than it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out * micros <= removed * 1_000_000,
        micros > 0 && out < u64::MAX ==> removed * 1_000_000 < (out + 1) * micros,
        micros == 0 ==> out == 0,
))]
pub(crate) fn measured_rate(removed: u64, micros: u64) -> u64 {
    if micros == 0 { return 0; }
    let scaled = removed as u128 * 1_000_000;
    let rate = scaled / micros as u128;
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(scaled as int, micros as int);
        vstd::arithmetic::div_mod::lemma_mod_pos_bound(scaled as int, micros as int);
        assert(micros * rate <= scaled < micros * rate + micros);
        assert((rate + 1) * micros == micros * rate + micros) by (nonlinear_arith);
        assert(micros * rate == rate * micros) by (nonlinear_arith);
        if rate > u64::MAX {
            assert(u64::MAX * micros <= rate * micros) by (nonlinear_arith) requires rate > u64::MAX;
        }
    }
    if rate > u64::MAX as u128 { u64::MAX } else { rate as u64 }
}

/// The verdict on a removal whose found files end `in_time` or not. A table that could not be read may owe more, so nothing is
/// said to be in time without it. A removal that is late by what was read is late.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(true) <==> in_time && all_read,
        out == Some(false) <==> !in_time,
))]
pub(crate) fn judged(in_time: bool, all_read: bool) -> Option<bool> {
    if in_time && !all_read { None } else { Some(in_time) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_file_waits_for_the_bytes_before_it() {
        let file = |bytes, erase_by| Owed { bytes, erase_by };
        assert!(all_in_time(&[], 0, 0));
        assert!(all_in_time(&[file(5, 5_000_000), file(5, 10_000_000)], 0, 1));
        assert!(!all_in_time(&[file(5, 5_000_000), file(5, 9_999_999)], 0, 1));
        assert!(!all_in_time(&[file(5, 4_999_999), file(5, 20_000_000)], 0, 1), "a later file in time excuses none");
        assert!(!all_in_time(&[file(u64::MAX, i64::MAX)], i64::MAX, 0));
    }

    #[test]
    fn a_rate_is_rounded_down() {
        assert_eq!((measured_rate(3, 2_000_000), measured_rate(0, 5), measured_rate(u64::MAX, 1)), (1, 0, u64::MAX));
    }

    #[test]
    fn nothing_is_in_time_while_a_table_is_unread() {
        assert_eq!((judged(true, true), judged(true, false)), (Some(true), None));
        assert_eq!((judged(false, true), judged(false, false)), (Some(false), Some(false)));
    }
}
