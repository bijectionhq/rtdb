//! How the drawn score and the load of a member place it among the candidates of a key.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How much of a member is free.
pub(super) enum Room {
    Whole,
    Part,
    /// Nothing, or a load that is no number.
    Full,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The order in which the greater comes first.
pub(super) open spec fn flipped(order: Ordering) -> Ordering {
    match order {
        Ordering::Less => Ordering::Greater,
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => Ordering::Less,
    }
}

/// The first of two orders that tells the members apart.
pub(super) open spec fn leading(first: Ordering, second: Ordering) -> Ordering {
    if first == Ordering::Equal { second } else { first }
}

/// Priority first, then the greater score, then the lesser key.
pub(super) open spec fn placed(priority: Ordering, score: Ordering, key: Ordering) -> Ordering {
    leading(leading(priority, flipped(score)), key)
}

/// The number that a score draws, from 1 to 2^52.
pub(super) open spec fn draw(bits: int) -> int { bits / 4096 + 1 }

}

/// Both node and pool placement read the first eight bytes of a score in network order.
#[allow(clippy::indexing_slicing, reason = "The score has 32 bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == score@[0] * 0x0100_0000_0000_0000 + score@[1] * 0x0001_0000_0000_0000
        + score@[2] * 0x0100_0000_0000 + score@[3] * 0x0001_0000_0000
        + score@[4] * 0x0100_0000 + score@[5] * 0x0001_0000
        + score@[6] * 0x0100 + score@[7],
))]
pub(crate) fn leading_bits(score: &[u8; 32]) -> u64 {
    let high = (score[0] as u64 * 256 + score[1] as u64) * 65536 + (score[2] as u64 * 256 + score[3] as u64);
    let low = (score[4] as u64 * 256 + score[5] as u64) * 65536 + (score[6] as u64 * 256 + score[7] as u64);
    high * 4_294_967_296 + low
}

/// The upper 52 bits of a score, which a float holds exactly.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bits / 4096, out < 0x10_0000_0000_0000u64))]
pub(super) fn sample(bits: u64) -> u64 {
    bits / 4096
}

/// The number that a score draws. It is never 0, whose logarithm is no number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == draw(bits as int), 1 <= out <= 0x10_0000_0000_0000u64))]
pub(super) fn drawn(bits: u64) -> u64 {
    sample(bits) + 1
}

/// One more than the greatest number that a score draws, so that every draw is a share below the whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == draw(u64::MAX as int) + 1))]
pub(super) fn draws() -> u64 {
    0x10_0000_0000_0001
}

/// How much of a member is free, by its load compared with nothing and with the whole. A load that is no number is in
/// neither comparison and leaves no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Full <==> !below_whole,
        out is Whole <==> below_whole && idle,
))]
pub(super) fn room(idle: bool, below_whole: bool) -> Room {
    if !below_whole {
        Room::Full
    } else if idle {
        Room::Whole
    } else {
        Room::Part
    }
}

/// The order in which the greater comes first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == flipped(order)))]
pub(super) fn reversed(order: Ordering) -> Ordering {
    match order {
        Ordering::Less => Ordering::Greater,
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => Ordering::Less,
    }
}

/// Whether an order tells two members apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> order != Ordering::Equal))]
pub(super) fn is_decided(order: Ordering) -> bool {
    match order {
        Ordering::Equal => false,
        Ordering::Less | Ordering::Greater => true,
    }
}

/// The first of two orders that tells the members apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leading(first, second)))]
pub(super) fn first_decided(first: Ordering, second: Ordering) -> Ordering {
    if is_decided(first) { first } else { second }
}

/// Where a member stands beside another: by priority, then the greater score, then the lesser key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placed(priority, score, key)))]
pub(super) fn place(priority: Ordering, score: Ordering, key: Ordering) -> Ordering {
    first_decided(first_decided(priority, reversed(score)), key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_draw_lies_above_nothing_and_below_the_whole() {
        assert_eq!((drawn(0), drawn(4095), drawn(4096)), (1, 1, 2));
        assert_eq!((drawn(u64::MAX), draws()), (1 << 52, (1 << 52) + 1));
    }

    #[test]
    fn a_member_without_a_known_load_has_no_room() {
        let of = |load: f64| room(load <= 0.0, load < 1.0);
        assert!(matches!((of(-1.0), of(0.0), of(0.5)), (Room::Whole, Room::Whole, Room::Part)));
        assert!(matches!((of(1.0), of(2.0), of(f64::NAN)), (Room::Full, Room::Full, Room::Full)));
    }

    #[test]
    fn a_tie_of_priority_goes_to_the_greater_score_and_then_to_the_lesser_key() {
        use Ordering::{Equal, Greater, Less};
        assert_eq!(place(Less, Less, Greater), Less);
        assert_eq!((place(Equal, Greater, Greater), place(Equal, Less, Less)), (Less, Greater));
        assert_eq!((place(Equal, Equal, Less), place(Equal, Equal, Equal)), (Less, Equal));
    }
}
