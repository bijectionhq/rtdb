//! What an allocation is funded with: a sum of byte counts that is refused once it exceeds addressable memory.
//!
//! A sum that went over stays over, so the caller asks once at the end. The Verus area `byte_sum` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub struct ByteSum {
    bytes: Option<usize>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn addressable(total: nat) -> Option<usize> {
    if total <= usize::MAX { Some(total as usize) } else { None }
}

impl ByteSum {
    /// This sum was computed for exactly `total` bytes.
    pub closed spec fn stands_for(self, total: nat) -> bool { self.bytes == addressable(total) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ByteSum {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands_for(bytes as nat)))]
    pub fn of(bytes: usize) -> Self { Self { bytes: Some(bytes) } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|total: nat| #[trigger] self.stands_for(total) ==> out.stands_for(total + more as nat),
    ))]
    pub fn plus(self, more: usize) -> Self {
        let bytes = match self.bytes {
            Some(bytes) => bytes.checked_add(more),
            None => None,
        };
        Self { bytes }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|a: nat, b: nat| #[trigger] self.stands_for(a) && #[trigger] other.stands_for(b) ==> out.stands_for(a + b),
    ))]
    pub fn with(self, other: Self) -> Self {
        match other.bytes {
            Some(more) => self.plus(more),
            None => other,
        }
    }

    /// This many of what the sum counts. Nothing at all of an unaddressable size stays refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|total: nat| #[trigger] self.stands_for(total) && count > 0 ==> out.stands_for(total * count as nat),
    ))]
    pub fn times(self, count: usize) -> Self {
        let bytes = match self.bytes {
            Some(bytes) => bytes.checked_mul(count),
            None => None,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|total: nat| #[trigger] self.stands_for(total) && count > 0 implies
                bytes == addressable(total * count as nat) by {
                if total > usize::MAX {
                    assert(total * count as nat >= total) by (nonlinear_arith) requires count > 0;
                }
            }
        }
        Self { bytes }
    }

    /// The bytes to reserve, or `None` where the sum exceeds addressable memory.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|total: nat| #[trigger] self.stands_for(total) ==> out == addressable(total),
    ))]
    pub fn get(self) -> Option<usize> { self.bytes }

    /// The bytes to reserve, or what `refuse` says of a sum that exceeds addressable memory.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(refuse, ()),
        ensures forall|total: nat| #[trigger] self.stands_for(total) ==> match out {
            Ok(bytes) => addressable(total) == Some(bytes),
            Err(refusal) => addressable(total) is None && call_ensures(refuse, (), refusal),
        },
    ))]
    pub fn bytes_or<E, F: FnOnce() -> E>(self, refuse: F) -> Result<usize, E> {
        match self.bytes {
            Some(bytes) => Ok(bytes),
            None => Err(refuse()),
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::ByteSum;

    #[test]
    fn a_sum_is_exact_up_to_addressable_memory_and_refused_from_there_on() {
        assert_eq!(ByteSum::of(3).times(32).plus(1024).with(ByteSum::of(5).times(2)).get(), Some(1130));
        let last = ByteSum::of(usize::MAX - 1).plus(1);
        assert_eq!(last.get(), Some(usize::MAX));
        assert_eq!(last.plus(1).get(), None);
        assert_eq!((last.bytes_or(|| "over"), last.plus(1).bytes_or(|| "over")), (Ok(usize::MAX), Err("over")));
        assert_eq!(last.times(2).plus(0).get(), None);
        assert_eq!(ByteSum::of(1).with(last.plus(1)).with(ByteSum::of(0)).get(), None);
    }
}
