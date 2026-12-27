//! Where the buffers of a slab lie, and which lease still names one.
//!
//! `verification/verus/w30_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who holds a slot: nobody, a client, or the ring.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum State {
    Free,
    Leased,
    InFlight,
}

/// What a lease is worth now.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Verdict {
    Stale,
    InFlight,
    Valid,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a lease is of this slab and of the slot's present checkout.
pub(super) open spec fn current(own: bool, held: u64, asked: u64) -> bool {
    own && held == asked
}

pub(super) open spec fn verdict(own: bool, held: u64, asked: u64, state: State) -> Verdict {
    if !current(own, held, asked) {
        Verdict::Stale
    } else {
        match state {
            State::Free => Verdict::Stale,
            State::InFlight => Verdict::InFlight,
            State::Leased => Verdict::Valid,
        }
    }
}

/// Where the buffer of a slot begins.
pub(super) open spec fn begins(base: int, index: int, stride: int) -> int {
    base + index * stride
}

} // verus!

/// The distance between two buffers: the size rounded up to whole pages. A slab without a buffer, or without a byte, has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count == 0 || size == 0 || page == 0 {
        None
    } else if size % page == 0 {
        Some(size)
    } else if size + (page - size % page) <= usize::MAX {
        Some((size + (page - size % page)) as usize)
    } else {
        None
    },
))]
pub(super) fn stride_of(count: u32, size: usize, page: usize) -> Option<usize> {
    if count == 0 || size == 0 || page == 0 {
        return None;
    }
    let over = size % page;
    if over == 0 { Some(size) } else { size.checked_add(page - over) }
}

/// The bytes that hold every buffer wherever the allocation begins: up to a page less one is lost to alignment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if page > 0 && stride * count + (page - 1) <= usize::MAX {
        Some((stride * count + (page - 1)) as usize)
    } else {
        None
    },
))]
pub(super) fn storage_bytes(stride: usize, count: usize, page: usize) -> Option<usize> {
    if page == 0 {
        return None;
    }
    match stride.checked_mul(count) {
        Some(bytes) => bytes.checked_add(page - 1),
        None => None,
    }
}

/// The generation of the next checkout. It never comes round again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if generation < u64::MAX { Some((generation + 1) as u64) } else { None },
))]
pub(super) fn next_generation(generation: u64) -> Option<u64> {
    if generation < u64::MAX { Some(generation + 1) } else { None }
}

/// Whether a slot that comes back can be leased again. One without a next generation retires.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> generation < u64::MAX))]
pub(super) fn is_reusable(generation: u64) -> bool {
    generation < u64::MAX
}

/// Only the slab that issued a lease honours it, for the checkout that it names, and not while the ring holds the buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verdict(own, held, asked, state)))]
pub(super) fn judge(own: bool, held: u64, asked: u64, state: State) -> Verdict {
    if !own || held != asked {
        return Verdict::Stale;
    }
    match state {
        State::Free => Verdict::Stale,
        State::InFlight => Verdict::InFlight,
        State::Leased => Verdict::Valid,
    }
}

/// Whether a completion gives the buffer back to its client: only for the checkout that began the transfer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> current(own, held, asked) && state is InFlight))]
pub(super) fn gives_back(own: bool, held: u64, asked: u64, state: State) -> bool {
    own && held == asked && matches!(state, State::InFlight)
}

/// The bytes of a slot's buffer in the storage, without the slack behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if begins(base as int, index as int, stride as int) + size <= usize::MAX {
        Some((
            begins(base as int, index as int, stride as int) as usize,
            (begins(base as int, index as int, stride as int) + size) as usize,
        ))
    } else {
        None
    },
))]
pub(super) fn region(base: usize, index: usize, stride: usize, size: usize) -> Option<(usize, usize)> {
    let span = match index.checked_mul(stride) {
        Some(span) => span,
        None => return None,
    };
    let start = match base.checked_add(span) {
        Some(start) => start,
        None => return None,
    };
    match start.checked_add(size) {
        Some(end) => Some((start, end)),
        None => None,
    }
}

/// Where a transfer ends in its buffer. One that would leave the buffer has no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if offset + len <= size { Some((offset + len) as usize) } else { None },
))]
pub(super) fn transfer_end(offset: usize, len: usize, size: usize) -> Option<usize> {
    match offset.checked_add(len) {
        Some(end) => if end <= size { Some(end) } else { None },
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const PAGE: usize = 4096;

    #[test]
    fn a_stride_is_whole_pages_as_the_library_rounds_them() {
        for size in [1, PAGE - 1, PAGE, PAGE + 1, usize::MAX - PAGE, usize::MAX] {
            assert_eq!(stride_of(1, size, PAGE), size.checked_next_multiple_of(PAGE));
        }
        assert_eq!(stride_of(0, PAGE, PAGE), None);
        assert_eq!(stride_of(1, 0, PAGE), None);
        assert_eq!(storage_bytes(PAGE, 2, PAGE), Some(3 * PAGE - 1));
        assert_eq!(storage_bytes(usize::MAX, 2, PAGE), None);
    }

    #[test]
    fn a_lease_is_worth_something_only_in_its_own_checkout() {
        assert_eq!(judge(true, 1, 1, State::Leased), Verdict::Valid);
        assert_eq!(judge(true, 1, 1, State::InFlight), Verdict::InFlight);
        assert_eq!(judge(true, 1, 1, State::Free), Verdict::Stale);
        assert_eq!(judge(true, 2, 1, State::InFlight), Verdict::Stale);
        assert_eq!(judge(false, 1, 1, State::Leased), Verdict::Stale);
        assert!(gives_back(true, 1, 1, State::InFlight));
        assert!(!gives_back(true, 2, 1, State::InFlight));
        assert!(!gives_back(true, 1, 1, State::Leased));
    }

    #[test]
    fn a_spent_generation_retires_its_slot() {
        assert_eq!(next_generation(0), Some(1));
        assert_eq!(next_generation(u64::MAX), None);
        assert!(!is_reusable(u64::MAX));
        assert!(is_reusable(u64::MAX - 1));
    }

    #[test]
    fn a_transfer_stays_in_its_buffer() {
        assert_eq!(region(7, 2, 10, 5), Some((27, 32)));
        assert_eq!(region(1, usize::MAX, 1, 0), None);
        assert_eq!(transfer_end(3, 5, 8), Some(8));
        assert_eq!(transfer_end(4, 5, 8), None);
        assert_eq!(transfer_end(usize::MAX, 1, usize::MAX), None);
    }
}
