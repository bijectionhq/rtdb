//! A length that came from outside, before it is used.
//!
//! A client, another node, the object store or a file states how many bytes or items follow. Such a number is not a size
//! yet. Where the bytes are there, [`Stated::items`] gives it as one only up to what they can hold. Where they are still to
//! come, [`Stated::arriving`] refuses more than the caller grants, and [`Arriving`] tells the room of the next read: it
//! grows with the bytes that arrived, so a number alone takes no memory. `verification/verus/stated_length` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most room that is made for a stream before any of its bytes arrived.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FIRST_ROOM: usize = 64 * 1024;

/// Why a stated length is no size.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Overstated {
    /// It is more than is there.
    Beyond,
    /// It is more than the caller grants.
    Ungranted,
}

/// A number of bytes or items, as it was stated.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stated {
    length: u64,
}

/// The stated bytes of a stream, of which some have been asked for.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Arriving {
    stated: usize,
    held: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Stated {
    pub closed spec fn length(self) -> u64 { self.length }
}

impl Arriving {
    pub closed spec fn stated(self) -> usize { self.stated }

    /// The bytes that a read was asked for.
    pub closed spec fn held(self) -> usize { self.held }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Stated {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.length() == length))]
    pub fn new(length: u64) -> Self { Self { length } }

    /// The number of items, where the `there` bytes hold them all and each has at least `least` bytes, and at least one. A
    /// length in bytes counts items of one byte.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(count) ==> count == self.length() && count * least <= there && count <= there,
        out matches Err(why) ==> why is Beyond && self.length() * (if least == 0 { 1 } else { least as int }) > there,
    ))]
    pub fn items(self, there: usize, least: usize) -> Result<usize, Overstated> {
        let least_bytes = if least == 0 { 1 } else { least };
        let most = there / least_bytes;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (all, each, fit, count) = (there as int, least_bytes as int, most as int, self.length as int);
            assert(fit * each <= all < fit * each + each) by (nonlinear_arith) requires fit == all / each, 0 < each, 0 <= all;
            if count <= fit {
                assert(count * each <= fit * each) by (nonlinear_arith) requires 0 <= count <= fit, 0 < each;
                assert(count <= count * each) by (nonlinear_arith) requires 0 <= count, 1 <= each;
                if least == 0 { assert(count * 0 == 0); }
            } else {
                assert(count * each >= fit * each + each) by (nonlinear_arith) requires count >= fit + 1, 0 < each;
            }
        }
        if self.length > most as u64 { return Err(Overstated::Beyond); }
        Ok(self.length as usize)
    }

    /// The bytes of a stream that states this length, of which the caller grants `grant`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(bytes) ==> bytes.stated() == self.length() && bytes.stated() <= grant && bytes.held() == 0,
        out matches Err(why) ==> why is Ungranted && self.length() > grant,
    ))]
    pub fn arriving(self, grant: usize) -> Result<Arriving, Overstated> {
        if self.length > grant as u64 { return Err(Overstated::Ungranted); }
        Ok(Arriving { stated: self.length as usize, held: 0 })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Arriving {
    /// Where the next read puts its bytes, once every read before it was filled. `None` where all that was stated is there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).stated() == old(self).stated(),
        out is None <==> old(self).held() >= old(self).stated(),
        out is None ==> final(self).held() == old(self).held(),
        out matches Some(next) ==> {
            &&& next.start == old(self).held() && next.end == final(self).held()
            &&& next.start < next.end <= old(self).stated()
            &&& next.end - next.start <= FIRST_ROOM || next.end - next.start <= next.start
        },
    ))]
    pub fn step(&mut self) -> Option<Range<usize>> {
        if self.held >= self.stated { return None; }
        let start = self.held;
        let left = self.stated - start;
        let room = if start < FIRST_ROOM { FIRST_ROOM } else { start };
        self.held = start + if room < left { room } else { left };
        Some(start..self.held)
    }
}

#[test]
fn a_count_is_a_size_only_where_each_item_has_its_bytes() {
    assert_eq!((Stated::new(4).items(4, 1), Stated::new(5).items(4, 1)), (Ok(4), Err(Overstated::Beyond)));
    assert_eq!((Stated::new(3).items(99, 33), Stated::new(4).items(131, 33)), (Ok(3), Err(Overstated::Beyond)));
    assert_eq!((Stated::new(4).items(4, 0), Stated::new(u64::MAX).items(4, 0)), (Ok(4), Err(Overstated::Beyond)));
}

#[test]
fn room_is_made_as_the_bytes_arrive() {
    let steps = |stated: u64| {
        let mut arriving = Stated::new(stated).arriving(1 << 30).unwrap();
        std::iter::from_fn(move || arriving.step()).collect::<Vec<_>>()
    };
    assert_eq!(steps(0), []);
    assert_eq!(steps(9), [0..9]);
    assert_eq!(steps(200_000), [0..65_536, 65_536..131_072, 131_072..200_000]);
    assert!(Stated::new((1 << 30) + 1).arriving(1 << 30).is_err());
}
