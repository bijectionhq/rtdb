//! The header, the bounds and the elements of a PostgreSQL float array in its binary form.
//!
//! `verification/verus/w36_c06_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the three words that open a binary array say.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Header {
    /// No dimension follows, and so no element.
    Empty,
    /// The count and the lower bound of one dimension follow.
    OneDimension,
    OtherElement,
    UnknownFlags,
    ManyDimensions,
}

#[cfg(verus_keep_ghost)]
verus! {

/// PostgreSQL writes 1 where an element may be null, and 0 where none is.
pub open spec fn known_flags(flags: i32) -> bool { flags == 0 || flags == 1 }

/// The array has a form that this codec reads.
pub open spec fn is_read(header: Header) -> bool { header is Empty || header is OneDimension }

/// The bound after the last element is a number of the wire.
pub open spec fn ends_on_wire(count: int, lower: int) -> bool {
    i32::MIN <= lower + count <= i32::MAX
}

}

/// The first fault of a header, or the dimensions to read. The element type goes first, then the flags.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    is_read(out) <==> same_element && known_flags(flags) && (dimensions == 0 || dimensions == 1),
    out is OtherElement <==> !same_element,
    out is UnknownFlags <==> same_element && !known_flags(flags),
    out is Empty ==> dimensions == 0,
    out is OneDimension ==> dimensions == 1,
))]
pub(crate) fn header(dimensions: i32, flags: i32, same_element: bool) -> Header {
    if !same_element {
        Header::OtherElement
    } else if flags != 0 && flags != 1 {
        Header::UnknownFlags
    } else if dimensions == 0 {
        Header::Empty
    } else if dimensions == 1 {
        Header::OneDimension
    } else {
        Header::ManyDimensions
    }
}

/// Whether `count` elements from `lower` on end at a bound that the wire can name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ends_on_wire(count as int, lower as int)))]
pub(crate) fn bounds_hold(count: i32, lower: i32) -> bool {
    if count >= 0 { lower <= i32::MAX - count } else { lower >= i32::MIN - count }
}

/// Whether the length of an element says that it is null. No other negative length means anything.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length == -1))]
pub(crate) fn is_null(length: i32) -> bool {
    length == -1
}

/// Whether bytes are left after the last element.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> unread == 0))]
pub(crate) fn has_trailing(unread: usize) -> bool {
    unread > 0
}
