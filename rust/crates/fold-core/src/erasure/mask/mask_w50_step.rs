//! A row gains a boundary only at the gap reported by its sorted search.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn gap(search: Result<usize, usize>, at: Option<usize>) -> bool {
    match search {
        Ok(_) => at == None,
        Err(index) => at == Some(index),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match search { Ok(i) => i < _len, Err(i) => i <= _len },
    ensures
        gap(search, out),
        out is None <==> search is Ok,
        out matches Some(at) ==> at <= _len,
))]
pub(super) fn insertion(search: Result<usize, usize>, _len: usize) -> Option<usize> {
    match search {
        Ok(_) => None,
        Err(index) => Some(index),
    }
}
