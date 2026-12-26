use crate::room_step::growth;
use vstd::prelude::*;

verus! {

/// When the preferred charge fails, the fallback adds exactly the incoming bytes.
fn fallback(len: usize, capacity: usize, more: usize) -> (out: Option<usize>)
    requires len <= capacity, len + more <= usize::MAX,
    ensures
        out is None <==> (len + more <= capacity),
        out matches Some(extra) ==> extra == more,
{
    match growth(len, capacity, more) {
        None => None,
        Some((minimum, _)) => Some(minimum.additional),
    }
}

/// When growth is required, either charge suffices for the append.
fn charged(len: usize, capacity: usize, more: usize, first: bool) -> (total: usize)
    requires len <= capacity, capacity < len + more <= usize::MAX,
    ensures total >= len + more, !first ==> total == len + more,
{
    match growth(len, capacity, more) {
        None => capacity,
        Some((minimum, preferred)) => if first { preferred.total } else { minimum.total },
    }
}

}
