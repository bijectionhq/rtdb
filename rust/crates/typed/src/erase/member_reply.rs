//! A family member must answer the fixed ceiling and advance on either execution profile.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the reply says that the scan of the member goes on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Next {
    /// The member is read to its end.
    End,
    Further,
    /// The position that the page was asked from, or none that can be read.
    Stuck,
}

/// The reply of a member, as far as the scan judges it.
#[derive(Clone, Copy)]
pub struct Reply {
    pub of_member: bool,
    pub ceiling: u64,
    pub hits: usize,
    pub next: Next,
    /// Each hit is of the member and lies in the routes that were asked for.
    pub hits_fit: bool,
}

/// A fixed ceiling, bounded disclosure and exclusive progress on both profiles.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (reply.of_member && (ceiling is None || ceiling->0 == reply.ceiling)
        && reply.hits <= limit && !(reply.next is Stuck) && reply.hits_fit),
))]
pub fn answers(reply: Reply, ceiling: Option<u64>, limit: usize) -> bool {
    let at_ceiling = match ceiling {
        None => true,
        Some(ceiling) => reply.ceiling == ceiling,
    };
    let goes_on = match reply.next {
        Next::End | Next::Further => true,
        Next::Stuck => false,
    };
    reply.of_member && at_ceiling && reply.hits <= limit && goes_on && reply.hits_fit
}

/// A routed reader additionally accounts for every binding candidate examined.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (reply.of_member && (ceiling is None || ceiling->0 == reply.ceiling) && scanned <= rows
        && reply.hits <= scanned && reply.hits <= limit && !(reply.next is Stuck)
        && (rows == 0 ==> reply.next is End) && reply.hits_fit),
))]
pub fn routed(reply: Reply, ceiling: Option<u64>, scanned: u32, rows: u32, limit: usize) -> bool {
    answers(reply, ceiling, limit) && scanned <= rows && reply.hits as u64 <= scanned as u64
        && (rows != 0 || matches!(reply.next, Next::End))
}
