//! What a caller is told of a database that does not serve where it was asked for. Verus area `gone_answer`.
//!
//! A caller that is told `Gone` retires what it keeps of the database, so that answer needs a proof. The birth record of a
//! database is written before its head and deleted last, once the disposal of the ended head is complete. So no birth record
//! means that no head lives.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The head of the database, as far as it was read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeadSeen {
    Unread,
    Absent,
    Live,
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum GoneAnswer {
    /// The database ended, or no database has this id.
    Gone,
    /// Another pool serves it.
    Moved,
    /// A birth, a move or a disposal is under way, and the caller asks again.
    UnderWay,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What proves that no database serves under the id: its End, or no birth record and no live head.
pub open spec fn proved_gone(head: HeadSeen, birth_stands: bool) -> bool {
    head is Ended || (!birth_stands && !(head is Live))
}

} // verus!

/// `elsewhere` says that the route names another pool. The birth record is read after the route and the head, or it could go
/// between the reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Gone ==> proved_gone(head, birth_stands),
    out is Moved <==> elsewhere && !(head is Ended),
    out is UnderWay <==> !elsewhere && !proved_gone(head, birth_stands),
))]
pub fn gone_answer(head: HeadSeen, elsewhere: bool, birth_stands: bool) -> GoneAnswer {
    match head {
        HeadSeen::Ended => GoneAnswer::Gone,
        _ if elsewhere => GoneAnswer::Moved,
        HeadSeen::Live => GoneAnswer::UnderWay,
        HeadSeen::Unread | HeadSeen::Absent => if birth_stands { GoneAnswer::UnderWay } else { GoneAnswer::Gone },
    }
}
