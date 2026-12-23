//! What the judge writes without an operation that names the row: the ledgers of the bounds, the bindings of erasure units,
//! and the rows that a page of the writer ends.
//!
//! The judge makes each such write from these types, so a table or an end that is not here cannot be written. The check of a
//! record admits a write that no operation names only where it knows its table and its span. The Verus area `write_licence`
//! mounts this file beside that check and proves that it admits every one, before an append and at a replay.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::client_write::gate::Owner;

/// A table whose rows the judge puts on its own account.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub enum OwnTable {
    /// What a bound has lent, and what each owner spent of it.
    Parents,
    Blocks,
    /// The timeline of a bound over valid time.
    Times,
    /// The bound generations that ended.
    Ends,
    /// How far each new bound has counted.
    Seeds,
    LiveBindings,
    Attachments,
}

/// Why the judge ends a row that no operation names.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub enum Ended {
    /// The block holds no quantity any more.
    Block,
    /// The timeline has no step at the instant any more.
    Time,
    /// A live binding takes the place of the attachment.
    Attachment,
    /// A page of the sweep found the row past its lifetime.
    Swept,
    /// A page of the reclamation found the generation of the ledger row ended.
    Reclaimed,
}

/// Over which valid time a row ends.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub enum Span { Always, FromCommit }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OwnTable {
    /// Whose rows the table holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Bindings <==> self is LiveBindings || self is Attachments,
            out is Bounds <==> !(out is Bindings),
    ))]
    pub fn owner(self) -> Owner {
        match self {
            Self::Parents | Self::Blocks | Self::Times | Self::Ends | Self::Seeds => Owner::Bounds,
            Self::LiveBindings | Self::Attachments => Owner::Bindings,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Ended {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is FromCommit <==> self is Block || self is Time))]
    pub fn span(self) -> Span {
        match self {
            // A spend counts from its commit on, so a read at an earlier time finds the row.
            Self::Block | Self::Time => Span::FromCommit,
            Self::Attachment | Self::Swept | Self::Reclaimed => Span::Always,
        }
    }
}
