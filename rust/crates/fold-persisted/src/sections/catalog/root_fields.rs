//! The fields of a published root, where a slip frees history that is still read, taken under their own names.
//!
//! Each function takes the whole struct apart, without `..`, and builds the other one in the same expression.
//! `verification/verus/told` proves each against the declaration of this record.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use rtdb_value::coord::{Lsn, Version};

use crate::proto::RootPublish;

/// A published root, every field as it was stored.
pub(super) struct RootFields {
    /// The log position that the root covers.
    pub(super) through: Option<u64>,
    pub(super) root: Option<Vec<u8>>,
    pub(super) codec: Option<u64>,
    pub(super) chain: Option<Vec<u8>>,
    pub(super) fold: Option<Vec<u8>>,
    pub(super) t_through: Option<i64>,
    pub(super) reader_lease_floor: Option<i64>,
    pub(super) writer_history_floor: Option<u64>,
    /// The version at that position, where the two differ.
    pub(super) frontier: Option<u64>,
}

/// The same as its writer has it.
pub(super) struct RootRow {
    pub(super) through: Lsn,
    pub(super) root: Vec<u8>,
    pub(super) codec: u64,
    pub(super) chain: Vec<u8>,
    pub(super) fold: Vec<u8>,
    pub(super) t_through: i64,
    pub(super) reader_lease_floor: i64,
    pub(super) writer_history_floor: u64,
    pub(super) frontier: Version,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.through == wire.through, out.root == wire.root, out.codec == wire.codec, out.chain == wire.chain, out.fold == wire.fold,
    out.t_through == wire.t_through, out.reader_lease_floor == wire.reader_lease_floor,
    out.writer_history_floor == wire.writer_history_floor, out.frontier == wire.frontier,
))]
pub(super) fn root(wire: RootPublish) -> RootFields {
    let RootPublish { through, root, codec, chain, fold, t_through, reader_lease_floor, writer_history_floor, frontier } = wire;
    RootFields { through, root, codec, chain, fold, t_through, reader_lease_floor, writer_history_floor, frontier }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.through == Some(row.through.0), out.root == Some(row.root), out.codec == Some(row.codec), out.chain == Some(row.chain),
    out.fold == Some(row.fold), out.t_through == Some(row.t_through), out.reader_lease_floor == Some(row.reader_lease_floor),
    out.writer_history_floor == Some(row.writer_history_floor),
    out.frontier == (if row.frontier.0 == row.through.0 { None::<u64> } else { Some(row.frontier.0) }),
))]
pub(super) fn root_message(row: RootRow) -> RootPublish {
    let RootRow { through, root, codec, chain, fold, t_through, reader_lease_floor, writer_history_floor, frontier } = row;
    RootPublish {
        through: Some(through.0), root: Some(root), codec: Some(codec), chain: Some(chain), fold: Some(fold),
        t_through: Some(t_through), reader_lease_floor: Some(reader_lease_floor),
        writer_history_floor: Some(writer_history_floor), frontier: if frontier.0 == through.0 { None } else { Some(frontier.0) },
    }
}

/// The version that a stored root covers. It is refused where it repeats the position, because a root has one form.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out == (match told {
        None => Some(through),
        Some(frontier) => if frontier == through { None::<u64> } else { Some(frontier) },
    }),
))]
pub(super) fn covered_version(through: u64, told: Option<u64>) -> Option<u64> {
    match told {
        None => Some(through),
        Some(frontier) => if frontier == through { None } else { Some(frontier) },
    }
}
