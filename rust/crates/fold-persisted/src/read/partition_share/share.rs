//! Which rows of a table one partition of a read serves.
//!
//! The partitions of one read together serve each row once. A shard can hold a stale copy of a table that lives at home, and
//! a home table's copy at another shard is never read.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::id::{Iid, PlacementClass};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows one partition of a read serves (SHARD-v1 §4, §7).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PartitionShare {
    /// Every row: the one partition of a database of one shard.
    Whole,
    /// One shard's rows: of a placed table, those whose iid lies in the inclusive range `placed`, and none where it is
    /// `None`; of a table placed at `Home`, every row where `home` holds, and none otherwise.
    Shard { placed: Option<(Iid, Iid)>, home: bool },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartitionShare {
    /// What this partition reads of a table placed by `class`: `None` for no row, `Some(None)` for every row, and
    /// `Some(Some(range))` for the rows whose iids lie in the inclusive `range`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        PartitionShare::Whole => out == Some(None::<(Iid, Iid)>),
        PartitionShare::Shard { placed, home } => if *class is Home {
            (out is Some) == home && (out matches Some(rows) ==> rows is None)
        } else {
            (out is Some) == (placed is Some) && (out matches Some(rows) ==> rows == placed)
        },
    }))]
    pub fn of_table(&self, class: &PlacementClass) -> Option<Option<(Iid, Iid)>> {
        match self {
            Self::Whole => Some(None),
            Self::Shard { placed, home } => {
                if class.is_home() {
                    if *home { Some(None) } else { None }
                } else {
                    match placed {
                        Some(range) => Some(Some(*range)),
                        None => None,
                    }
                }
            }
        }
    }
}
