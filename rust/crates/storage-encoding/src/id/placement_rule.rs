//! What a placement class says of its rows, and which classes a table may declare.
//!
//! `verification/verus/row_identity` mounts this file.

#![allow(unexpected_cfgs)]

use super::{placement_class::PlacementClass, placing::PlacedBy};
#[cfg(verus_keep_ghost)]
use super::placement_class::placed_by_column;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

/// The column of a typed row that holds the place its key carries (SHARD-v2): the column a typed table is placed by.
pub const KEY_PREFIX_COLUMN: &str = "_key_prefix";

pub const ID_COLUMN: &str = "_id";

/// Only kernel columns and the engine namespace are reserved.
/// An application column can start with an underscore.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_reserved(column@)))]
pub fn reserved_column(column: &str) -> bool {
    let bytes = column.as_bytes();
    let prefix = "_rtdb_".as_bytes();
    let engine = bytes.starts_with(prefix);
    #[cfg(verus_keep_ghost)]
    proof! {
        if engine { assert(bytes@.take(prefix@.len() as int) =~= prefix@); }
    }
    engine || column == ID_COLUMN || column == "_iid" || column == KEY_PREFIX_COLUMN
        || column == "_units" || column == "_valid_from" || column == "_valid_to" || column == "_valid_time"
        || column == "_system_from" || column == "_system_to" || column == "_system_time"
        || column == "_expires" || column == "_origin" || column == "_origin_database"
        || column == "_score" || column == "_fn"
}

/// Why a table can't declare a class.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ClassFault {
    NamelessGroup,
    NoColumn,
    InternalColumn,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ClassFault {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::NamelessGroup => "A locality group needs a name"@,
        Self::NoColumn => "A placement needs a locality column"@,
        Self::InternalColumn => "A table cannot be placed by an internal column"@,
    }))]
    pub(super) fn text(self) -> &'static str {
        match self {
            Self::NamelessGroup => "A locality group needs a name",
            Self::NoColumn => "A placement needs a locality column",
            Self::InternalColumn => "A table cannot be placed by an internal column",
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The engine owns its whole prefix and these exact column names.
pub open spec fn is_reserved(column: Seq<char>) -> bool {
    let bytes = encode_utf8(column);
    let prefix = encode_utf8("_rtdb_"@);
    column == ID_COLUMN@
    || column == "_iid"@
    || column == KEY_PREFIX_COLUMN@
    || column == "_units"@
    || column == "_valid_from"@
    || column == "_valid_to"@
    || column == "_valid_time"@
    || column == "_system_from"@
    || column == "_system_to"@
    || column == "_system_time"@
    || column == "_expires"@
    || column == "_origin"@
    || column == "_origin_database"@
    || column == "_score"@
    || column == "_fn"@
    || (bytes.len() >= prefix.len() && bytes.take(prefix.len() as int) == prefix)
}

pub open spec fn may_be_declared(class: PlacementClass) -> bool {
    &&& class matches PlacementClass::Group { name, .. } ==> encode_utf8(name@).len() > 0
    &&& placed_by_column(class) matches Some(column) ==> encode_utf8(column).len() > 0
        && (column == ID_COLUMN@ || !is_reserved(column))
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PlacementClass {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Home <==> placed_by_column(*self) is None,
        out is Id <==> placed_by_column(*self) == Some(ID_COLUMN@),
    ))]
    pub fn placed_by(&self) -> PlacedBy {
        match self.column() {
            None => PlacedBy::Home,
            Some(column) => if column == ID_COLUMN { PlacedBy::Id } else { PlacedBy::Column },
        }
    }

    /// Whether a row's place follows from its `_id` alone, so a delete or erase by id can address it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (placed_by_column(*self) == Some(ID_COLUMN@))))]
    pub fn placed_by_id(&self) -> bool { matches!(self.placed_by(), PlacedBy::Id) }

    /// Whether a typed table's rows are placed by the place their keys carry (SHARD-v2): the catalog's own declaration for
    /// a typed table that is placed, which no client names. The ordered leading field is materialized in this column.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (placed_by_column(*self) == Some(KEY_PREFIX_COLUMN@))))]
    pub fn placed_by_key_place(&self) -> bool {
        match self.column() {
            Some(column) => column == KEY_PREFIX_COLUMN,
            None => false,
        }
    }

    /// The column other than `_id` whose value places a row: `None` for a home table and for a table placed by id,
    /// whose rows' iids follow from `_id` alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> placed_by_column(*self) is None || placed_by_column(*self) == Some(ID_COLUMN@),
        out matches Some(column) ==> placed_by_column(*self) == Some(column@),
    ))]
    pub(super) fn locality_column(&self) -> Option<&str> {
        match self.column() {
            Some(column) => if column == ID_COLUMN { None } else { Some(column) },
            None => None,
        }
    }

    /// Checks a class that a SQL `PARTITION BY` states: no empty locality column, no internal one other than `_id`, and no
    /// group without a name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> may_be_declared(*self),
        out matches Err(fault) ==> (fault is NamelessGroup
            <==> (*self matches PlacementClass::Group { name, .. } && encode_utf8(name@).len() == 0)),
    ))]
    pub(super) fn declarable(&self) -> Result<(), ClassFault> {
        if let Self::Group { name, .. } = self {
            if name.as_str().as_bytes().is_empty() { return Err(ClassFault::NamelessGroup); }
        }
        let Some(column) = self.column() else { return Ok(()); };
        let bytes = column.as_bytes();
        if bytes.is_empty() { return Err(ClassFault::NoColumn); }
        if reserved_column(column) && column != ID_COLUMN { return Err(ClassFault::InternalColumn); }
        Ok(())
    }

    /// Checks a class of the catalog, which may also be the one that a typed definition lowers to.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> may_be_declared(*self)
            || (*self matches PlacementClass::PartitionBy { column } && column@ == KEY_PREFIX_COLUMN@),
    ))]
    pub(super) fn declarable_in_catalog(&self) -> Result<(), ClassFault> {
        if let Self::PartitionBy { column } = self {
            if column.as_str() == KEY_PREFIX_COLUMN { return Ok(()); }
        }
        self.declarable()
    }
}
