//! What a prepared statement gives: the rows of a query, or a write and the rows that it returns. Verus area
//! `statement_choices`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{RowUse, Schema};

pub(super) enum PreparedResult<S = Schema, U = RowUse> {
    Query { schema: S, parameter_projection: bool, iid_scan_confinable: bool },
    Dml { returning: Option<S>, used: U },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S, U> PreparedResult<S, U> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Dml)))]
    pub(super) fn is_dml(&self) -> bool { matches!(self, Self::Dml { .. }) }

    /// The columns of its rows. A write that returns nothing has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        PreparedResult::Query { schema, .. } => out == Some(&schema),
        PreparedResult::Dml { returning, .. } => match returning { Some(schema) => out == Some(&schema), None => out is None },
    }))]
    pub(super) fn schema(&self) -> Option<&S> {
        match self {
            Self::Query { schema, .. } => Some(schema),
            Self::Dml { returning: Some(schema), .. } => Some(schema),
            Self::Dml { returning: None, .. } => None,
        }
    }

    /// Whether the query only gives its parameters back.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 
        out == (*self matches PreparedResult::Query { parameter_projection, .. } && parameter_projection),
    ))]
    pub(super) fn projects_parameters(&self) -> bool {
        match self {
            Self::Query { parameter_projection, .. } => *parameter_projection,
            Self::Dml { .. } => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 
        out == (*self matches PreparedResult::Query { iid_scan_confinable, .. } && iid_scan_confinable),
    ))]
    pub(super) fn confines_iid_scan(&self) -> bool {
        match self {
            Self::Query { iid_scan_confinable, .. } => *iid_scan_confinable,
            Self::Dml { .. } => false,
        }
    }

    /// How a write uses the rows of its tables.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        PreparedResult::Query { .. } => out is None,
        PreparedResult::Dml { used, .. } => out == Some(&used),
    }))]
    pub(super) fn row_use(&self) -> Option<&U> {
        match self {
            Self::Query { .. } => None,
            Self::Dml { used, .. } => Some(used),
        }
    }
}
