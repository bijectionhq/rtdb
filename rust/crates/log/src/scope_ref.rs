//! The scope that a call to a served database names.

use rtdb_store::register::Db;
use serde::{Deserialize, Serialize};

/// One database served under one writer epoch: the head version the writer's seal installed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
#[serde(deny_unknown_fields)]
pub struct ScopeRef {
    pub database_id: Db,
    pub writer_epoch: u64,
}
