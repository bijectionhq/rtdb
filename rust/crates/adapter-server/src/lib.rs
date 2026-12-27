#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![recursion_limit = "256"]
#![forbid(unsafe_code)]

//! Server bindings for the RTDB adapter's data, cell and admin services.

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod admin;
pub mod cell;
pub mod data;
mod dispatch;
pub mod ingress;
pub mod protocol;
pub mod verbs;

#[cfg(test)]
mod status_tests;
#[cfg(test)]
mod cell_verb_tests;

/// Immutable per-shard dispatch table shared by authenticated co-located sessions.
pub struct ShardProc(pub rtdb_typed::procedure::Registry);

impl ShardProc {
    pub async fn execute(
        &self, database: &rtdb_database::DatabaseHandle, call: rtdb_adapter_api::ExecProcedure,
        principal: [u8; 32], visibility: rtdb_domain::scope::DecisionScope,
        grant: Option<rtdb_typed::submit::SubmitGrant>,
    ) -> Result<rtdb_value::error::Result<(rtdb_typed::submit::AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)>, rtdb_adapter_api::ProcedureRefusal> {
        database.exec_procedure(&self.0, call, principal, visibility, grant).await
    }
}

pub mod idle_owner;
