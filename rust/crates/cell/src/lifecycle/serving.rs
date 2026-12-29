//! Serving operations shared by peer dispatch and replacement writer recovery.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::sync::Arc;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// What one proof of a successor's keys is for. The answer repeats it whole.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProbeKeys {
    pub db: Db,
    /// The revision of the standing that seats the writer which asks.
    pub version: u64,
    /// The writer key of the node asked.
    pub successor: [u8; 32],
    /// Drawn for this question, so no answer to an earlier one passes for its answer.
    pub asked: [u8; 16],
}

/// A node another process can dial: its id and, when known, its peer address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeRef { pub node: String, pub addr: Option<String> }

/// What an activation here answered (SPEC §4.3): a takeover's and a handoff seal's answer too.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Verdict {
    /// This node writes the database at the scope's writer epoch, and holds that tenure's seat.
    Accept { scope: rtdb_cell_registers::records::ServingScope },
    /// Try `to`, or, without one, the next candidate.
    Redirect { to: Option<NodeRef> },
    /// Refused before any effect: try the next candidate.
    Overloaded { dim: String },
    /// The log ended, or its name binds another database: re-resolve the name.
    Gone,
    /// The database left this pool: `pool` holds it now, at RTDB's route generation `route_generation`.
    Moved { pool: rtdb_store::register::Pool, route_generation: rtdb_cell_registers::records::RouteGeneration },
}

/// Retains the attachment until the peer reply or the replacement's final standing check.
#[async_trait::async_trait]
pub trait WriterHold: Send + Sync {
    async fn require_active_writer(
        &self, scope: &rtdb_cell_registers::records::ServingScope, observed: &crate::observed::Observed,
    ) -> Result<()>;
}

pub type HeldVerdict = (Verdict, Option<Box<dyn WriterHold>>);

#[async_trait::async_trait]
pub trait NodeServingPort: Send + Sync {
    fn acts(&self) -> &Arc<crate::lifecycle::acts::LifecycleActs>;
    fn seats(&self) -> &Arc<crate::lifecycle::seats::Seats>;
    fn right_until(&self, deadline: bijection_effects::Tick) -> rtdb_cell_membership::dispatch::DispatchBudget;
    async fn wake_demand(&self, db: DatabaseId) -> Result<HeldVerdict>;
    async fn seal_handoff(&self, db: DatabaseId, version: u64, last_writer: [u8; 32]) -> Result<HeldVerdict>;
    async fn prove_keys(&self, asked: &ProbeKeys, asker: [u8; 32]) -> Result<()>;
    async fn refresh_park_recovery(&self, db: rtdb_store::register::Db, version: u64) -> Result<()>;
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(out.code), out.message is Some,
    out.code.name@ == "rtdb.cell/peer-identity"@,
    out.code.kind == rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::AuthenticationFailed),
    out.code.detail is None,
))]
pub fn unauthenticated() -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.cell/peer-identity",
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::AuthenticationFailed),
        ),
        "The peer presented no certificate of this cell",
    )
}
