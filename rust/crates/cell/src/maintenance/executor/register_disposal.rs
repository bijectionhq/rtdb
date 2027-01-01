//! Register disposal goes through the control process.
//!
//! A disposed database's last registers include the cell-scope route, name index and name binding, which are create-only
//! for node roles: the registers policy denies a node every delete in the `cell-create` class (Pass C §3.6 and T45,
//! one statement per role, scope kind and class; DEVIATIONS cx-control, the route-hijack invariant). Grants never name a
//! family, a database or a due-queue shard, so no node grant can reach exactly the registers of the shards it owns. The
//! control role holds the `cell-create` delete, so the node that claims a `register_disposal` invitation asks a control
//! replica to dispose for it, and the control replica disposes only for the node holding the invitation's claim, from a
//! shard that node ranks first for ([`crate::disposal::RegisterDisposer::fire_register_disposal`]).

use rtdb_value::error::public;
use std::sync::Arc;

use async_trait::async_trait;
use bijection_effects::WallClock;
use rtdb_value::error::{Anomaly, Result};

use crate::maintenance::due_queue::DueMarker;
use rtdb_cell_membership::membership::{ControlQuery, ControlRank, Membership};
use crate::peer::{Answer, Dialer, Request};
use rtdb_cell_registers::registers::Registers;

use crate::maintenance::due_runner::Disposal;

/// Passive port through which a node's [`DueExecutor`](crate::maintenance::due_runner::DueExecutor) disposes a disposed database's registers.
#[async_trait]
pub trait RegisterDisposal: Send + Sync {
    /// Disposes the registers `claimed` names: the armed `register_disposal` invitation this node's claim indexed.
    async fn dispose(&self, claimed: &DueMarker) -> Result<Disposal>;
}

/// [`RegisterDisposal`] sent to a live control replica of the node's cell over the peer protocol.
pub struct ControlRegisterDisposal {
    registers: Registers,
    dialer: Dialer,
    wall: Arc<dyn WallClock>,
}

impl ControlRegisterDisposal {
    /// `dialer` presents the node's own certificate, which names the pool and node the control replica judges.
    pub fn new(registers: Registers, dialer: Dialer, wall: Arc<dyn WallClock>) -> Self {
        Self { registers, dialer, wall }
    }
}

#[async_trait]
impl RegisterDisposal for ControlRegisterDisposal {
    /// Asks the live control replicas in rendezvous order for the invitation's subject, at most [`rtdb_cell_membership::rank::K`] of
    /// them. The first control replica that answers decides: a `NotOwner` refusal is [`Disposal::NotOwner`],
    /// any other refusal is returned as is, and the claim backs off.
    async fn dispose(&self, claimed: &DueMarker) -> Result<Disposal> {
        let records = self.registers.control_records();
        let ordered = Membership::resolve_control(
            &records, self.wall.as_ref(), ControlQuery::Ranked(ControlRank::RegisterDisposal(claimed.subject())),
        ).await?;
        let request = Request::DisposeRegisters { key: claimed.key() };
        for member in ordered.iter().take(rtdb_cell_membership::rank::K) {
            match self.dialer.request_control_member(&records, member, &request).await {
                Ok(Answer::Done) => return Ok(Disposal::Disposed),
                Ok(Answer::Refused(refusal)) if refusal.has_detail(public::NOT_OWNER) => return Ok(Disposal::NotOwner),
                Ok(Answer::Refused(refusal)) => return Err(refusal),
                Ok(other) => return Err(Anomaly::from_code(rtdb_cell_registers::errors::UNEXPECTED_ANSWER,
                    format!("Unexpected answer to register disposal: {other:?}"))),
                Err(error) => tracing::debug!(code = error.code.name, node = member.node().as_str(), "A control replica did not answer register disposal"),
            }
        }
        Err(Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL_UNAVAILABLE,
            format!("No live control replica answered the register disposal {}", claimed.key())))
    }
}
