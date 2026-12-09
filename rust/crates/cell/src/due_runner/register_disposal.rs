//! Register disposal goes through the control process.
//!
//! A disposed database's last registers include the cell-scope route, name index and name binding, which are create-only
//! for node roles: the registers policy denies a node every delete in the `cell-create` class (Pass C §3.6 and T45,
//! one statement per role, scope kind and class; DEVIATIONS cx-control, the route-hijack invariant). Grants never name a
//! family, a database or a due-queue shard, so no node grant can reach exactly the registers of the shards it owns. The
//! control role holds the `cell-create` delete, so the node that claims a `register_disposal` invitation asks a control
//! replica to dispose for it, and the control replica disposes only for the node holding the invitation's claim, from a
//! shard that node ranks first for ([`crate::registers::Registers::fire_register_disposal`]).

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_effects::WallClock;
use rtdb_store::register::Pool;
use rtdb_value::error::{Anomaly, ForbiddenKind, Kind, Result};

use crate::due_queue::DueMarker;
use crate::peer::{Answer, Dialer, Request};
use crate::registers::Registers;

/// What a control replica answered a node's register disposal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposal {
    /// The registers are disposed.
    Disposed,
    /// The control replica's view of the pool's membership does not rank this node first for the claim's shard, or the
    /// invitation is no longer this node's claim: during membership churn the act belongs to the shard's next owner.
    NotOwner,
}

/// Passive port through which a node's [`DueExecutor`](super::DueExecutor) disposes a disposed database's registers.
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
    /// Asks the live control replicas in rendezvous order for the invitation's subject, at most [`crate::rank::K`] of
    /// them. The first control replica that answers decides: a `NotOwner` refusal is [`Disposal::NotOwner`],
    /// any other refusal is returned as is, and the claim backs off.
    async fn dispose(&self, claimed: &DueMarker) -> Result<Disposal> {
        let control = Pool::new(rtdb_identity::CONTROL_POOL);
        let now = crate::wall_millis(self.wall.as_ref());
        let live: Vec<_> = self.registers.control_records().list_members(&control).await?
            .into_iter()
            .filter(|member| member.is_control() && member.expires_at_millis > now)
            .collect();
        let ordered = rtdb_value::rendezvous::rank(
            b"rtdb.cell.register-disposal.v1\0", claimed.subject(), &live, |member| member.rank_id(),
        );
        let request = Request::DisposeRegisters { key: claimed.key() };
        for member in ordered.into_iter().take(crate::rank::K) {
            match self.dialer.request(member.addr(), &request).await {
                Ok((answer, _, peer)) if peer.scope.is_control() && peer.node.to_string() == member.node.as_str() => {
                    return match answer {
                        Answer::Done => Ok(Disposal::Disposed),
                        Answer::Refused(refusal) if refusal.is(&Kind::Forbidden(ForbiddenKind::NotOwner)) => Ok(Disposal::NotOwner),
                        Answer::Refused(refusal) => Err(refusal),
                        other => Err(Anomaly::from_code(crate::errors::UNEXPECTED_ANSWER,
                            format!("Unexpected answer to register disposal: {other:?}"))),
                    };
                }
                Ok(_) => tracing::warn!(node = member.node.as_str(), "A control member's address answered with another identity"),
                Err(error) => tracing::debug!(code = %error.code, node = member.node.as_str(), "A control replica did not answer register disposal"),
            }
        }
        Err(Anomaly::from_code(crate::errors::REGISTER_DISPOSAL_UNAVAILABLE,
            format!("No live control replica answered the register disposal {}", claimed.key())))
    }
}
