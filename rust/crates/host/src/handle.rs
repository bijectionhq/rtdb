//! The passive side of a running process (Pass O §2, §3.1): [`HostHandle`] gives its lifecycle, shutdown, kill and, for
//! a node, `attach(name)`, which is how embedding works.
//!
//! An [`Attachment`] owns bind-or-create of one database by name, the `InUse` hold keeping it on this node and the
//! catalog name its sessions open under. Another node taking the database over ends the attachment; the caller
//! attaches again.

use std::sync::Arc;

use rtdb_cell::agent::Agent;
use rtdb_cell::agent::residency::{InUse, WakeKind};
use rtdb_cell::databases::catalog_name;
use rtdb_cell::peer::Verdict;
use rtdb_cell_records::records::ServingScope;
use rtdb_cell_due::due_store::DueStore;
#[cfg(feature = "servers")]
use rtdb_adapter_server::cell::lifecycle::{InstallationLifecycle, PoolLifecycle};
#[cfg(feature = "servers")]
use rtdb_wire::admin::v1 as admin;
use rtdb_store::register::Pool;
use rtdb_value::coord::DatabaseId;
#[cfg(feature = "servers")]
use rtdb_value::error::ConflictKind;
use rtdb_value::error::{Anomaly, Kind, Result};
use tokio::sync::mpsc;

use crate::ServerHandle;
use crate::driver::{Command, HostLifecycle};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod handle_step;
use handle_step::{AttachRuling, Role};

/// What a node's handle reaches: its serving engine, agent, pool lifecycle and the cell's registers.
#[derive(Clone)]
pub(crate) struct NodeParts {
    pub(crate) server: ServerHandle,
    pub(crate) agent: Arc<Agent>,
    #[cfg(feature = "servers")]
    pub(crate) lifecycle: Arc<PoolLifecycle>,
    pub(crate) registers: DueStore,
}

/// Sealed process node state held by [`HostHandle`]: either a read-write node with writer residency
/// (`Agent`), or a stateless analytical reader serving read-only Flight SQL with no writer tenure.
#[derive(Clone)]
enum HostNodeParts {
    ReadWrite(NodeParts),
    StatelessAnalytical {
        server: ServerHandle,
        pool: Pool,
    },
}

/// Passive: one running process's lifecycle and controls.
#[derive(Clone)]
pub struct HostHandle {
    commands: mpsc::UnboundedSender<Command>,
    lifecycle: HostLifecycle,
    node: Option<HostNodeParts>,
    control_membership: Option<Arc<rtdb_cell_membership::membership::Membership>>,
}

impl HostHandle {
    pub(crate) fn new(commands: mpsc::UnboundedSender<Command>, lifecycle: HostLifecycle, node: Option<NodeParts>) -> Self {
        Self { commands, lifecycle, node: node.map(HostNodeParts::ReadWrite), control_membership: None }
    }

    pub(crate) fn new_stateless_analytical(
        commands: mpsc::UnboundedSender<Command>,
        lifecycle: HostLifecycle,
        server: ServerHandle,
        pool: Pool,
    ) -> Self {
        Self {
            commands,
            lifecycle,
            node: Some(HostNodeParts::StatelessAnalytical { server, pool }),
            control_membership: None,
        }
    }

    pub(crate) fn with_control_membership(
        mut self,
        membership: Arc<rtdb_cell_membership::membership::Membership>,
    ) -> Self {
        self.control_membership = Some(membership);
        self
    }

    pub fn pool(&self) -> Option<&Pool> {
        match &self.node {
            Some(HostNodeParts::ReadWrite(parts)) => Some(parts.agent.pool()),
            Some(HostNodeParts::StatelessAnalytical { pool, .. }) => Some(pool),
            None => None,
        }
    }

    /// Waits until this control host's membership view observes available placement capacity for `pool`.
    pub async fn wait_for_pool_capacity(&self, pool: &Pool, wall: &dyn bijection_effects::WallClock) {
        let Some(membership) = &self.control_membership else { return; };
        let mut changes = membership.changes();
        loop {
            if !handle_step::keeps_waiting(has_capacity(membership, pool, wall), true) {
                return;
            }
            let watched = changes.changed().await.is_ok();
            if !handle_step::keeps_waiting(false, watched) {
                return;
            }
        }
    }

    pub fn lifecycle(&self) -> HostLifecycle {
        self.lifecycle.clone()
    }

    /// Drains within the process's drain window, then stops (`SIGTERM`).
    pub fn shutdown(&self) {
        let _ = self.commands.send(Command::Shutdown);
    }

    /// Stops without releasing: to the cell, the process has died.
    pub fn kill(&self) {
        let _ = self.commands.send(Command::Kill);
    }

    /// The node's serving engine; `None` for a process of another role.
    pub fn server(&self) -> Option<&ServerHandle> {
        match &self.node {
            Some(HostNodeParts::ReadWrite(node)) => Some(&node.server),
            Some(HostNodeParts::StatelessAnalytical { server, .. }) => Some(server),
            None => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn has_writer_agent(&self) -> bool {
        matches!(self.node, Some(HostNodeParts::ReadWrite(_)))
    }

    #[cfg(any(test, feature = "test-support"))]
    #[allow(clippy::panic, reason = "Only simulations and tests link it.")]
    pub(crate) fn node_agent(&self) -> &Arc<Agent> {
        match &self.node {
            Some(HostNodeParts::ReadWrite(parts)) => &parts.agent,
            _ => panic!("a read-write node fixture"),
        }
    }

    #[cfg(feature = "sim")]
    fn simulated_seats(&self, attachment: &Attachment) -> Result<&rtdb_cell::lifecycle::seats::Seats> {
        match &self.node {
            Some(HostNodeParts::ReadWrite(node)) if matches!(self.lifecycle.current(), crate::driver::HostStatus::Serving(_)) =>
                Ok(node.agent.seats().as_ref()),
            _ => Err(not_served(attachment.name(), "the host is not a serving writer node")),
        }
    }

    /// Samples the active segment and applied physical LSN. A later append can race the sample.
    #[cfg(feature = "sim")]
    pub async fn simulated_writer(&self, attachment: &Attachment) -> Result<(logkeeper_contract::SegmentRef, logkeeper_contract::Lsn)> {
        let result = self.simulated_seats(attachment)?.simulated_writer(attachment.serving_scope()).await?;
        self.simulated_seats(attachment)?;
        Ok(result)
    }

    /// The parts in which the state that this node serves differs from a replay of its own log. None is the only right answer.
    #[cfg(feature = "sim")]
    pub async fn simulated_replay_differences(&self, attachment: &Attachment) -> Result<Vec<String>> {
        let result = self.simulated_seats(attachment)?.simulated_replay_differences(attachment.serving_scope()).await?;
        self.simulated_seats(attachment)?;
        Ok(result)
    }

    /// Reads the original seal and inclusion proof at a logical receipt position.
    /// A pending seal supplies no evidence of absence.
    #[cfg(feature = "sim")]
    pub async fn simulated_frame(
        &self, attachment: &Attachment, position: u64,
    ) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        let result = self.simulated_seats(attachment)?.simulated_frame(attachment.serving_scope(), position).await?;
        self.simulated_seats(attachment)?;
        Ok(result)
    }

    /// Attaches the database `name`, creating it in this node's pool when the name is unbound, and holds it in use on
    /// this node. Control admits a create only after the node publishes its membership.
    pub async fn attach(&self, name: &str) -> Result<Attachment> {
        rtdb_cell_records::name::DatabaseName::parse(name)?;
        let node = self.attaching()?;
        self.lifecycle().serving().await?;
        let agent = &node.agent;
        let db_id = match bound(&node.registers, agent.pool(), name).await? {
            Some(db_id) => db_id,
            None => create(node, name).await?,
        };
        let (scope, in_use) = match agent.residency().wake(db_id, WakeKind::Demand).await? {
            (Verdict::Accept { scope }, Some(hold)) => (scope, hold),
            (verdict, _) => return Err(not_served(name, &format!("{verdict:?}"))),
        };
        Ok(Attachment { name: name.to_owned(), catalog: catalog_name(db_id), scope, server: node.server.clone(), _in_use: in_use })
    }

    fn role(&self) -> Role {
        handle_step::role_of(self.node.as_ref().map(|node| matches!(node, HostNodeParts::ReadWrite(_))))
    }

    /// The parts of a node that attaches databases, or why this process attaches none.
    fn attaching(&self) -> Result<&NodeParts> {
        match handle_step::attach_ruling(self.role()) {
            AttachRuling::Attaches => self.writer().ok_or_else(no_node),
            AttachRuling::NoTenure => Err(Anomaly::from_code(
                crate::errors::ATTACH_ROLE,
                "A stateless analytical reader holds no writer tenure and cannot attach a writable database",
            )),
            AttachRuling::NoNode => Err(no_node()),
        }
    }

    fn writer(&self) -> Option<&NodeParts> {
        match &self.node {
            Some(HostNodeParts::ReadWrite(node)) => Some(node),
            Some(HostNodeParts::StatelessAnalytical { .. }) | None => None,
        }
    }
}

fn no_node() -> Anomaly { Anomaly::from_code(crate::errors::ATTACH_ROLE, "Only a node attaches a database") }

/// Whether the membership view shows capacity to place a database in `pool` now.
fn has_capacity(
    membership: &rtdb_cell_membership::membership::Membership, pool: &Pool, wall: &dyn logkeeper_contract::effects::WallClock,
) -> bool {
    let now = rtdb_cell_records::timing::wall_millis(wall);
    matches!(membership.placement_capacity(pool, now), rtdb_cell_membership::pool_envelope::PlacementCapacity::Available(_))
}

/// Passive: one database attached on a node, held in use there until dropped.
pub struct Attachment {
    name: String,
    catalog: String,
    scope: ServingScope,
    server: ServerHandle,
    _in_use: InUse,
}

impl Attachment {
    /// The database's name in the cell.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The name sessions open the database under on this node.
    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    pub fn serving_scope(&self) -> &ServingScope {
        &self.scope
    }

    /// The node's serving engine, whose sessions reach the database under [`catalog`](Self::catalog).
    pub fn session(&self) -> &ServerHandle {
        &self.server
    }
}

/// The database `name` serves in `pool`. `None` does not say that the name is free: another pool may bind it, or a dropped
/// database may still hold it. Only the create decides that, from the cell's one binding of the name.
pub(crate) async fn bound(registers: &DueStore, pool: &Pool, name: &str) -> Result<Option<DatabaseId>> {
    let observed = registers.control_records().name(pool, name).await?;
    Ok(observed.and_then(|observed| observed.value.serving()).map(|db| DatabaseId::from(db.0)))
}

/// What the birth of an embedded node's own installation states: a digest of its name, so every process that creates it
/// states the same bytes.
#[cfg(feature = "servers")]
fn embedded_statement(name: &str) -> [u8; 32] {
    use sha2::Digest as _;
    sha2::Sha256::digest(handle_step::statement(b"rtdb.host/embedded-installation/v1\0", name.as_bytes())).into()
}

/// Creates `name` in the node's pool. A create another process won first answers the database it bound.
#[cfg(feature = "servers")]
async fn create(node: &NodeParts, name: &str) -> Result<DatabaseId> {
    let request = admin::CreateInstallationRequest {
        installation: name.to_owned(), database_id: None, statement: embedded_statement(name).to_vec(),
    };
    let operator = rtdb_domain::tenant::TenantSelector::Local {
        realm: node.lifecycle.realm()?, subject: rtdb_auth::ROOT_USERNAME.into(),
        incarnation: rtdb_auth::AccountIncarnation::ROOT,
    };
    let created = node.lifecycle.create_installation(request, &operator).await;
    if handle_step::finds_other(created.as_ref().err().map(|error| error.is(&Kind::Conflict(ConflictKind::NameTaken)))) {
        return bound(&node.registers, node.agent.pool(), name).await?
            .ok_or_else(|| not_served(name, "another pool binds the name, or its dropped database is not disposed yet"));
    }
    created_database(&created?.database_id)
}

/// The database that the answer to a create names.
#[cfg(feature = "servers")]
fn created_database(id: &[u8]) -> Result<DatabaseId> {
    handle_step::created_id(id).map(|id| DatabaseId::from(uuid::Uuid::from_bytes(id))).ok_or_else(|| {
        Anomaly::from_code(rtdb_adapter_server::protocol::errors::CREATED_DATABASE_ID, "The pool answered a malformed database id")
    })
}

#[cfg(not(feature = "servers"))]
async fn create(_node: &NodeParts, name: &str) -> Result<DatabaseId> {
    Err(not_served(name, "creating an unbound database through attach requires the rtdb-host `servers` feature"))
}

fn not_served(name: &str, why: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::NOT_SERVED, format!("This node does not serve {name}: {why}"))
}

#[cfg(feature = "sim")]
mod physical;
