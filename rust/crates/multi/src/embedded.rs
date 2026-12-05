//! A node of a cell inside a host process, serving the host one database by name.
//!
//! The host gives the node the arguments of `rtdb-multi node` and the database's name. The node joins its cell as any
//! node does (`command::start_node`), so the host needs the cell's registers and its Logkeeper deployment.
//! The node creates the database in its own pool when the name is unbound and keeps it in use while attached.
//! Another node taking the database over ends the
//! attachment; the host opens it again.

use rtdb_cell::peer::{Verdict, catalog_name};
use rtdb_cell::wire::ServingScope;
use rtdb_value::lineage::LineageDbId;
use rtdb_store::directory::Pool;
use rtdb_cell::registers::Registers;
use rtdb_cell::registers::name::NameRecord;
use rtdb_native_api::deployment::DeploymentLifecycle;
use rtdb_native_api::admin::v1 as admin;
use crate::ServerHandle;
use crate::config::NodeConfiguration;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use rtdb_cell::agent::residency::{InUse, WakeKind};
use crate::command::{Arguments, StartedNode, start_node};

/// The cell lets another node write the database.
pub const NOT_SERVED: &str = "rtdb.multi/embedded-not-served";

/// A started node and the one database it serves its host.
pub struct EmbeddedNode {
    node: StartedNode,
    attached: Attached,
}

/// The database the host's sessions reach by `name`, held in use on this node.
struct Attached {
    name: String,
    /// The name the node's catalog attaches it under (`catalog_name`).
    catalog: String,
    scope: ServingScope,
    _in_use: InUse,
}

impl EmbeddedNode {
    /// Starts the node `arguments` describe, serving `configuration`, and attaches the database `name`.
    pub async fn open(arguments: &Arguments, configuration: NodeConfiguration, name: &str, runtime_clock: &'static dyn rtdb_budget::runtime::HostClock) -> Result<Self> {
        rtdb_cell::deployment_name::validate_deployment_name(name)?;
        let node = start_node(arguments, configuration, runtime_clock).await?;
        match attach(&node, name).await {
            Ok(attached) => Ok(Self { node, attached }),
            Err(error) => {
                let _ = node.kill().await;
                Err(error)
            }
        }
    }

    pub fn server(&self) -> &ServerHandle { &self.node.running.server }

    /// The database's name in the cell.
    pub fn name(&self) -> &str { &self.attached.name }

    /// The name sessions open the database under on this node.
    pub fn catalog(&self) -> &str { &self.attached.catalog }

    pub fn serving_scope(&self) -> &ServingScope { &self.attached.scope }

    /// Releases the database, then drains the node: it hands the database to a successor, or parks it.
    pub async fn shutdown(self) -> Result<()> {
        let Self { node, attached } = self;
        drop(attached);
        node.shutdown().await
    }
}

async fn attach(node: &StartedNode, name: &str) -> Result<Attached> {
    let agent = &node.running.agent;
    let db_id = match bound(&node.registers, agent.pool(), name).await? {
        Some(db_id) => db_id,
        None => create(node, name).await?,
    };
    let scope = match agent.residency().wake(db_id, WakeKind::Demand).await? {
        Verdict::Accept { scope } => scope,
        verdict => return Err(not_served(name, &format!("{verdict:?}"))),
    };
    let in_use = agent.residency().use_holding(db_id).ok_or_else(|| not_served(name, "it moved during activation"))?;
    Ok(Attached { name: name.to_owned(), catalog: catalog_name(db_id), scope, _in_use: in_use })
}

/// The database `name` binds in `pool`.
async fn bound(registers: &Registers, pool: &Pool, name: &str) -> Result<Option<LineageDbId>> {
    Ok(match registers.names().name(pool, name).await?.map(|observed| observed.value) {
        Some(NameRecord::Bound { db, .. }) => Some(LineageDbId(db.0)),
        _ => None,
    })
}

/// Creates `name` in the node's pool. A create another process won first answers the
/// database it bound.
async fn create(node: &StartedNode, name: &str) -> Result<LineageDbId> {
    let request = admin::CreateDeploymentRequest { deployment: name.to_owned(), database_id: None };
    match node.running.lifecycle.create_deployment(request).await {
        Ok(deployment) => uuid::Uuid::from_slice(&deployment.database_id).map(LineageDbId)
            .map_err(|_| Anomaly::fault("rtdb.multi/database-id", "The pool answered a malformed database id")),
        Err(error) if error.code == "rtdb/name-taken" => bound(&node.registers, node.running.agent.pool(), name).await?
            .ok_or_else(|| not_served(name, "another pool binds the name")),
        Err(error) => Err(error),
    }
}

fn not_served(name: &str, why: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, NOT_SERVED, format!("This node does not serve {name}: {why}"))
}
