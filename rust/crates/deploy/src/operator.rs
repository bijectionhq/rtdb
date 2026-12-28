//! What an operator does to a cell: calls to Control's operator listener, statements recorded in the cell's registers, and a
//! look at one head.
//!
//! Each opens the identity or the media that it needs. A caller names no crate of the cell, no server, no network and no
//! certificate, only what is exported here.

use std::path::Path;
use std::sync::Arc;

use rtdb_cell::peer::{own_cell, own_pool};
use rtdb_cell_registers::grant_roots::GrantRoots;
use rtdb_cell_registers::records::{Cell, ControlRecords, NodeId, Pool};
use rtdb_cell_registers::timing::{ACT_TIMEOUT, wall_millis};
use rtdb_effects::Effects;
use rtdb_head_look::{AskedHead, BirthLook, HeadReport, told_end::NamedPlace};
use rtdb_identity_records::PoolAddress;
use rtdb_net::MemberNetwork;
use rtdb_value::error::Result;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::deployment::{Deployment, IdentitySource};
use crate::providers::{self, Bound};
use crate::secret::Environment;

pub mod failover_region;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operator_w41_step;
use operator_w41_step::{Told, word_of};

pub use rtdb_adapter_services::admin::root_admin::OperatorDialer;
pub use rtdb_cell::admin::{PoolPopulation, Reply, Request, RevisionSet};
pub use rtdb_cell::peer::parse_db_id;
pub use rtdb_cell_registers::records::StoreAdmissionRecord;

/// Dials the operator listeners of a cell with the operator's own identity from `source`, under the anchors at `trust`.
pub async fn dial(trust: &Path, source: &IdentitySource, environment: &Environment, effects: &Effects) -> Result<OperatorDialer> {
    let identity = providers::open_operator(trust, source, environment, effects).await?;
    let network = Arc::new(MemberNetwork::new(effects.monotonic().clone()));
    Ok(OperatorDialer::new(network, identity, ACT_TIMEOUT, Arc::clone(effects.wall())))
}

/// The head that a look reads: Logkeeper's registers bucket, and the database by its text.
#[derive(Clone, Copy, Debug)]
pub struct Head<'a> {
    pub bucket: &'a str,
    pub region: &'a str,
    pub cell: &'a str,
    pub domain: &'a str,
    pub database: &'a str,
}

impl Head<'_> {
    fn asked(&self) -> Result<AskedHead> { AskedHead::new(self.cell, self.domain, parse_db_id(self.database)?) }
}

/// What a look answers, and the exit code of a program that prints it.
#[derive(Debug)]
pub struct Answer<R> {
    pub report: R,
    pub exit_code: u8,
}

/// Reads `head` with the caller's own AWS credentials, and asks no pool and no node. The caller can name the version and the
/// position that it was told.
pub async fn look_at_head(
    head: Head<'_>, head_version: Option<u64>, position: Option<u64>, environment: &Environment, effects: &Effects,
) -> Result<Answer<HeadReport>> {
    let named = NamedPlace { head_version, position };
    let looked = providers::look_at_head(head.bucket, head.region, &head.asked()?, named, environment, effects).await?;
    Ok(Answer { report: looked.report, exit_code: looked.exit_code })
}

/// Reads the birth of the database of `head` as its first writer signed it, and nothing else that the head holds.
pub async fn look_at_birth(head: Head<'_>, environment: &Environment, effects: &Effects) -> Result<Answer<Value>> {
    let looked = providers::look_at_signed_birth(head.bucket, head.region, &head.asked()?, environment, effects).await?;
    Ok(Answer { report: birth_report(head.database, &looked)?, exit_code: looked.exit_code() })
}

fn birth_report(database: &str, looked: &BirthLook) -> Result<Value> {
    Ok(match looked {
        BirthLook::Signed(birth) => json!({
            "answer": word_of(Told::Signed), "database_id": database,
            "birth_evidence": rtdb_storage_encoding::ordered_hex::hex_bytes(
                &rtdb_adapter_services::protocol::seal_evidence::birth_evidence_bytes(birth)?,
            ),
        }),
        BirthLook::Unsigned => json!({ "answer": word_of(Told::Unsigned) }),
        BirthLook::NeverBorn => json!({ "answer": word_of(Told::NeverBorn) }),
        BirthLook::Unreadable { because } => json!({ "answer": word_of(Told::Unreadable), "because": because }),
    })
}

/// Provisions or rotates the wrapped key that a pool signs its due tickets under. The key lies in the key home of the storage
/// domain of `deployment`, which must be the pool's before the key is stored and still once it is.
pub async fn activate_due_signing_key(
    deployment: &Deployment, cell: &str, pool: &str, version: u64, effects: &Effects,
) -> Result<()> {
    let scope = PoolAddress::new(cell, pool)?;
    let pool = own_pool(&scope)?;
    let bound = Bound::open(deployment, effects.clone()).await?;
    let space = providers::register_store(&bound).await?;
    let records = ControlRecords::new(space.clone());
    let opened = deployment.binding()?;
    records.confirm_pool_domain(&pool, &opened).await?;
    let keys = providers::key_home(&bound).await?.due_signing_keys(&scope.cell, &scope.pool)?;
    GrantRoots::new(space, own_cell(&scope))
        .activate_signer(&pool, version, &keys, records.confirm_pool_domain(&pool, &opened)).await
}

/// Open the scoped client before loading the operator seed.
pub async fn log_admin(
    deployment: &Deployment, file: &Path, cell: &str, effects: &Effects,
) -> Result<rtdb_log::StoreAdmin> {
    let bound = Bound::open(deployment, effects.clone()).await?;
    let (scope, connection) = providers::PoolConnection::open(&bound, file).await?;
    if scope.cell.as_str() != cell { return Err(rtdb_log::StorageRefusal::Unauthorized.anomaly()); }
    connection.cluster.admin().await.map_err(rtdb_log::StorageRefusal::anomaly)
}

/// Signs with the operator's key at `seed` that `store` of `keeper` was destroyed, and keeps that word for the nodes of `cell`.
pub async fn attest_destroyed_store(
    admin: rtdb_log::StoreAdmin, deployment: &Deployment, cell: &str, keeper: Uuid, store: Uuid, seed: &Path,
) -> Result<()> {
    providers::attest_destroyed_store(admin, deployment, cell, keeper, store, seed).await
}

/// Records an operator's statement that what the logs of an ended node still held is given up.
pub async fn give_up_node_logs(
    deployment: &Deployment, cell: &str, pool: &str, node: &str, statement: &str, effects: &Effects,
) -> Result<()> {
    let records = control_records(deployment, effects).await?;
    records.give_up_node_logs(&Cell::new(cell), &Pool::new(pool), &NodeId::new(node), statement, wall_millis(effects.wall().as_ref())).await
}

async fn control_records(deployment: &Deployment, effects: &Effects) -> Result<ControlRecords> {
    let bound = Bound::open(deployment, effects.clone()).await?;
    Ok(ControlRecords::new(providers::register_store(&bound).await?))
}
