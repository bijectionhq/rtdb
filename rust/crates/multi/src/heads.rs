//! The adapter's batched head read (`rtdb.adapter.v1.heads`) on a node, for databases of any pool of its cell.
//!
//! Each database is resolved by its `named/` hint, confirmed by its `route/` and `name/` records, authorized as a read
//! of its name, and answered from its head register: a parked or ended head from the register alone, an awake one with
//! its writer's seal of the segment tip, taken by this node's own writer when it holds the segment and otherwise by one
//! keeper read. Nothing is sealed, so no database wakes, and nothing marks a database in use, so a read every second
//! keeps none awake. The cost is four register reads and at most one keeper read per database asked.

use std::sync::{Arc, OnceLock, Weak};

use bytes::Bytes;
use futures::{StreamExt, stream};
use logkeeper_contract::{BatchSeal, EndCause, Head, Lsn, SegmentGenesis, SegmentRef, Versioned};
use rtdb_adapter::proto::{self, Empty, head_evidence::Head as Kind, refusal::{GoneCause, Reason}};
use rtdb_adapter::{HeadsBackend, Outcome as Reply, gone, seal_evidence::seal_evidence};
use rtdb_auth::{DatabaseAccess, Principal, SessionIdentity};
use rtdb_cell::Logs;
use rtdb_cell::seam::Fut;
use rtdb_db::WriterSeal;
use rtdb_directory::{Cell, Db, Registers};
use rtdb_log::{DatabaseLog, log_error};
use rtdb_types::{Anomaly, Result};

use crate::lifecycle_api::{gone_for, refusal};

/// How many databases of one read are answered at once.
const IN_FLIGHT: usize = 32;

/// The most seals one awake head's path carries; a client continues from the last.
pub const MAX_PATH: usize = 1024;

/// The writers this node holds, which seal their own tips with no keeper round.
pub trait LocalTips: Send + Sync {
    /// The tip seal of `db`'s writer on this node, without marking the database in use; `None` where this node does not
    /// write it.
    fn tip(&self, db: Db) -> Fut<'_, Option<WriterSeal>>;
}

/// The node's route for the heads read. The writers it asks first are attached once the node's agent is built.
pub struct NodeHeads {
    registers: Registers,
    logs: Arc<dyn Logs>,
    cell: Cell,
    local: OnceLock<Weak<dyn LocalTips>>,
}

impl NodeHeads {
    pub fn new(registers: Registers, logs: Arc<dyn Logs>, cell: Cell) -> Arc<Self> {
        Arc::new(Self { registers, logs, cell, local: OnceLock::new() })
    }

    /// The writers this node holds; until attached, every awake head is read from its keepers.
    pub fn attach(&self, local: Weak<dyn LocalTips>) {
        let _ = self.local.set(local);
    }

    async fn local_tip(&self, db: Db) -> Option<WriterSeal> {
        let local = self.local.get()?.upgrade()?;
        local.tip(db).await.ok().flatten()
    }

    /// `query`'s evidence for `principal`: its head, or the refusal of that database alone.
    async fn answer(&self, principal: &Principal, query: &proto::HeadQuery) -> proto::HeadEvidence {
        let (version, head) = match self.read(principal, query).await {
            Ok(Ok((version, head))) => (version, head),
            Ok(Err(reason)) => (0, refused(reason)),
            Err(error) => (0, refused(refusal(&error))),
        };
        proto::HeadEvidence { database_id: query.database_id.clone(), version, head: Some(head) }
    }

    async fn read(&self, principal: &Principal, query: &proto::HeadQuery) -> Result<std::result::Result<(u64, Kind), Reason>> {
        let db = Db(uuid::Uuid::from_slice(&query.database_id)
            .map_err(|_| Anomaly::incorrect("rtdb.multi/database-id", "A database id is 16 bytes"))?);
        let Some(named) = self.registers.named_records().named(&self.cell, db).await? else {
            return Ok(Err(gone(GoneCause::Unspecified)));
        };
        let name = named.value.name.clone();
        if principal.authorize_database(&name, DatabaseAccess::Read).is_err() {
            return Ok(Err(Reason::Unauthorized(Empty {})));
        }
        let Some(route) = self.registers.routes().route(&self.cell, &name).await? else {
            return Ok(Err(gone(GoneCause::Dropped)));
        };
        let pool = route.value.pool;
        let state = self.registers.names().name(&pool, &name).await?.map(|observed| observed.value);
        if state.as_ref().and_then(|state| state.serving()) != Some(db) {
            return Ok(Err(gone_for(Some((db, &named.value)), state)));
        }
        let log = self.logs.of(&pool)?.database(db.0);
        let head = log.head().await.map_err(log_error)?;
        Ok(Ok((head.version.0, self.evidence(&log, db, head, query.since_last).await?)))
    }

    async fn evidence(&self, log: &DatabaseLog, db: Db, head: Versioned<Head>, since_last: Option<u64>) -> Result<Kind> {
        Ok(match head.value {
            Head::Hot { segment, genesis, .. } => {
                let local = match since_last {
                    None => self.local_tip(db).await.filter(|tip| tip.genesis.id() == segment),
                    Some(_) => None,
                };
                let (seal, path) = match local {
                    Some(tip) => (tip.seal, Vec::new()),
                    None => keeper_seals(log, &genesis, since_last).await?,
                };
                Kind::Awake(proto::AwakeHead {
                    sealed: Some(seal_evidence(&genesis, seal.as_ref(), proto::SealKind::Covering)),
                    path: path.iter().map(seal_bytes).collect(),
                })
            }
            Head::Cold { root, through, chain, basis, last_masking } => Kind::Parked(proto::ParkedHead {
                through: through.0,
                chain: Bytes::copy_from_slice(&chain),
                root,
                basis: basis_bytes(&basis),
                last_masking: last_masking.0,
            }),
            Head::End { end, root, chain, basis, cause, last_masking } => Kind::Ended(proto::EndedHead {
                end: end.0,
                chain: Bytes::copy_from_slice(&chain),
                root,
                basis: basis_bytes(&basis),
                last_masking: last_masking.0,
                cause: Some(ended(cause)),
            }),
        })
    }
}

/// The newest seal of `genesis`'s segment, and with `since_last` the path of seals from there to it, in one keeper read.
async fn keeper_seals(log: &DatabaseLog, genesis: &SegmentGenesis, since_last: Option<u64>) -> Result<(Option<BatchSeal>, Vec<BatchSeal>)> {
    let segment = SegmentRef::new(genesis.clone());
    let latest = || async { log.reads.latest_seal(&segment).await.map_err(log_error) };
    let Some(since) = since_last else { return Ok((latest().await?, Vec::new())) };
    let after = Lsn(since.max(genesis.predecessor_end().0));
    let path = log.reads.seals_after(&segment, after, MAX_PATH).await.map_err(log_error)?;
    match path.last().copied() {
        Some(last) => Ok((Some(last), path)),
        None => Ok((latest().await?, Vec::new())),
    }
}

fn basis_bytes(basis: &logkeeper_contract::RootBasis) -> Bytes {
    let mut out = Vec::new();
    basis.put(&mut out);
    Bytes::from(out)
}

fn seal_bytes(seal: &BatchSeal) -> Bytes {
    let mut out = Vec::new();
    seal.put(&mut out);
    Bytes::from(out)
}

fn ended(cause: EndCause) -> proto::ended_head::Cause {
    use proto::ended_head::{Cause, Lost, Moved, Terminal};
    let database = |db: logkeeper_contract::DbId| Bytes::copy_from_slice(&db.0.to_be_bytes());
    match cause {
        EndCause::Moved { to: (pool, db) } => Cause::Moved(Moved { pool: pool.as_str().to_owned(), database_id: database(db) }),
        EndCause::Lost { successor } => Cause::Lost(Lost {
            pool: successor.as_ref().map(|(pool, _)| pool.as_str().to_owned()),
            successor_database_id: successor.map(|(_, db)| database(db)),
        }),
        EndCause::Terminal { last, memo } => Cause::Terminal(Terminal {
            last_genesis: last.map(|genesis| Bytes::from(genesis.bytes())).unwrap_or_default(),
            memo,
        }),
    }
}

fn refused(reason: Reason) -> Kind {
    Kind::Refusal(proto::Refusal { reason: Some(reason), recorded_cut: None })
}

/// [`NodeHeads`] for one authenticated principal.
struct BoundHeads {
    heads: Arc<NodeHeads>,
    principal: Arc<Principal>,
}

#[async_trait::async_trait]
impl HeadsBackend for BoundHeads {
    async fn heads(&self, queries: Vec<proto::HeadQuery>) -> Reply<Vec<proto::HeadEvidence>> {
        Ok(stream::iter(&queries)
            .map(|query| self.heads.answer(&self.principal, query))
            .buffered(IN_FLIGHT)
            .collect::<Vec<_>>()
            .await)
    }
}

impl std::fmt::Debug for NodeHeads {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("NodeHeads").field("cell", &self.cell).finish_non_exhaustive()
    }
}

/// `NodeHeads` behind an `Arc`, as the Flight listener holds its route.
#[derive(Debug)]
pub struct HeadsRoute(pub Arc<NodeHeads>);

impl rtdb_flight_sql::AdapterHeadsRoute for HeadsRoute {
    fn bind(&self, principal: Arc<Principal>) -> Box<dyn HeadsBackend> {
        Box::new(BoundHeads { heads: Arc::clone(&self.0), principal })
    }
}

#[cfg(test)]
mod tests;
