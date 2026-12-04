//! The adapter's batched head read (`rtdb.adapter.v1.heads`) on a node, for databases of any pool of its cell.
//!
//! Each database is resolved by its `named/` hint, confirmed by its `route/` and `name/` records, authorized as a read
//! of its name, and answered from its head register, read for all of one pool's databases in one `Reads::heads`: a
//! parked or ended head from the register alone, an awake one with its writer's seal of the segment tip, taken by this
//! node's own writer when it holds the segment and otherwise by one keeper read. Nothing is sealed, so no database
//! wakes, and nothing marks a database in use, so a read every second keeps none awake. The cost is four register reads
//! and at most one keeper read per database asked.

use std::sync::{Arc, OnceLock, Weak};

use bytes::Bytes;
use futures::{StreamExt, stream};
use logkeeper_contract::{BatchSeal, DbRef, EndCause, Head, Lsn, Refusal, SegmentGenesis, SegmentId, SegmentRef, Versioned};
use rtdb_adapter_server::protocol::proto::{self, Empty, head_evidence::Head as Kind, refusal::{GoneCause, Reason}};
use rtdb_adapter_server::protocol::{HeadsBackend, Outcome as Reply, gone, seal_evidence::seal_evidence};
use rtdb_session::auth::{CurrentWorkloadScope, DatabaseAccess, Principal, SessionIdentity, WorkloadScopeLookup};
use rtdb_cell::Logs;
use rtdb_cell::seam::Fut;
use rtdb_types::writer_seal::WriterSeal;
use rtdb_store::directory::{Cell, Db, Pool, Registers};
use rtdb_log::{DatabaseLog, log_error};
use rtdb_types::{Anomaly, Result};

use crate::lifecycle_api::{gone_for, refusal};

mod pool_watch;

/// How many databases of one read are answered at once.
const IN_FLIGHT: usize = 32;

/// The most seals one awake head's path carries; a client continues from the last.
pub const MAX_PATH: usize = 1024;

/// The writers this node holds, which seal their own tips with no keeper round.
pub trait LocalTips: Send + Sync {
    /// The tip seal of `db`'s writer on this node, without marking the database in use; `None` where this node does not
    /// write it.
    fn tip(&self, db: Db) -> Fut<'_, Option<WriterSeal>>;

    fn writer_epoch(&self, db: Db, segment: SegmentId) -> Fut<'_, Option<u64>>;

    /// Checks the scope through the serving seat, or returns `false` when there is no local seat.
    fn check_scope(&self, db: Db, pool: Pool, writer_epoch: u64) -> Fut<'_, bool>;
}

/// The node's route for the heads read. The writers it asks first are attached once the node's agent is built.
pub struct NodeHeads {
    registers: Registers,
    logs: Arc<dyn Logs>,
    cell: Cell,
    local: OnceLock<Weak<dyn LocalTips>>,
    pool_watch: OnceLock<pool_watch::PoolWatch>,
}

impl NodeHeads {
    pub fn new(registers: Registers, logs: Arc<dyn Logs>, cell: Cell) -> Arc<Self> {
        Arc::new(Self { registers, logs, cell, local: OnceLock::new(), pool_watch: OnceLock::new() })
    }

    /// The writers this node holds; until attached, every awake head is read from its keepers.
    pub fn attach(&self, local: Weak<dyn LocalTips>) {
        let _ = self.local.set(local);
    }

    async fn local_tip(&self, db: Db) -> Option<WriterSeal> {
        let local = self.local.get()?.upgrade()?;
        local.tip(db).await.ok().flatten()
    }

    /// Each query's evidence for `principal`, in query order: its head, or the refusal of that database alone. The head
    /// registers of one pool's databases are read in one `Reads::heads`.
    async fn answer(&self, principal: &Principal, queries: Vec<proto::HeadQuery>, writer_epoch: Option<u64>) -> Vec<proto::HeadEvidence> {
        let resolved: Vec<_> = stream::iter(queries.iter().cloned())
            .map(|query| async move {
                match self.resolve(principal, &query.database_id, None).await {
                    Ok(resolved) => resolved,
                    Err(error) => Err(refusal(&error)),
                }
            })
            .buffered(IN_FLIGHT)
            .collect()
            .await;
        let mut pools: Vec<(Pool, Vec<usize>)> = Vec::new();
        for (index, resolved) in resolved.iter().enumerate() {
            let Ok((_, pool)) = resolved else { continue };
            match pools.iter_mut().find(|(known, _)| known == pool) {
                Some((_, indices)) => indices.push(index),
                None => pools.push((pool.clone(), vec![index])),
            }
        }
        let mut heads: Vec<Option<std::result::Result<Versioned<Head>, Reason>>> = queries.iter().map(|_| None).collect();
        for (pool, indices) in pools {
            let log = match self.logs.of(&pool) {
                Ok(log) => log,
                Err(error) => {
                    for index in indices { heads[index] = Some(Err(refusal(&error))); }
                    continue;
                }
            };
            let dbs: Vec<DbRef> = indices.iter()
                .filter_map(|&index| resolved[index].as_ref().ok().map(|(db, _)| log.database(db.0).db))
                .collect();
            for (index, head) in indices.into_iter().zip(log.reads.heads(&dbs).await) {
                heads[index] = Some(head.and_then(|head| head.ok_or(Refusal::NotFound)).map_err(|error| refusal(&log_error(error))));
            }
        }
        stream::iter(queries.into_iter().zip(resolved).zip(heads))
            .map(|((query, resolved), head)| async move {
                let answered = match (resolved, head) {
                    (Ok((db, pool)), Some(Ok(head))) => self.evidence_of(db, &pool, head, query.since_last, writer_epoch).await,
                    (Ok(_), Some(Err(reason))) | (Err(reason), _) => Err(reason),
                    (Ok(_), None) => Err(refusal(&Anomaly::fault("rtdb.multi/heads", "A resolved database's head was not read"))),
                };
                let (version, head) = match answered {
                    Ok((version, head)) => (version, head),
                    Err(reason) => (0, refused(reason)),
                };
                proto::HeadEvidence { database_id: query.database_id, version, head: Some(head) }
            })
            .buffered(IN_FLIGHT)
            .collect()
            .await
    }

    /// The database and its pool, once its name binds it there and `principal` may read it.
    async fn resolve(&self, principal: &Principal, database_id: &[u8], expected_name: Option<&str>) -> Result<std::result::Result<(Db, Pool), Reason>> {
        let db = Db(uuid::Uuid::from_slice(database_id)
            .map_err(|_| Anomaly::incorrect("rtdb.multi/database-id", "A database id is 16 bytes"))?);
        let Some(named) = self.registers.named_records().named(&self.cell, db).await? else {
            return Ok(Err(gone(GoneCause::Unspecified)));
        };
        if let Some(provisioned) = &named.value.provisioned {
            if matches!(provisioned.access, rtdb_store::directory::registers::named::TenantAccess::Hidden) {
                return Ok(Err(gone(GoneCause::Unspecified)));
            }
            if !provisioned.access.admits(principal.user_id()) {
                return Ok(Err(Reason::Unauthorized(Empty {})));
            }
        }
        let name = named.value.name.clone();
        let may_read = match expected_name {
            Some(expected) => expected == name,
            None => principal.authorize_database(&name, DatabaseAccess::Read).is_ok(),
        };
        if !may_read {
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
        Ok(Ok((db, pool)))
    }

    async fn evidence_of(
        &self, db: Db, pool: &Pool, head: Versioned<Head>, since_last: Option<u64>, writer_epoch: Option<u64>,
    ) -> std::result::Result<(u64, Kind), Reason> {
        let version = head.version.0;
        let log = self.logs.of(pool).map_err(|error| refusal(&error))?.database(db.0);
        if let Some(epoch) = writer_epoch {
            self.require_scope(&log, db, pool, epoch).await.map_err(|error| refusal(&error))?;
        }
        let evidence = self.evidence(&log, db, head, since_last).await;
        if let Some(epoch) = writer_epoch {
            self.require_scope(&log, db, pool, epoch).await.map_err(|error| refusal(&error))?;
        }
        evidence.map(|kind| (version, kind)).map_err(|error| refusal(&error))
    }

    async fn require_scope(&self, log: &DatabaseLog, db: Db, pool: &Pool, writer_epoch: u64) -> Result<()> {
        let local = self.local.get().and_then(Weak::upgrade);
        if let Some(local) = &local && local.check_scope(db, pool.clone(), writer_epoch).await? { return Ok(()); }
        let (head, epoch) = log.head_with_epoch().await.map_err(log_error)?;
        let admission = self.registers.suspensions().admission(&self.cell, db).await?;
        let local_epoch = match (&head.value, local) {
            (Head::Hot { segment, .. }, Some(local)) => local.writer_epoch(db, *segment).await?,
            _ => None,
        };
        admission.require_scope(&log.db, local_epoch.unwrap_or(epoch), writer_epoch)?;
        local_epoch.map(drop).ok_or_else(rtdb_log::no_writer)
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
    if !path.windows(2).all(|pair| pair[1].links_onto(&pair[0]) || pair[1].reseals(&pair[0])) {
        return Err(log_error(Refusal::Corrupted));
    }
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
    writer_epoch: Option<u64>,
}

#[async_trait::async_trait]
impl HeadsBackend for BoundHeads {
    async fn heads(&self, queries: Vec<proto::HeadQuery>) -> Reply<Vec<proto::HeadEvidence>> {
        Ok(self.heads.answer(&self.principal, queries, self.writer_epoch).await)
    }

    async fn pool_watch(&self, request: proto::PoolWatchRequest) -> Reply<proto::PoolWatchPage> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.poll(&self.heads, &self.principal, request).await
    }

    async fn serving_scope(&self, database_id: Bytes) -> Reply<proto::ServingScope> {
        let (db, pool) = self.heads.resolve(&self.principal, &database_id, None).await.map_err(|error| refusal(&error))??;
        let log = self.heads.logs.of(&pool).map_err(|error| refusal(&error))?.database(db.0);
        let (head, epoch) = match log.head_with_epoch().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Err(gone(GoneCause::Unspecified)),
            Err(error) => return Err(refusal(&log_error(error))),
        };
        if matches!(head.value, Head::End { .. }) { return Err(gone(GoneCause::Unspecified)); }
        Ok(proto::ServingScope::placed(
            proto::ScopeRef { database_id, writer_epoch: epoch }, pool.as_str(), self.heads.cell.as_str(),
        ))
    }
}

#[async_trait::async_trait]
impl WorkloadScopeLookup for NodeHeads {
    async fn current(&self, principal: &Principal, database: &str, database_id: [u8; 16]) -> Result<CurrentWorkloadScope> {
        let (db, pool) = self.resolve(principal, &database_id, Some(database)).await?
            .map_err(|_| Anomaly::new(rtdb_types::AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
                "The workload grant has no current database binding"))?;
        let log = self.logs.of(&pool)?.database(db.0);
        let (head, writer_epoch) = log.head_with_epoch().await.map_err(log_error)?;
        if matches!(head.value, Head::End { .. }) { return Err(log_error(Refusal::NotFound)); }
        Ok(CurrentWorkloadScope { pool: pool.to_string(), database_id: *db.0.as_bytes(), writer_epoch })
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

impl rtdb_adapter_server::AdapterHeadsRoute for HeadsRoute {
    fn bind(&self, principal: Arc<Principal>, writer_epoch: Option<u64>) -> Box<dyn HeadsBackend> {
        Box::new(BoundHeads { heads: Arc::clone(&self.0), principal, writer_epoch })
    }
}

#[cfg(test)]
mod tests;
