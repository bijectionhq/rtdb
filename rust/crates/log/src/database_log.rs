//! The roles of Logkeeper's log one database is written and read through, bound to the database's address.

use std::sync::Arc;

use logkeeper_contract::{
    Checkpoint, Clock, DbRef, Digest32, Head, Heads, IdentityVerifier, Lsn, Maintenance, ReadResult, Reads, Refusal, Scope,
    Versioned, fork_chain,
};
use uuid::Uuid;

use crate::{LogLimits, address};

/// One pool's log, as one node holds it: the four roles of the pool's log handle, the verifier every head read through
/// it is checked under, and the cell's limits its databases are written under.
#[derive(Clone)]
pub struct PoolLog {
    pub heads: Arc<dyn Heads>,
    pub reads: Arc<dyn Reads>,
    pub maintenance: Arc<dyn Maintenance>,
    pub clock: Arc<dyn Clock>,
    pub verifier: Arc<dyn IdentityVerifier>,
    /// `None` on a log the node was given no limits for.
    pub limits: Option<LogLimits>,
    pub scope: Scope,
}

impl PoolLog {
    /// `scope`'s pool, through `log`, the pool's handle.
    pub fn new<L>(log: Arc<L>, verifier: Arc<dyn IdentityVerifier>, limits: Option<LogLimits>, scope: Scope) -> Self
    where
        L: Heads + Reads + Maintenance + Clock + 'static,
    {
        Self {
            heads: Arc::clone(&log) as Arc<dyn Heads>,
            reads: Arc::clone(&log) as Arc<dyn Reads>,
            maintenance: Arc::clone(&log) as Arc<dyn Maintenance>,
            clock: log as Arc<dyn Clock>,
            verifier,
            limits,
            scope,
        }
    }

    /// The log of the pool's database `db`: where a database's address is built.
    pub fn database(&self, db: Uuid) -> DatabaseLog {
        DatabaseLog {
            heads: Arc::clone(&self.heads),
            reads: Arc::clone(&self.reads),
            maintenance: Arc::clone(&self.maintenance),
            clock: Arc::clone(&self.clock),
            verifier: Arc::clone(&self.verifier),
            limits: self.limits,
            db: address::db_ref(&self.scope, db),
        }
    }
}

/// One database's log: the four roles of the pool's log handle, the verifier every head read through it is checked
/// under, and the cell's limits it is written under ([`PoolLog::database`]).
#[derive(Clone)]
pub struct DatabaseLog {
    pub heads: Arc<dyn Heads>,
    pub reads: Arc<dyn Reads>,
    pub maintenance: Arc<dyn Maintenance>,
    pub clock: Arc<dyn Clock>,
    pub verifier: Arc<dyn IdentityVerifier>,
    /// `None` on a log the node was given no limits for.
    pub limits: Option<LogLimits>,
    pub db: DbRef,
}

impl DatabaseLog {
    /// `db` of `scope`'s pool, through `log`, the pool's handle.
    pub fn open<L>(log: Arc<L>, verifier: Arc<dyn IdentityVerifier>, limits: Option<LogLimits>, scope: &Scope, db: Uuid) -> Self
    where
        L: Heads + Reads + Maintenance + Clock + 'static,
    {
        PoolLog::new(log, verifier, limits, scope.clone()).database(db)
    }

    /// The pool this database lives in, through the same handle.
    pub fn pool(&self) -> PoolLog {
        PoolLog {
            heads: Arc::clone(&self.heads),
            reads: Arc::clone(&self.reads),
            maintenance: Arc::clone(&self.maintenance),
            clock: Arc::clone(&self.clock),
            verifier: Arc::clone(&self.verifier),
            limits: self.limits,
            scope: self.scope(),
        }
    }

    /// Another database of the same pool, through the same handle: a fork child, or a declared loss's successor.
    pub fn sibling(&self, db: Uuid) -> Self {
        self.pool().database(db)
    }

    pub fn database(&self) -> Uuid {
        address::database(&self.db)
    }

    pub fn scope(&self) -> Scope {
        Scope { cell: self.db.cell.clone(), pool: self.db.pool.clone() }
    }

    /// A linearizable read of the head register: `NotFound` if it was never created.
    pub async fn head(&self) -> ReadResult<Versioned<Head>> {
        self.reads.head(&self.db).await?.ok_or(Refusal::NotFound)
    }

    /// Checks a head of this database as read ([`Head::check_basis`]), each checkpoint's evidence under the verifier.
    /// The head carries its own root bytes, which the basis names by digest, so nothing is fetched.
    pub fn check_head(&self, head: &Head) -> ReadResult<()> {
        head.check_basis(&self.db, self.verifier.as_ref(), None)
    }
}

/// The `Hot` head a fork child wakes to continues its parent checkpoint `parent` capped at `cap`: the chain its genesis
/// starts at, seeded by the parent checkpoint and the cap, and the last masking position it inherits, the lower of the
/// parent checkpoint's and the cap.
pub fn fork_child(parent: &Checkpoint, cap: Lsn) -> (Lsn, Digest32, Lsn) {
    (cap, fork_chain(parent, cap), Lsn(parent.last_masking.0.min(cap.0)))
}
