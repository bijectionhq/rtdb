//! A request to the pool that holds a database: arm this work of it.
//!
//! A node may write only its own pool's queue. So a due that follows a database is asked for in the pool that holds the
//! database, and that pool writes it. The request names the database, the database it is made for and the work, and no
//! more: no time, no payload and no result. The pool that is asked makes each due from its own records, as its own code
//! would arm it, and it decides from its own records who may ask ([`crate::maintenance::asked_step::may_ask`]).
//!
//! What the head of a database names is never asked for: automatic row expiry and
//! staged indexes. An adoption arms every one of these in the new pool before the route names it, so a copy in a pool that
//! the database left is only a copy.

#[path = "asked_dues_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod asked_dues_step;

use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use asked_dues_step::{Debt, Follow, Ledger, Work};
use crate::maintenance::database_dues::DatabaseDue;
use rtdb_history::attachment::due::{AfterErase, AfterErasePurpose, HoldFenceClose, ScopeJobDue};
use crate::maintenance::due_queue::{DueKind, DueMarker};

/// The most work one request names. A caller with more sends more than one.
pub const WORKS_PER_REQUEST: usize = 64;

/// What a node asks a node of another pool of its cell.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AskedDues {
    pub database: Db,
    /// The database that the request is made for: `database` itself for a pool that it left, and otherwise the relative
    /// whose head the asking pool holds.
    pub asker: Db,
    pub works: Vec<AskedWork>,
}

/// The closed set of work that one pool may ask of another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum AskedWork {
    /// The database's erase job.
    Erase,
    Collect,
    Maintain,
    /// A follow-up of the erase at `position`.
    AfterErase { position: u64, purpose: AskedFollowUp },
    /// The close of the holds that the database issued.
    CloseHold,
    /// The hold lease of the database, which an eraser of its family waits for.
    SettleHoldLease,
}

/// [`AfterErasePurpose`] without its times and its cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum AskedFollowUp {
    ReviewArchive,
    RouterRetirement,
    RewriteCondemned { issuer: Uuid },
    DestroyFrames { member: Uuid },
}

impl AskedFollowUp {
    fn purpose(self) -> Follow<Uuid> {
        match self {
            Self::ReviewArchive => Follow::ReviewArchive,
            Self::RouterRetirement => Follow::RouterRetirement,
            Self::RewriteCondemned { issuer } => Follow::RewriteCondemned(issuer),
            Self::DestroyFrames { member } => Follow::DestroyFrames(member),
        }
    }

    /// The database whose ledger holds the erase that `database` follows up.
    pub fn issuer(self, database: Db) -> Uuid {
        asked_dues_step::issuer(database.0, self.purpose())
    }

    /// The follow-up that this pool owes at `due`, a time from its own ledger.
    pub fn owed(self, database: Db, cell: &Cell, position: u64, due: Timestamp) -> AfterErase {
        match asked_dues_step::owed(database.0, self.purpose(), due.0) {
            Debt::ReviewArchive(id) => AfterErase::review_archive(id, position),
            Debt::RouterRetirement(id) => AfterErase::router_retirement(id, position),
            Debt::RewriteCondemned { issuer, reader, due } =>
                AfterErase::rewrite_condemned(issuer, position, reader, cell.as_str().to_owned(), Timestamp(due)),
            Debt::DestroyFrames { issuer, member, due } => AfterErase::destroy_frames(issuer, position, member, Timestamp(due)),
        }
    }
}

fn asked_follow_up(after: AfterErase) -> AskedWork {
    let entry = match after.purpose {
        AfterErasePurpose::ReviewArchive { turn } => Ledger::ReviewArchive(turn),
        AfterErasePurpose::RouterRetirement => Ledger::RouterRetirement,
        AfterErasePurpose::RewriteCondemned { issuer, .. } => Ledger::RewriteCondemned(issuer),
        AfterErasePurpose::DestroyFrames { member, .. } => Ledger::DestroyFrames(member),
    };
    let (position, purpose) = asked_dues_step::asked_at(after.position, entry);
    let purpose = match purpose {
        Follow::ReviewArchive => AskedFollowUp::ReviewArchive,
        Follow::RouterRetirement => AskedFollowUp::RouterRetirement,
        Follow::RewriteCondemned(issuer) => AskedFollowUp::RewriteCondemned { issuer },
        Follow::DestroyFrames(member) => AskedFollowUp::DestroyFrames { member },
    };
    AskedWork::AfterErase { position, purpose }
}

impl DatabaseDue {
    /// What to ask for in the place of this due. `None` for one that the head of its database names.
    pub(crate) fn asked(&self) -> Result<Option<AskedWork>> {
        let work = asked_dues_step::request_for(self.marker.kind).map_err(|()| Anomaly::from_code(
            rtdb_cell_registers::errors::DUE_KEY, format!("{} does not follow its database", self.marker.key()),
        ))?;
        Ok(match work {
            Some(Work::Erase) => Some(AskedWork::Erase),
            Some(Work::Collect) => Some(AskedWork::Collect),
            Some(Work::Maintain) => Some(AskedWork::Maintain),
            Some(Work::CloseHold) => Some(AskedWork::CloseHold),
            Some(Work::SettleHoldLease) => Some(AskedWork::SettleHoldLease),
            Some(Work::AfterErase) => Some(asked_follow_up(self.after_erase()?)),
            None => None,
        })
    }

    /// The due of one database that a pool arms for itself, at once.
    pub fn now(pool: &Pool, db: Db, kind: DueKind, armed_by: &str) -> Self {
        Self::new(DueMarker::of_db(pool.clone(), asked_dues_step::immediate(), kind, db), armed_by)
    }

    /// One item keyed by the erase, what is owed and its owner, with its payload in the body (SHARD-v2 R52, R53).
    pub fn follow_up(pool: &Pool, after: &AfterErase, armed_by: &str) -> Result<Self> {
        let payload = serde_json::to_string(after).map_err(|error| Anomaly::from_code(
            rtdb_cell_registers::errors::DUE_KEY, format!("An erase follow-up does not encode: {error}"),
        ))?;
        Ok(Self::named(DueMarker::after_erase(pool.clone(), Db(after.database), after), armed_by, payload))
    }

    /// The invitation of an issuer to judge its standing holds. An earlier time replaces a later one.
    pub fn close_hold(pool: &Pool, at_micros: i64, scope: &ScopeJobDue, armed_by: &str) -> Result<Self> {
        let payload = serde_json::to_string(scope).map_err(|error| Anomaly::from_code(
            rtdb_cell_registers::errors::DUE_KEY, format!("A scoped-erase job does not encode: {error}"),
        ))?;
        let marker = DueMarker::scope_job(pool.clone(), crate::maintenance::pacing::pacing_millis(at_micros), scope);
        Ok(Self::named(marker, armed_by, payload).advancing())
    }

    /// [`Self::close_hold`] for `issuer`, at once.
    pub fn close_holds_of(pool: &Pool, issuer: Db, armed_by: &str) -> Result<Self> {
        Self::close_hold(pool, asked_dues_step::immediate(), &ScopeJobDue::HoldFenceClose(HoldFenceClose(issuer.0)), armed_by)
    }
}

/// How a node reaches the queues that it may not write.
#[async_trait::async_trait]
pub trait PoolDues: Send + Sync {
    /// The cell and the pool whose queue this node writes itself.
    fn own(&self) -> (&Cell, &Pool);

    /// The pool that holds `database`'s head, or `None` before its birth.
    async fn holder(&self, database: Db) -> Result<Option<Pool>>;

    /// Asks a node of `pool`. It answered `Ok` only if every due that it owes for `asked` is armed there.
    async fn ask(&self, pool: &Pool, asked: &AskedDues) -> Result<()>;
}
