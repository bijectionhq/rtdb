//! Who keeps the served claims of a process, and how long a position stays served on one.
//!
//! A pool member keeps its claims in its own journal ([`Revocations`]). A read follower and an analytical reader write no log, so
//! they ask a node of their pool, which confirms the position in the log itself and keeps the claim in its journal.
use std::{sync::Arc, time::Duration};

use bijection_effects::Monotonic;
use futures::future::BoxFuture;
use rtdb_clock::held::HeldSince;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_value::error::Result;

use crate::served::{Revocations, served_step::{self, Lease}};

/// How long a reader serves a position on one answer of a pool node, from before it asked.
/// The claim itself outlives this: the node keeps it until the end of the log settles it.
pub const SERVED_CLAIM_LEASE: Duration = Duration::from_secs(30);

/// How long a position stays served once its claim is kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServedStanding {
    /// This process keeps the claim itself, or the position needs none.
    Kept,
    /// A pool node keeps the claim: the reader stops serving the position [`SERVED_CLAIM_LEASE`] after it asked, a
    /// host suspend included, unless it asks again.
    Asked(HeldSince),
}

impl ServedStanding {
    pub fn lapsed(self, clock: &dyn Monotonic) -> bool {
        served_step::lapsed(match self {
            Self::Kept => Lease::Permanent,
            Self::Asked(asked) => Lease::Asked(asked.until(SERVED_CLAIM_LEASE, clock)),
        })
    }
}

/// The nodes of a reader's pool, which keep its claims.
pub trait PoolClaims: Send + Sync {
    /// Returns once a node of the pool confirmed that `position` of `db` is committed, and holds the claim on it in its journal.
    /// Asking again for a claim already held adds nothing, so a lost reply is asked again.
    fn keep(&self, db: DatabaseId, position: Lsn) -> BoxFuture<'_, Result<()>>;
}

/// Who keeps the claims this process raises: closed, by the role its certificate names.
#[derive(Clone)]
pub enum ClaimKeeper {
    /// A pool member keeps its own journal.
    Own(Arc<Revocations>),
    /// A read follower or an analytical reader writes nothing and asks a node of its pool.
    Pool(Arc<dyn PoolClaims>),
}

impl ClaimKeeper {
    /// Keeps a claim on `position` of `db` before a reader shows it. A refused position is not shown.
    pub async fn serve(&self, clock: &dyn Monotonic, db: DatabaseId, position: Lsn) -> Result<ServedStanding> {
        // Before its first record a database shows nothing that a loss can take back.
        if !served_step::requires_keeper(position.0) { return Ok(ServedStanding::Kept); }
        match self {
            Self::Own(journal) => journal.serve_position(db, position).await.map(|()| ServedStanding::Kept),
            Self::Pool(pool) => {
                let asked = HeldSince::now(clock);
                pool.keep(db, position).await?;
                Ok(ServedStanding::Asked(asked))
            }
        }
    }
}
