//! Module `cell` (IDEAL draft 4 §13): names, routes, members, timers and the lifecycle, as SPEC revision 4
//! (`docs/endgame/SPEC-r4-authority.md` in Logkeeper) §3.3 and §5 write them.
//!
//! Who writes a database is decided only by its head register, `head/<pool>/<hh>/<db>`, through Logkeeper's seal
//! (`rtdb_journal_logkeeper::log::Log`). Every lifecycle event here is one seal with a different `next`, plus the
//! create-only and CAS writes on the registers of `rtdb_directory::registers` around it:
//!
//! | Event | Head | Around it |
//! | --- | --- | --- |
//! | create | `Log::create` → `Cold{empty}` | `unbound` timer before; bind the name after; re-check the head |
//! | wake | `Cold → Hot{me}` | `awake` timer before the CAS; install and append only after it |
//! | park | `Hot → Cold{root, through = E}` | folded obligations armed before the CAS |
//! | planned move, failover | `Hot → Hot{other}` | the old writer fences first (move); `orphan` timer with the fenced segment's members and `awake` timer before the CAS |
//! | adapter handoff | `Hot{old}@v → Hot{successor}@v+1` | the old writer withdraws (storage); the successor's seal expects `v` and covers itself as a takeover does |
//! | self-seal | `Hot{S, me} → Hot{S′, me}` | the writer saw `Fenced` or lost a member; withdraw, `Won::reseal`, fresh residence |
//! | drop | `→ End{}` | `dispose` timer before; name `Dropped` after |
//! | pool move | `→ End{root, successor: B}` | B adopts the head from the `End`, binds the name; control updates the route |
//! | fork | (parent's edge and root by storage) | `fork` timer before; child `Cold{ForkRoot}`; name; close the edge |
//! | restore | hot: an append under the writer; cold: `Cold{R} → Cold{R′}` | `keep_as` forks first |
//! | declared loss | `Hot → End{successor: D′, lost}` | operator evidence, `D′` as a `DeclaredLoss` fork before the CAS |
//!
//! **Timer before decision:** any timer that covers a decision is created before that decision's CAS. Timers are
//! create-only, never seal, and never act outside their pool; a fired timer sends a request into its pool, where a
//! node does the act under the seal rules ([`timers`]).
//!
//! The registers and timers are inert (T9): every act re-reads the head it depends on, so a stale route, ring or timer
//! costs a redirect or a wasted wake, never safety.

pub mod edge;
pub mod fresh;
pub mod lifecycle;
pub mod rank;
pub mod seam;
pub mod timers;
pub mod wire;

#[cfg(test)]
mod tests;

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_directory::{ConditionalStore, Db, Expect, OUTCOME_UNKNOWN, Pool, Put, Registers};
use rtdb_identity::NodeIdentity;
use rtdb_journal_logkeeper::log::{
    BoxFuture, CellId, DbId, IdentityVerifier, Log, LogLimits, Member, PoolId,
    logkeeper::{
        self, Condition, KeeperEndpoint, KeeperPort, LogConfig, LogTier, RegisterError, RegisterStore, Tag, Transport,
        TransportPort,
    },
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

/// The head registers of every pool, as this node may use them: its own pool's to read and seal, any other pool's of
/// its domain to read (a pool move's successor reads the old pool's `End`, SPEC r4 §5.2). IAM enforces the split.
pub trait Logs: Send + Sync {
    fn of(&self, pool: &Pool) -> Result<Arc<dyn Log>>;
}

pub(crate) fn db_id(db: Db) -> DbId { DbId(db.0) }

pub(crate) fn pool_id(pool: &Pool) -> Result<PoolId> {
    PoolId::new(pool.as_str()).ok_or_else(|| Anomaly::incorrect("rtdb.multi/pool", format!("{pool} is not a pool name")))
}

/// The node's keeper transport and its certificate name different keys (`LogkeeperLogs::connect`).
pub const WRITER_KEY_MISMATCH: &str = "rtdb.multi/writer-key-mismatch";

pub(crate) fn pool_of(id: &PoolId) -> Pool { Pool::new(id.as_str()) }

/// The production log tier, through Logkeeper: heads in the node's registers store, segments on the cell's keepers over
/// mTLS with the node's certificate, written under the cell's limits.
pub struct LogkeeperLogs {
    tier: LogTier,
    transport: Arc<dyn Transport>,
}

impl LogkeeperLogs {
    /// The node's log tier. `limits.quiet_ms` must be the keepers' own `q`.
    pub fn connect(identity: &NodeIdentity, registers: &Registers, keepers: Vec<KeeperEndpoint>, limits: LogLimits) -> Result<Arc<Self>> {
        let transport = logkeeper::connect(identity, &keepers).map_err(tier_error)?;
        let port = Arc::new(TransportPort::new(Arc::clone(&transport)));
        let members = keepers.into_iter().map(|endpoint| endpoint.member).collect();
        // Fence certificates verify under the cell CA of `--trust`, the anchors peer TLS and this node's own identity
        // chain to.
        Self::over(identity, transport, port, registers, members, limits, logkeeper::ca_verifier(identity.trust()))
    }

    /// The agent seals heads as `identity.key().digest()` and Logkeeper writes geneses as `port.key()`; a node whose
    /// two disagree would lose every head it won, so it refuses to start.
    fn over(
        identity: &NodeIdentity,
        transport: Arc<dyn Transport>,
        port: Arc<dyn KeeperPort>,
        registers: &Registers,
        members: Vec<Member>,
        limits: LogLimits,
        verifier: Arc<dyn IdentityVerifier>,
    ) -> Result<Arc<Self>> {
        if port.key() != identity.key().digest() {
            return Err(Anomaly::fault(
                WRITER_KEY_MISMATCH,
                "The keepers' transport presents a key digest other than the node certificate's",
            ));
        }
        let cell = CellId::new(identity.scope().cell)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/cell", "The node certificate names no valid cell"))?;
        // The floors this node attests are signed by its own cell-CA identity.
        let tier = LogTier::new(
            port,
            Arc::new(HeadRegisters(Arc::clone(registers.store()))),
            members,
            cell,
            limits,
            LogConfig::new(Duration::from_millis(limits.quiet_ms)),
            verifier,
        )
        .map_err(tier_error)?;
        tier.set_identity(logkeeper::node_signer(identity).map_err(tier_error)?);
        Ok(Arc::new(Self { tier, transport }))
    }

    /// SPEC P6: installs a renewed certificate into the keepers' transport, and into the identity floors are signed
    /// with, for `Renewal::on_renew`.
    pub fn renew(&self, identity: &NodeIdentity) -> Result<()> {
        logkeeper::renew(self.transport.as_ref(), identity).map_err(tier_error)?;
        self.tier.set_identity(logkeeper::node_signer(identity).map_err(tier_error)?);
        Ok(())
    }
}

impl Logs for LogkeeperLogs {
    fn of(&self, pool: &Pool) -> Result<Arc<dyn Log>> {
        Ok(self.tier.log(&pool_id(pool)?).map_err(tier_error)? as Arc<dyn Log>)
    }
}

fn tier_error(error: std::io::Error) -> Anomaly {
    let category = match error.kind() {
        std::io::ErrorKind::InvalidInput => AnomalyCategory::Incorrect,
        _ => AnomalyCategory::Unavailable,
    };
    Anomaly::new(category, "rtdb.multi/log-tier", error.to_string())
}

/// Logkeeper's head registers on the node's conditional store: `head/<pool>/<hh>/<db>` beside the directory's own
/// registers.
struct HeadRegisters(Arc<dyn ConditionalStore>);

fn register_error(error: Anomaly) -> RegisterError {
    if error.code == OUTCOME_UNKNOWN {
        RegisterError::Ambiguous
    } else if error.category == AnomalyCategory::Busy {
        RegisterError::Busy
    } else {
        RegisterError::Failed(format!("{}: {}", error.code, error.message.unwrap_or_default()))
    }
}

impl RegisterStore for HeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            let held = self.0.get(key).await.map_err(register_error)?;
            Ok(held.map(|(bytes, tag)| (Bytes::from(bytes), Tag(tag.0))))
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        Box::pin(async move {
            let expect = match condition {
                Condition::Absent => Expect::Absent,
                Condition::Matches(tag) => Expect::Tag(rtdb_directory::Tag(tag.0)),
            };
            match self.0.put(key, bytes.to_vec(), expect).await.map_err(register_error)? {
                Put::Applied(tag) => Ok(Tag(tag.0)),
                Put::Conflict => Err(RegisterError::Lost),
            }
        })
    }
}
