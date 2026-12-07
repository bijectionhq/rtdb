//! Cell routing, names, membership and timer queues over the byte store.
//!
//! | Key | Value | Only writer | Write |
//! | --- | --- | --- | --- |
//! | `headfeed/<pool>/<range>/<seq>` | A public head transition or shard fold | that pool's nodes | create-only, then delete at or below the durable replay floor |
//! | `headfeed-state/<pool>/<range>` | The feed tail, replay floor and in-flight batch | that pool's nodes | create-only, then CAS |
//! | `headfeed-current/<pool>/<root>/<key>-<db>` | Latest published head for an initial baseline | that pool's nodes | create-only, then CAS |
//! | `headfeed-pending/<pool>/v3/<point>/<id>` | Unpublished head transition | that pool's nodes | create-only, then CAS and delete on publication |
//! | `headfeed-summary/<pool>/current/<root>` | Root publication watermark | that pool's nodes | create-only, then CAS |
//! | `headfeed-summary/<pool>/pending/<range>/<seq>` | Changed feed keys awaiting summary publication | that pool's nodes | create-only, then delete |
//! | `headfeed-summary/<pool>/merge/<range>/<seq>` | Tail sample for deciding when split children can fold | that pool's nodes | create-only, then CAS and delete on merge |
//! | `name-bindings/<cell>/<db>/<pool>/<name>` | Pools and names used by a database | pool nodes and control | nodes create-only, control deletes |
//! | `route/<cell>/v2/<hh>/<name>` | [`RouteRecord`](route::RouteRecord): the name's pool and [`Tier`](route::Tier) | pool nodes and operators | nodes create-only, operators CAS or delete |
//! | `name/<pool>/v2/<hh>/<name>` | [`NameRecord`](name::NameRecord): `Bound`, `Dropped`, `Moved` or `Retiring` | pool nodes and control | create-only to bind, CAS to change, control deletes |
//! | `membership/<pool>/snapshot` | One versioned view of pool members | a node of that pool | CAS |
//! | `member/<pool>/<ring>/<node>` | [`MemberRecord`](member::MemberRecord): a hint, of a node or a worker | that node or worker | overwrite its own key and delete on drain |
//! | `alias/<pool>/<kind>/<id>` | `MemberAlias`, a pointer to a node's member key | that node | CAS and delete on drain |
//! | `domain/<pool>/domain` | [`PoolDomainRecord`](pool_domain::PoolDomainRecord): the storage domain the pool's nodes serve | a node of that pool | create-only, never changed |
//! | `due/<pool>/queue/<shard>/<at>/<kind>/<id>/<generation>` | An invitation to fire a timer | a node of that pool | create only; delete once done |
//! | `due/<pool>/by-db/<id>` | The subject's pending timers and their queue locations | a node of that pool | CAS; delete the empty index by tag |
//! | `due/<pool>/shards` | Versioned timer shard topology | a node of that pool | CAS |
//! | `due/<pool>/summary/<shard>` | The next deadline, invitations being published and the retired generation fence | a node of that pool | CAS |
//! | `due/<pool>/row-deadlines/<db>/<shard>/<kind>/<digest>` | Immutable row-deadline index roots and pages | a node of that pool | create-only, then delete |
//! | `grant-roots/<pool>/current` | trust roots | one per pool | control CAS through the head feed |
//! | `deadline/<pool>/slots/<db>` | Armed deadline roles and a pending change | a node of that pool | CAS |
//! | `deadline-receipt/<cell>/<db>/<operation>` | A deadline edit receipt with its retry expiry | the cell's nodes | create only; delete by tag at expiry |
//! | `source-watch/<pool>/index/<shard>` | Open upstream registrations by generation | a node of that pool | CAS |
//! | `source-watch/<pool>/observed/<source>` | Durable upstream offset and the current binding while open | a node of that pool | CAS |
//! | `source-watch/<pool>/waiting/<source>/<generation>/<cursor>/<db>/<epoch>` | A parked database's subscription | a node of that pool | create only, then delete |
//! | `source-watch/<pool>/by-db/<db>/<source>/<generation>/<cursor>/<epoch>` | Disposal index for a parked database's subscription | a node of that pool | create only, then delete |
//! | `dropped/<pool>/<db>` | [`DropRecord`](dropped::DropRecord): the first Drop receipt and its legal erasure deadline | the pool's nodes | create-only, then delete |
//! | `named/<cell>/<db>` | [`NamedRecord`](named::NamedRecord): the name a database was born under, and its declared-loss successor | pool nodes and operators | nodes create-only, operators CAS or delete |
//! | `fork-disposition/<pool>/<db>` | [`ForkDisposition`](named::ForkDisposition): exclusive attachment or discard and its result | that pool's nodes and control | CAS |
//! | `retry/<pool>/v4/<hh>/<principal>/<key>` | [`RetryRecord`](retry::RetryRecord): one lifecycle request under its retry key | that pool's nodes | create-only, then CAS and delete on expiry |
//! | `fork-retry-watermark/<pool>/through` | Latest retired fork retry issuance time in milliseconds | that pool's nodes | monotone CAS |
//! | `parked-seal/<cell>/<db>` | [`ParkedSeal`](parked_seal::ParkedSeal): evidence of the newest parked end | the node that parks it | CAS before dropping the segment, delete after disposal |
//! | `census-fence/<cell>/<db>` | [`CensusFence`](census_fence::CensusFence): monotone keeper-witnessed read fence | the cell's nodes | create-only, then CAS, delete after disposal |
//! | `suspension/<cell>/<db>` | [`SuspensionRecord`](suspension::SuspensionRecord): a database's hard suspension and its resume, which every wake reads before it seals `Hot` | the node that suspends, parks or resumes the database | create-only, then CAS, delete after disposal |
//! | `quarantine/<cell>/<db>` | [`QuarantineRecord`](quarantine::QuarantineRecord): writer equivocation, its seals and its resolution | the cell's nodes | create-only, then CAS, delete after disposal |
//! | `terminal/<cell>/<db>` | [`TerminalRecord`](terminal::TerminalRecord): a terminal seal decision and its later drop | the node serving the lifecycle operation | CAS |
//! | `terminal-seal/<cell>/<db>` | [`TerminalEvidence`](terminal::TerminalEvidence): evidence of the terminal decision's cut | the node sealing the database | create-only, delete after disposal |
//! | `masking-mark/<domain>/<db>` | [`MaskingMark`](masking_mark::MaskingMark): the acknowledged positions of the erase and revocation ledgers | the database's writer | CAS, delete after disposal |
//! | `placed-reclaim/<domain>/<db>` | Certified placed history and its reclaim decisions | the database's writer and dropper | create-only, then CAS |
//! | `placed-reclaim/<domain>/fork-staging/<db>/<attempt>` | Fork staging admission and completion | pool nodes of that domain | CAS, delete by tag |
//!
//! Layout as SPEC revision 4 (`docs/endgame/SPEC-r4-authority.md` in Logkeeper) §5.1. The pool leads every pool-written
//! prefix so IAM confines a pool's nodes to `name/<pool>/`, `member/<pool>/` and `due/<pool>/` (§5.2).
//!
//! Who writes a database is decided by `head/<pool>/<db>` alone, through Logkeeper's seal
//! (`logkeeper_contract::Heads::seal`); nothing here does. Routes, members and timers are inert (T9): every
//! theorem holds with their values replaced arbitrarily. A stale route or member costs a redirect; a stale, early or
//! duplicate timer wakes a database that then owes nothing.
//!
//! Every record carries a format number (L8). A reader refuses a format it does not know.

use std::sync::Arc;

use rtdb_store::{ObjectStore, directory::{Db, Registers as SharedRegisters, Tagged}};
use rtdb_store::directory::registers::{cas, cas_at, component, decode_at, encode_at, list_all, read, read_at};
use sha2::{Digest, Sha256};

mod disposal;
pub mod due;
pub mod log;
pub mod member;
pub mod name;
pub mod retry;
pub mod route;
pub(crate) mod timer_notices;

const NAME_FORMAT: u32 = 3;

fn routing_hash(name: &str) -> u8 { Sha256::digest(name.as_bytes())[0] }

/// The ring position of any key: the first eight bytes of its SHA-256, as sixteen hex digits. Members sit at the
/// position of their rank id, a database at the position of its id, a timer prefix at its own.
pub fn ring_position(key: &str) -> String {
    let digest = Sha256::digest(key.as_bytes());
    digest[..8].iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The cell's typed register ports over its register objects.
#[derive(Clone)]
pub struct Registers {
    shared: SharedRegisters,
    timer_maps: Arc<due::ShardMaps>,
    timer_notices: Arc<timer_notices::TimerNotices>,
}

impl Registers {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self { shared: SharedRegisters::new(store), timer_maps: Arc::default(), timer_notices: Arc::default() }
    }

    pub fn shared(&self) -> &SharedRegisters { &self.shared }

    pub fn retries(&self) -> retry::RetryRegisters<'_> {
        retry::RetryRegisters { store: self.shared.objects() }
    }

    pub fn timers(&self) -> due::DueRegisters<'_> {
        due::DueRegisters { store: self.shared.objects(), maps: &self.timer_maps, notices: &self.timer_notices }
    }

    pub(crate) fn timer_notices(&self) -> &timer_notices::TimerNotices { &self.timer_notices }

    pub fn receive_timer_notice(&self, pool: &rtdb_store::directory::Pool, key: &str, armed: bool) -> rtdb_value::error::Result<()> {
        let work = due::DueWork::from_notice(pool, key)?;
        if !self.timer_notices.deliver(work, armed) && armed {
            self.timer_notices.topology().notify_one();
        }
        Ok(())
    }

    pub fn members(&self) -> member::MemberRegisters<'_> {
        member::MemberRegisters { store: self.shared.objects() }
    }

    pub fn names(&self) -> name::NameRegisters<'_> {
        name::NameRegisters { store: self.shared.objects() }
    }

    pub fn routes(&self) -> route::RouteRegisters<'_> {
        route::RouteRegisters { store: self.shared.objects() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_testkit::memory_store::MemoryStore;

    pub(super) fn registers() -> Registers { Registers::new(Arc::new(MemoryStore::default())) }

    pub(super) fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }
}

pub mod grant_roots;
