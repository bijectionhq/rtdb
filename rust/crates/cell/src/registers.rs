//! Cell routing, names, membership and timer queues over the byte store.
//!
//! All control-plane register families are declared once in [`crate::records::ControlFamily`]
//! using [`rtdb_store::register::RegisterFamily`], emitting
//! `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no format-version segment and
//! no duplicated key table or Terraform family list (Pass C §3.6, T45–T47).
//!
//! Who writes a database is decided by `head/<pool>/<db>` alone, through Logkeeper's seal
//! (`logkeeper_contract::Heads::seal`); nothing here does. Every record carries a format number
//! inside its envelope; a reader refuses a format it does not know.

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
