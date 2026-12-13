//! Cell routing, names, membership and timer queues over the byte store.
//!
//! All control-plane register families are declared once in [`crate::records::ControlFamily`]
//! using [`rtdb_store::register::RegisterFamily`], emitting
//! `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no format-version segment and
//! no duplicated key table or Terraform family list (Pass C §3.6, T45–T47).
//!
//! Who writes a database is decided by `head/<domain>/<hh>/<db:032x>` alone, through Logkeeper's seal
//! (`logkeeper_contract::Heads::seal`); nothing here does. Every record carries a format number
//! inside its envelope; a reader refuses a format it does not know.

use std::sync::Arc;

use rtdb_blob::RegisterSpace;
use rtdb_database::serving::UnprovisionedAccess;
use rtdb_log::terminal_register::Registers as SharedRegisters;
use sha2::{Digest, Sha256};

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
    timer_maps: Arc<crate::due_queue::DueBucketMaps>,
    timer_notices: Arc<crate::due_runner::LocalTimerNotices>,
    route_appender: Option<Arc<crate::records::RouteAppends>>,
    unprovisioned_access: UnprovisionedAccess,
}

impl Registers {
    pub fn new(space: RegisterSpace) -> Self { Self::on(SharedRegisters::new(space)) }

    /// The registers of a fresh in-memory provider leaf.
    pub fn in_memory() -> Self { Self::on(SharedRegisters::in_memory()) }

    fn on(shared: SharedRegisters) -> Self {
        Self { shared, timer_maps: Arc::default(), timer_notices: Arc::default(), route_appender: None,
            unprovisioned_access: UnprovisionedAccess::Deny }
    }

    pub fn shared(&self) -> &SharedRegisters { &self.shared }

    pub fn with_unprovisioned_access(mut self, access: UnprovisionedAccess) -> Self {
        self.unprovisioned_access = access;
        self
    }

    pub(crate) fn with_route_appender(mut self, route_appender: Arc<crate::records::RouteAppends>) -> Self {
        self.route_appender = Some(route_appender);
        self
    }

    pub fn control_records(&self) -> crate::records::ControlRecords {
        let records = crate::records::ControlRecords::on(self.shared.objects().clone())
            .with_unprovisioned_access(self.unprovisioned_access);
        match &self.route_appender {
            Some(appender) => records.with_route_appender(appender.clone()),
            None => records,
        }
    }

    pub fn timers(&self) -> crate::due_queue::DueRegisters<'_> {
        crate::due_queue::DueRegisters { store: self.shared.objects(), maps: &self.timer_maps, notices: &self.timer_notices }
    }

    /// The pool's index of fired, unclaimed row deadlines.
    pub fn fired_dues(&self) -> crate::fired_dues::FiredDues<'_> {
        crate::fired_dues::FiredDues { store: self.shared.objects() }
    }

    pub(crate) fn timer_notices(&self) -> &crate::due_runner::LocalTimerNotices { &self.timer_notices }
}
