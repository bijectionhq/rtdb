//! Typed cell records over the byte store.
//!
//! All control-plane register families are declared once in [`rtdb_cell_records::records::ControlFamily`]
//! using [`rtdb_register_schema::register::RegisterFamily`], emitting
//! `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no format-version segment and
//! no duplicated key table or Terraform family list (Pass C §3.6, T45–T47).
//!
//! Who writes a database is decided by `head/<domain>/<hh>/<db:032x>` alone, through Logkeeper's seal
//! (`logkeeper_proto::Heads::seal`); nothing here does. Every record carries a format number
//! inside its envelope; a reader refuses a format it does not know.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registers_w42_step;

use std::sync::Arc;

use rtdb_blob::RegisterSpace;
use rtdb_store::register::RegisterStore;
use sha2::{Digest, Sha256};

/// The ring position of any key: the first eight bytes of its SHA-256, as sixteen hex digits. Members sit at the
/// position of their rank id, a database at the position of its id, a timer prefix at its own.
pub fn ring_position(key: &str) -> String {
    let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
    let mut position = String::with_capacity(16);
    for byte in registers_w42_step::ring_prefix(&digest) {
        let (high, low) = registers_w42_step::hex_pair(byte);
        position.push(char::from(high));
        position.push(char::from(low));
    }
    position
}

#[cfg(test)]
#[test]
fn ring_positions_preserve_leading_zeroes_and_lowercase_digits() {
    for key in ["", "rtdb", "cell", "0123456789"] {
        let digest = Sha256::digest(key.as_bytes());
        let expected: String = digest.iter().take(8).map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(ring_position(key), expected);
    }
}

/// The cell's typed register ports over its register objects.
#[derive(Clone)]
pub struct Registers {
    shared: RegisterStore,
    revocation_observations: Arc<crate::records::AcceptedRevocations>,
    route_appender: Option<Arc<crate::records::RouteAppends>>,
}

impl Registers {
    pub fn new(space: RegisterSpace) -> Self { Self::on(RegisterStore::new(space)) }

    #[cfg(any(test, feature = "test-fixtures"))]
    /// The registers of a fresh in-memory provider leaf.
    pub fn in_memory() -> Self { Self::on(RegisterStore::in_memory()) }

    fn on(shared: RegisterStore) -> Self {
        Self {
            shared, revocation_observations: Arc::default(),
            route_appender: None,
        }
    }

    pub fn shared(&self) -> &RegisterStore { &self.shared }

    pub fn with_route_appender(mut self, route_appender: Arc<crate::records::RouteAppends>) -> Self {
        self.route_appender = Some(route_appender);
        self
    }

    pub fn control_records(&self) -> crate::records::ControlRecords {
        let records = crate::records::ControlRecords::on(self.shared.clone())
            .with_revocation_observations(Arc::clone(&self.revocation_observations));
        match &self.route_appender {
            Some(appender) => records.with_route_appender(appender.clone()),
            None => records,
        }
    }
}
