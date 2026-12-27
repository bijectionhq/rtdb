//! RTDB inside one process, over Logkeeper's local log.
//!
//! [`EmbeddedDatabase`] combines an opening, its writer and its clock. [`EmbeddedDatabase::open`] needs a directory and a key.
//! [`Standalone`] uses the signed decision log. [`Registered`] binds one
//! host projection to a group-capable writer. [`Linked`] publishes a whole
//! family and its projection under one directory barrier. Each uses the
//! existing typed judge and recovery fold in `rtdb-typed-memory`.
//! [`EmbeddedDatabase::bind`] puts one under an authority. It then answers the interface that `rtdb-client` answers for a hosted database.
//! It also lends its archive, and [`DirectoryJournal`] keeps the image of a copy.
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo,
        clippy::unimplemented
    )
)]

mod archive;
pub mod capability;
mod client;
mod database;
mod images;
mod inline;
mod journal;
mod log;
pub mod maintenance;
mod record;
mod registered;
pub mod replica;
mod session;
pub mod sim_fs;
#[cfg(feature = "sim")]
mod simulation;
mod site;
mod upkeep;

use std::{io, path::{Path, PathBuf}};

pub use archive::DirectoryJournal;
pub use client::ClockReading;
pub use database::{Decided, EmbeddedConfig, EmbeddedDatabase, Lifetime, OpenError, Standalone, SubmitError, WhenAbsent};
pub use inline::{Suspended, run_inline};
pub use registered::{Linked, Registered, RegisteredOpening};
pub use journal::{Disk, SimFile, Simulated};
pub use logkeeper::NodePorts;
#[cfg(feature = "sim")]
pub use logkeeper_local::LocalMemory;
pub use logkeeper_local::InstallationId;
pub use rtdb_effects::journal::JournalDirectory;
use rtdb_history::decision_log::{CreateLog, DecisionLog, OpenLog, ReplayLog, Tip};
#[cfg(feature = "sim")]
pub use simulation::{Idle, Simulation};
pub use session::Bound;
pub use site::AlreadyOpen;

/// A directory that one log owns.
#[derive(Clone)]
pub struct Directory(PathBuf);

impl Directory {
    pub fn new(path: impl AsRef<Path>) -> Self { Self(path.as_ref().to_owned()) }

    /// False for an empty site or an interrupted creation. Only the same storage kind can restart it.
    /// A published or unrecognized directory is occupied, even when it cannot be opened.
    pub fn present(&self) -> io::Result<bool> { site::present(self.path()) }

    pub(crate) fn path(&self) -> &Path { &self.0 }
}

/// The installation that a database belongs to unless its host names one.
fn own_installation(id: &[u8; 16]) -> io::Result<InstallationId> {
    let name: String = id.iter().map(|byte| format!("{byte:02x}")).collect();
    InstallationId::new(format!("rtdb-{name}")).ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

impl CreateLog for Directory {
    fn create(self, id: [u8; 16], key: [u8; 32], tip: Tip, image: &[u8]) -> io::Result<Box<dyn DecisionLog>> {
        let site = site::create(self.path())?;
        Ok(Box::new(log::create(site, id, &key, own_installation(&id)?, NodePorts::host(), tip, image)?.log))
    }
}

impl OpenLog for Directory {
    fn open(self, id: [u8; 16], key: [u8; 32]) -> io::Result<impl ReplayLog> {
        let site = site::open(self.path())?;
        log::open(site, id, &key, own_installation(&id)?, NodePorts::host())
    }
}
