//! Where one database of a process keeps itself: its directory, its log, its images and its opaque journals.
//!
//! [`Directory`] and [`Simulated`] give a passive writer the ports [`CreateLog`], [`OpenLog`] and [`JournalDirectory`] over
//! Logkeeper's local log. This crate knows no table, no judge and no authority: `rtdb-embedded` composes it with the typed writer.
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo,
        clippy::unimplemented
    )
)]

mod client;
mod images;
mod journal;
pub mod log;
mod record;
pub mod sim_fs;
#[cfg(feature = "sim")]
mod simulation;
pub mod site;

use std::{io, path::{Path, PathBuf}};

pub use client::{Client, ClockReading, Stopwatch};
pub use journal::{Disk, SimFile, Simulated};
pub use logkeeper::NodePorts;
#[cfg(feature = "sim")]
pub use logkeeper_local::{DiskFaults, DiskSession, FaultDisk, KeeperDisk, LocalMemory, SimDisk};
pub use logkeeper_local::InstallationId;
use rtdb_journal::JournalDirectory;
use rtdb_frame_evidence::decision_log::{CreateLog, DecisionLog, OpenLog, ReplayLog, Tip};
#[cfg(feature = "sim")]
pub use simulation::{Idle, Simulation};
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
pub fn own_installation(id: &[u8; 16]) -> io::Result<InstallationId> {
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
