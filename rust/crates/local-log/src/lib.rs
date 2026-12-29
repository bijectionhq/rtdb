//! Bind one local backend to the same scoped adapter used by hosted databases.
//! The caller owns the session, replay position, claims and image lifecycle.
#![forbid(unsafe_code)]

use std::{io, path::PathBuf};

mod client;
mod payload;
mod scrub;
#[cfg(feature = "sim")]
mod disk;

pub use client::{Client, ClockReading, Opening, Stopwatch};
pub use payload::{PayloadId, SealedPayload};
pub use scrub::{LogDamage, scrub_log};
#[cfg(feature = "sim")]
pub use disk::{DiskFaults, LogDisk};
#[cfg(feature = "sim")]
pub type Idle = std::sync::Arc<dyn Fn() + Send + Sync>;

pub enum Medium {
    Directory(PathBuf),
    #[cfg(feature = "sim")]
    Memory(std::sync::Arc<LogDisk>, Option<Idle>),
}

/// An installation is the scope of all decisions in its directory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallationId(logkeeper::ScopeId);

impl InstallationId {
    pub fn new(name: impl Into<String>) -> Option<Self> { logkeeper::ScopeId::new(name).map(Self) }
}
/// The installation that a database belongs to unless its host names one.
pub fn own_installation(id: &[u8; 16]) -> io::Result<InstallationId> {
    let name: String = id.iter().map(|byte| format!("{byte:02x}")).collect();
    InstallationId::new(format!("rtdb-{name}")).ok_or_else(|| io::ErrorKind::InvalidInput.into())
}
