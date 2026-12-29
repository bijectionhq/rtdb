//! Bind one local backend to the same scoped adapter used by hosted databases.
//! The caller owns the session, replay position, claims and image lifecycle.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

use std::{io, path::PathBuf};

use bijection_effects::Key32;
use logkeeper::{ClusterId, GroupId, GroupRef, NodePorts, OwnerGroup};
use logkeeper_local::{LocalConfig, LocalLog};
use rtdb_effects::Effects;
use rtdb_value::error::{Anomaly, Result};

mod client;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod installation_step;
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
    let mut name = String::with_capacity(5 + 2 * id.len());
    name.push_str("rtdb-");
    for &byte in id {
        let (high, low) = installation_step::hex_pair(byte);
        name.push(char::from(high));
        name.push(char::from(low));
    }
    InstallationId::new(name).ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

fn group(cell: &str, installation: InstallationId, pool: &str) -> Option<GroupRef> {
    Some(GroupRef {
        cluster: ClusterId::new(cell)?,
        owner: GroupId::new(installation.0, OwnerGroup::new(pool)?),
    })
}

fn config(key: Key32, group: GroupRef, effects: &Effects) -> LocalConfig {
    let mut config = LocalConfig::new(key, group);
    config.ports = NodePorts {
        monotonic: effects.monotonic().clone(), entropy: effects.entropy().clone(), wall: effects.wall().clone(),
    };
    config
}

/// A fresh log driven by the caller's runtime for the lifetime of one database.
pub struct EphemeralLog(LocalLog);

impl EphemeralLog {
    pub async fn create(
        medium: Medium, key: Key32, cell: &str, domain: &str, pool: &str, effects: &Effects,
    ) -> Result<Self> {
        let group = InstallationId::new(domain).and_then(|id| group(cell, id, pool)).ok_or_else(|| {
            Anomaly::from_code(rtdb_log::errors::INVALID_KEEPERS, "The log of a database in memory cannot be built: its names are not valid")
        })?;
        let config = config(key, group, effects);
        let created = match medium {
            Medium::Directory(path) => LocalLog::create(&path, config).await,
            #[cfg(feature = "sim")]
            Medium::Memory(disk, _) => {
                let memory = logkeeper_local::LocalMemory::on(disk.0.clone());
                LocalLog::create_memory(&memory, config).await
            }
        };
        created.map(Self).map_err(|error| Anomaly::from_code(rtdb_log::errors::KEEPER_OPEN, error.to_string()))
    }

    pub fn backend(&self) -> impl rtdb_log::RtdbLog + use<> {
        rtdb_log::Adapter::bind(self.0.clone())
    }

    pub async fn close(&self) { self.0.yield_keeper().await; }
}
