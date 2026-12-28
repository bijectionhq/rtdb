#![allow(unexpected_cfgs)]

use crate::coord::Version;
use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The identity of a database on the history line. Identities are ordered as their bytes (`crate::lawful_keys`).
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the bytes alone.")]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(transparent))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct DatabaseId(pub [u8; 16]);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DatabaseId {
    /// Whether both name one database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == other)))]
    pub fn same(self, other: Self) -> bool {
        let same = self.0 == other.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.0 =~= other.0); } }
        same
    }
}

/// The basis token names a history version on a database.
///
/// Versions are ordered only on one database's line: a fork child or a replacement database starts its own, which may
/// be numerically lower than the source's at the same history. So a cut has no `PartialOrd` or `Ord`, and a comparison
/// of cuts from two databases does not compile; [`Cut::order`] answers `None` across databases (Bijection Phase 2E
/// wave-4 #1).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename = "Basis"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Cut {
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename = "database_id"))]
    pub database: DatabaseId,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename = "position"))]
    pub version: Version,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cut {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.database.0 == database_id, out.version.0 == version,
    ))]
    pub fn new(database_id: [u8; 16], version: u64) -> Self {
        Self {
            database: DatabaseId(database_id),
            version: Version(version),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.database.0))]
    pub fn database_id(self) -> [u8; 16] {
        self.database.0
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.version))]
    pub fn version(self) -> Version {
        self.version
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.database.0 == database && self.version.0 == position),
    ))]
    pub fn is_at(self, database: [u8; 16], position: u64) -> bool {
        let same = self.version.0 == position && self.database.0 == database;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.database.0 =~= database); } }
        same
    }

    /// [`Self::version`] as a bare number, the form every basis took before versions were typed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.version.0))]
    pub fn position(self) -> u64 {
        self.version.0
    }
}

/// An applied transaction cut: the position a request reads or writes at, and its system time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TimedCut {
    pub basis: Cut,
    pub system_time: Timestamp,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl TimedCut {
        /// Later in the same log, and at no earlier system time. The placeholder of a log without a decision has no time.
        pub open spec fn after(self, previous: Self) -> bool {
            &&& self.basis.database.0 == previous.basis.database.0
            &&& previous.basis.version.0 < self.basis.version.0
            &&& previous.basis.version.0 > 0 ==> previous.system_time.0 <= self.system_time.0
        }
    }
}

impl TimedCut {
    /// Whether a decision at this cut may follow the one at `previous`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.after(previous)))]
    pub fn follows(self, previous: Self) -> bool {
        if previous.basis.position() >= self.basis.position()
            || !self.basis.is_at(previous.basis.database_id(), self.basis.position())
        {
            return false;
        }
        match previous.predecessor_time() {
            Some(last) => last.0 <= self.system_time.0,
            None => true,
        }
    }

    /// A decision and any subsequent controls share one version line.
    /// The latest applied control may lag a speculative decision.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == if self.basis.version.0 < applied.0 { applied.0 } else { self.basis.version.0 },
    ))]
    pub fn frontier(self, applied: Version) -> Version {
        Version(self.basis.position().max(applied.0))
    }

    /// The genesis placeholder has no previous decision. A real decision
    /// at the minimum timestamp still has an observable predecessor time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.basis.version.0 == 0 { None } else { Some(self.system_time) },
    ))]
    pub fn predecessor_time(self) -> Option<Timestamp> {
        if self.basis.position() == 0 { None } else { Some(self.system_time) }
    }
}
