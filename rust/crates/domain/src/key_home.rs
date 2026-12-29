//! Object names and wrapping contexts shared by key custody and access policy.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod directory_step;

/// The directories of the key home, below `keys/<domain>/`. Each holds the keys of one kind, so the access policy that
/// `rtdb-deploy` renders names a kind by its directory. The token keys alone lie in none: each database has its own.
pub mod directory {
    /// The key of each fork family, `<lineage>`.
    pub const LINEAGES: &str = "lineage";
    /// The custody group keys of a fork family, below its lineage: `<origin>/<group>`.
    pub const CUSTODY: &str = "custody";
    /// The keyrings, `<lineage>/<keyring>`.
    pub const KEYRINGS: &str = "keyrings";
    /// The key that wraps a pool's lineage keys, `<cell>/<pool>`.
    pub const LINEAGE_KEKS: &str = "lineage-kek";
    /// The keys of the recovery buckets, `<space>/<generation>`.
    pub const RECOVERY_KEYS: &str = "recovery";
}

/// The entry of a KMS encryption context by which key custody names the storage domain of a token key or
/// of a recovery bucket's key.
pub const DOMAIN_CONTEXT: &str = "domain";

/// AWS KMS binds each envelope to the hex encoding of its wrapping context.
pub const WRAPPING_CONTEXT: &str = "keyhome-context";

/// What a pool key is for: its path segment under the domain's keys, its envelope format and its wrapping context.
pub struct PoolKeyPurpose {
    name: &'static str,
    format: &'static [u8],
    context: &'static [u8],
}

impl PoolKeyPurpose {
    /// The directory of a pool's generations, relative to the domain's keys. An access policy gives its own patterns for the
    /// cell and the pool.
    pub fn directory(&self, cell: &str, pool: &str) -> String {
        directory_step::pool_directory(self.name, cell, pool)
    }

    pub const fn name(&self) -> &'static str { self.name }

    pub const fn format(&self) -> &'static [u8] { self.format }

    /// How each wrapping context of this purpose begins. A KMS grant that names it covers no other purpose.
    pub const fn context_start(&self) -> &'static [u8] { self.context }
}

/// Where a pool's grant signing keys lie, and how each is wrapped.
pub static POOL_SIGNER: PoolKeyPurpose = PoolKeyPurpose {
    name: "due-signing",
    format: b"RDS1",
    context: b"rtdb/keyhome/due-signing/v1\0",
};

/// Where a pool's session-state keys lie, and how each is wrapped.
pub static SESSION_STATE: PoolKeyPurpose = PoolKeyPurpose {
    name: "session-state",
    format: b"RSS1",
    context: b"rtdb/keyhome/session-state/v1\0",
};
