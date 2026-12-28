//! Whether one signed statement is well formed: a database credential, or a statement by a pool's signer.
//!
//! It judges what was decoded. Whether the bytes were read right is for the CBOR reader. The Verus area `signed_link` proves
//! this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// Whether a fixed byte sequence carries at least one nonzero byte.
    pub open spec fn any_nonzero(bytes: Seq<u8>) -> bool {
        exists|i: int| 0 <= i < bytes.len() && #[trigger] bytes[i] != 0
    }
}

/// Database and feed-of targets must agree on both names and the requested labels.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_id && same_birth && labels),
))]
pub(super) fn database_target_step(same_id: bool, same_birth: bool, labels: bool) -> bool {
    same_id && same_birth && labels
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (installed == version && cell && subject && nonzero),
))]
pub(super) fn token_identity_step(installed: u64, version: u64, cell: bool, subject: bool, nonzero: bool) -> bool {
    installed == version && cell && subject && nonzero
}

/// Issuance is inclusive, expiry exclusive. An unrepresentable lifetime exceeds either signed limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (issued <= now && now < expires && expires - issued <= (if pool { ticket } else { token })),
))]
pub(super) fn token_window_step(issued: i64, now: i64, expires: i64, pool: bool, ticket: i64, token: i64) -> bool {
    let Some(lifetime) = expires.checked_sub(issued) else { return false; };
    let limit = if pool { ticket } else { token };
    issued <= now && now < expires && lifetime <= limit
}

/// Pool signers issue only database tickets without lifecycle permissions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (all_labels && (pool ==> (database && !access))),
))]
pub(super) fn token_shape_step(pool: bool, access: bool, all_labels: bool, database: bool) -> bool {
    all_labels && (!pool || (database && !access))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (admitted && pools && coverage && rights),
))]
pub(super) fn token_ceiling_step(admitted: bool, pools: bool, coverage: bool, rights: bool) -> bool {
    admitted && pools && coverage && rights
}

/// The final field holds optional lifecycle permissions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if has_access { 10u64 } else { 9u64 })))]
pub(super) fn fields(has_access: bool) -> u64 { if has_access { 10 } else { 9 } }

/// Whether the signed credential has a lifecycle field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(true) <==> fields == 10,
        out == Some(false) <==> fields == 9,
))]
pub(super) fn has_access(fields: u64) -> Option<bool> {
    match fields {
        9 => Some(false),
        10 => Some(true),
        _ => None,
    }
}

/// What a decoded credential says of itself.
#[derive(Clone, Copy)]
pub(super) struct Said {
    /// Nothing follows its last field.
    pub(super) ends: bool,
    pub(super) root_version: u64,
    pub(super) coverage_valid: bool,
    pub(super) no_right: bool,
    pub(super) expires_at: i64,
}

/// Each credential names a key version, target, rights and expiration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (said.ends && said.root_version > 0 && said.coverage_valid && !said.no_right && said.expires_at > 0),
))]
pub(super) fn well_formed(said: Said) -> bool {
    said.ends && said.root_version > 0 && said.coverage_valid && !said.no_right && said.expires_at > 0
}

/// Whether a statement of the pool's signer counts now: it is of the activation that is installed, and it has not expired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (activation == installed && now < expires_at)))]
pub(super) fn statement_counts(activation: u64, installed: u64, now: i64, expires_at: i64) -> bool {
    activation == installed && now < expires_at
}

/// Canonical CBOR tag and field count for a root reference.
#[derive(Clone, Copy)]
pub(crate) enum RootRefKind {
    PoolSigner,
    Operator,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some ==> fields == 2,
        out matches Some(RootRefKind::PoolSigner) <==> (tag == 0 && fields == 2),
        out matches Some(RootRefKind::Operator) <==> (tag == 1 && fields == 2),
))]
pub(crate) fn root_ref_kind(tag: u8, fields: u64) -> Option<RootRefKind> {
    match (tag, fields) {
        (0, 2) => Some(RootRefKind::PoolSigner),
        (1, 2) => Some(RootRefKind::Operator),
        _ => None,
    }
}

/// Canonical CBOR tag and field count for label coverage.
#[derive(Clone, Copy)]
pub(crate) enum LabelCoverageKind {
    All,
    Only,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(LabelCoverageKind::All) <==> (tag == 0 && fields == 1),
        out matches Some(LabelCoverageKind::Only) <==> (tag == 1 && fields == 3),
))]
pub(crate) fn label_coverage_kind(tag: u8, fields: u64) -> Option<LabelCoverageKind> {
    match (tag, fields) {
        (0, 1) => Some(LabelCoverageKind::All),
        (1, 3) => Some(LabelCoverageKind::Only),
        _ => None,
    }
}

/// Canonical CBOR tag and field count for capability coverage.
#[derive(Clone, Copy)]
pub(crate) enum CoverageKind {
    Cell,
    KeyRanges,
    Database,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(CoverageKind::Cell) <==> (tag == 0 && fields == 1),
        out matches Some(CoverageKind::KeyRanges) <==> (tag == 1 && fields == 2),
        out matches Some(CoverageKind::Database) <==> (tag == 2 && fields == 4),
))]
pub(crate) fn coverage_kind(tag: u8, fields: u64) -> Option<CoverageKind> {
    match (tag, fields) {
        (0, 1) => Some(CoverageKind::Cell),
        (1, 2) => Some(CoverageKind::KeyRanges),
        (2, 4) => Some(CoverageKind::Database),
        _ => None,
    }
}

/// Whether a decoded key-range tuple carries an upper bound: 1 field means unbounded, 2 fields means bounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> bounds == 1,
        out == Some(true) <==> bounds == 2,
))]
pub(crate) fn range_bound_has_end(bounds: u64) -> Option<bool> {
    match bounds {
        1 => Some(false),
        2 => Some(true),
        _ => None,
    }
}

/// Whether a key-range list length is nonempty and within the coverage limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (1 <= len && len <= max_ranges)))]
pub(crate) fn range_count_valid(len: usize, max_ranges: usize) -> bool {
    len >= 1 && len <= max_ranges
}

/// Canonical CBOR tag and field count for a pool ceiling.
#[derive(Clone, Copy)]
pub(crate) enum PoolCeilingKind {
    CellWide,
    Pools,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(PoolCeilingKind::CellWide) <==> (tag == 0 && fields == 1),
        out matches Some(PoolCeilingKind::Pools) <==> (tag == 1 && fields == 2),
))]
pub(crate) fn pool_ceiling_kind(tag: u8, fields: u64) -> Option<PoolCeilingKind> {
    match (tag, fields) {
        (0, 1) => Some(PoolCeilingKind::CellWide),
        (1, 2) => Some(PoolCeilingKind::Pools),
        _ => None,
    }
}

/// Canonical CBOR tag and field count for a tenant selector in a copy publication.
#[derive(Clone, Copy)]
pub(crate) enum SelectorKind {
    Local,
    Oidc,
    CapabilityKey,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(SelectorKind::Local) <==> (tag == 0 && fields == 4),
        out matches Some(SelectorKind::Oidc) <==> (tag == 1 && fields == 3),
        out matches Some(SelectorKind::CapabilityKey) <==> (tag == 2 && fields == 3),
))]
pub(crate) fn selector_kind(tag: u8, fields: u64) -> Option<SelectorKind> {
    match (tag, fields) {
        (0, 4) => Some(SelectorKind::Local),
        (1, 3) => Some(SelectorKind::Oidc),
        (2, 3) => Some(SelectorKind::CapabilityKey),
        _ => None,
    }
}

/// Whether one decoded label element is nonempty, within the byte cap, and strictly after the prior label.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (1 <= len && len <= max_len && strictly_after_prev),
))]
pub(crate) fn label_item_valid(len: usize, max_len: usize, strictly_after_prev: bool) -> bool {
    len >= 1 && len <= max_len && strictly_after_prev
}

/// Whether an attestation payload fits its declared maximum size and has no trailing bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (len <= max_bytes && ends),
))]
pub(crate) fn attestation_payload_valid(len: usize, max_bytes: usize, ends: bool) -> bool {
    len <= max_bytes && ends
}

/// Whether a pool signer slot has a positive activation version and an Ed25519 key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version > 0 && is_ed25519),
))]
pub(crate) fn pool_signer_valid(version: u64, is_ed25519: bool) -> bool {
    version > 0 && is_ed25519
}

/// Whether a root ceiling has valid coverage and at least one right.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (coverage_valid && !rights_empty)))]
pub(crate) fn ceiling_valid(coverage_valid: bool, rights_empty: bool) -> bool {
    coverage_valid && !rights_empty
}

/// Whether `bytes` contains at least one nonzero byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == any_nonzero(bytes@)))]
pub(crate) fn has_nonzero_byte(bytes: &[u8]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes@.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] bytes@[k] == 0,
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[i as int] != 0); }
            return true;
        }
        i += 1;
    }
    false
}

/// Whether a grant-root stream carries nonzero source and incarnation identifiers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (any_nonzero(source@) && any_nonzero(incarnation@)),
))]
pub(crate) fn root_stream_valid(source: &[u8; 32], incarnation: &[u8; 16]) -> bool {
    has_nonzero_byte(source) && has_nonzero_byte(incarnation)
}
