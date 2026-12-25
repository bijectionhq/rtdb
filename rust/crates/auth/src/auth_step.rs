//! Pure verified decision steps carved from `auth/src/lib.rs`.
//!
//! Covers CIDR prefix bounds and decimal parsing, configured account-policy routing,
//! password-authentication admission gates, principal memory-reservation accounting,
//! policy-digest routing, and remote-address place classification.
//!
//! `verification/verus/auth_db_engine_steps` mounts this file and `rust/crates/auth` verifies it in place.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Coarse authentication configuration mode for pure policy and password routing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AuthModeKind {
    Disabled,
    SingleRoot,
    InsecureLocalRoot,
    UserList,
    OpenIdConnect,
}

/// Coarse tenant selector kind for account-policy lookup.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ActorKind {
    Local,
    Oidc,
    Other,
}

/// Which configured policy source applies to an actor in a cell realm.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AccountPolicyLookup {
    Superuser,
    UserGrant,
    OidcGrant,
    None,
}

/// Which password-verification branch handles a password login attempt.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PasswordAuthRoute {
    SingleRoot,
    UserList,
    OpenIdConnect,
    Disabled,
}

/// Which grant-id collection mode computes the canonical configured policy digest.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PolicyDigestRoute {
    Empty,
    Superuser,
    UserList,
    OpenIdConnect,
}

/// Where a caller's remote address stands relative to an optional rule CIDR block.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RemotePlaceKind {
    Anywhere,
    Unknown,
    Inside,
    Outside,
}

/// Maximum valid CIDR prefix length for an IP address family.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if is_ipv4 { 32u8 } else { 128u8 },
))]
pub fn cidr_prefix_max(is_ipv4: bool) -> u8 {
    if is_ipv4 { 32 } else { 128 }
}

/// Parses a 1..=3 ASCII decimal digit CIDR prefix length bounded by `max_prefix`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (
            v <= max_prefix
            && 1 <= prefix@.len() <= 3
            && (forall|i: int| 0 <= i < prefix@.len() ==> b'0' <= prefix@[i] && prefix@[i] <= b'9')
        ),
        (prefix@.len() < 1 || prefix@.len() > 3) ==> out is None,
        (prefix@.len() == 1 && b'0' <= prefix@[0] && prefix@[0] <= b'9') ==> (
            if (prefix@[0] - b'0') <= max_prefix as int {
                out == Some((prefix@[0] - b'0') as u8)
            } else {
                out is None
            }
        ),
))]
pub fn parse_cidr_prefix(prefix: &[u8], max_prefix: u8) -> Option<u8> {
    let len = prefix.len();
    if len == 0 || len > 3 {
        return None;
    }
    let b0 = prefix[0];
    if b0 < b'0' || b0 > b'9' {
        return None;
    }
    let d0 = (b0 - b'0') as u16;
    let value = if len == 1 {
        d0
    } else {
        let b1 = prefix[1];
        if b1 < b'0' || b1 > b'9' {
            return None;
        }
        let d1 = (b1 - b'0') as u16;
        if len == 2 {
            d0 * 10 + d1
        } else {
            let b2 = prefix[2];
            if b2 < b'0' || b2 > b'9' {
                return None;
            }
            let d2 = (b2 - b'0') as u16;
            d0 * 100 + d1 * 10 + d2
        }
    };
    if value <= max_prefix as u16 {
        Some(value as u8)
    } else {
        None
    }
}

/// Resolves an optional CIDR suffix into a validated prefix length for the IP family.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        prefix is None ==> out == Some(if is_ipv4 { 32u8 } else { 128u8 }),
        out matches Some(v) ==> v <= if is_ipv4 { 32u8 } else { 128u8 },
))]
pub fn resolve_prefix_length(is_ipv4: bool, prefix: Option<&[u8]>) -> Option<u8> {
    let max_prefix = cidr_prefix_max(is_ipv4);
    match prefix {
        None => Some(max_prefix),
        Some(bytes) => parse_cidr_prefix(bytes, max_prefix),
    }
}

/// Selects the configured access-policy lookup branch for an actor in a cell realm.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Superuser <==> (
            (auth_kind is SingleRoot || auth_kind is InsecureLocalRoot)
            && actor_kind is Local
            && realm_eq
            && subject_is_root
            && incarnation_is_root
        ),
        out is UserGrant <==> (
            auth_kind is UserList
            && actor_kind is Local
            && realm_eq
            && user_incarnation_matches
        ),
        out is OidcGrant <==> (
            auth_kind is OpenIdConnect
            && actor_kind is Oidc
            && issuer_eq
        ),
        out is None <==> !(out is Superuser || out is UserGrant || out is OidcGrant),
))]
pub fn account_policy_kind(
    auth_kind: AuthModeKind,
    actor_kind: ActorKind,
    realm_eq: bool,
    subject_is_root: bool,
    incarnation_is_root: bool,
    user_incarnation_matches: bool,
    issuer_eq: bool,
) -> AccountPolicyLookup {
    match (auth_kind, actor_kind) {
        (AuthModeKind::SingleRoot | AuthModeKind::InsecureLocalRoot, ActorKind::Local) => {
            if realm_eq && subject_is_root && incarnation_is_root {
                AccountPolicyLookup::Superuser
            } else {
                AccountPolicyLookup::None
            }
        }
        (AuthModeKind::UserList, ActorKind::Local) => {
            if realm_eq && user_incarnation_matches {
                AccountPolicyLookup::UserGrant
            } else {
                AccountPolicyLookup::None
            }
        }
        (AuthModeKind::OpenIdConnect, ActorKind::Oidc) => {
            if issuer_eq {
                AccountPolicyLookup::OidcGrant
            } else {
                AccountPolicyLookup::None
            }
        }
        _ => AccountPolicyLookup::None,
    }
}

/// Whether a single-root password attempt succeeds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (digest_eq && is_root_user),
))]
pub fn single_root_password_admits(digest_eq: bool, is_root_user: bool) -> bool {
    digest_eq && is_root_user
}

/// Whether a user-list password attempt succeeds after constant-work verification.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_listed && verified),
))]
pub fn user_list_password_admits(is_listed: bool, verified: bool) -> bool {
    is_listed && verified
}

/// Routes a password login attempt according to the configured authentication mode.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SingleRoot <==> auth_kind is SingleRoot,
        out is UserList <==> auth_kind is UserList,
        out is OpenIdConnect <==> auth_kind is OpenIdConnect,
        out is Disabled <==> (auth_kind is Disabled || auth_kind is InsecureLocalRoot),
))]
pub fn password_auth_route(auth_kind: AuthModeKind) -> PasswordAuthRoute {
    match auth_kind {
        AuthModeKind::SingleRoot => PasswordAuthRoute::SingleRoot,
        AuthModeKind::UserList => PasswordAuthRoute::UserList,
        AuthModeKind::OpenIdConnect => PasswordAuthRoute::OpenIdConnect,
        AuthModeKind::Disabled | AuthModeKind::InsecureLocalRoot => PasswordAuthRoute::Disabled,
    }
}

/// Checked total byte reservation for a principal: fails closed on addressable-memory overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) <==> heap as int + self_size as int <= usize::MAX as int,
        out matches Some(total) ==> total as int == heap as int + self_size as int,
))]
pub fn principal_allocation_bytes(heap: usize, self_size: usize) -> Option<usize> {
    if heap <= usize::MAX - self_size {
        Some(heap + self_size)
    } else {
        None
    }
}

/// Saturating heap byte estimate for a configured principal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= account_bytes,
        out >= policy_bytes,
        out >= entry_bytes,
        (account_bytes as int + policy_bytes as int + entry_bytes as int <= usize::MAX as int)
            ==> out as int == account_bytes as int + policy_bytes as int + entry_bytes as int,
        (account_bytes as int + policy_bytes as int + entry_bytes as int > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn configured_heap_bytes(account_bytes: usize, policy_bytes: usize, entry_bytes: usize) -> usize {
    let ab = if account_bytes <= usize::MAX - policy_bytes {
        account_bytes + policy_bytes
    } else {
        usize::MAX
    };
    if ab <= usize::MAX - entry_bytes {
        ab + entry_bytes
    } else {
        usize::MAX
    }
}

/// Saturating heap byte estimate for a capability principal (includes fixed 256-byte overhead).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 256,
        out >= bearer_bytes,
        out >= coverage_bytes,
        out >= chain_len,
        (bearer_bytes as int + coverage_bytes as int + chain_len as int + 256 <= usize::MAX as int)
            ==> out as int == bearer_bytes as int + coverage_bytes as int + chain_len as int + 256,
        (bearer_bytes as int + coverage_bytes as int + chain_len as int + 256 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn capability_heap_bytes(bearer_bytes: usize, coverage_bytes: usize, chain_len: usize) -> usize {
    let s1 = if bearer_bytes <= usize::MAX - coverage_bytes {
        bearer_bytes + coverage_bytes
    } else {
        usize::MAX
    };
    let s2 = if s1 <= usize::MAX - chain_len {
        s1 + chain_len
    } else {
        usize::MAX
    };
    if s2 <= usize::MAX - 256 {
        s2 + 256
    } else {
        usize::MAX
    }
}

/// Routes canonical policy-digest collection by configured authentication mode.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> auth_kind is Disabled,
        out is Superuser <==> (auth_kind is SingleRoot || auth_kind is InsecureLocalRoot),
        out is UserList <==> auth_kind is UserList,
        out is OpenIdConnect <==> auth_kind is OpenIdConnect,
))]
pub fn policy_digest_route(auth_kind: AuthModeKind) -> PolicyDigestRoute {
    match auth_kind {
        AuthModeKind::Disabled => PolicyDigestRoute::Empty,
        AuthModeKind::SingleRoot | AuthModeKind::InsecureLocalRoot => PolicyDigestRoute::Superuser,
        AuthModeKind::UserList => PolicyDigestRoute::UserList,
        AuthModeKind::OpenIdConnect => PolicyDigestRoute::OpenIdConnect,
    }
}

/// Saturating memory charge for one key range entry (`start_len + end_len + 48`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 48,
        out >= start_len,
        out >= end_len,
        (start_len as int + end_len as int + 48 <= usize::MAX as int)
            ==> out as int == start_len as int + end_len as int + 48,
        (start_len as int + end_len as int + 48 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn key_range_memory_bytes(start_len: usize, end_len: usize) -> usize {
    let s = if start_len <= usize::MAX - end_len {
        start_len + end_len
    } else {
        usize::MAX
    };
    if s <= usize::MAX - 48 {
        s + 48
    } else {
        usize::MAX
    }
}

/// Saturating memory charge for one label entry (`capacity + 32`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 32,
        out >= capacity,
        (capacity as int + 32 <= usize::MAX as int)
            ==> out as int == capacity as int + 32,
        (capacity as int + 32 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn label_entry_memory_bytes(capacity: usize) -> usize {
    if capacity <= usize::MAX - 32 {
        capacity + 32
    } else {
        usize::MAX
    }
}

/// Whether a CIDR block's network address and a caller's address belong to the same IP family.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (network_is_ipv4 == address_is_ipv4),
))]
pub fn address_block_family_match(network_is_ipv4: bool, address_is_ipv4: bool) -> bool {
    network_is_ipv4 == address_is_ipv4
}

/// Classifies a caller's transport address against an optional CIDR rule block.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Anywhere <==> !has_block,
        out is Unknown <==> has_block && !has_address,
        out is Inside <==> has_block && has_address && block_contains,
        out is Outside <==> has_block && has_address && !block_contains,
))]
pub fn remote_place_kind(has_block: bool, has_address: bool, block_contains: bool) -> RemotePlaceKind {
    if !has_block {
        RemotePlaceKind::Anywhere
    } else if !has_address {
        RemotePlaceKind::Unknown
    } else if block_contains {
        RemotePlaceKind::Inside
    } else {
        RemotePlaceKind::Outside
    }
}
