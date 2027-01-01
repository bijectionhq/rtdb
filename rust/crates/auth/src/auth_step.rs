//! Pure verified decision steps carved from `auth/src/lib.rs`.
//!
//! Covers CIDR prefix bounds and decimal parsing, password-authentication admission gates, policy-digest routing, and remote-address place classification.
//!
//! `verification/verus/auth_db_engine_steps` mounts this file and `rust/crates/auth` verifies it in place.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Coarse authentication configuration mode for pure policy and password routing.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthModeKind {
    Disabled,
    SingleRoot,
    InsecureLocalRoot,
    UserList,
    OpenIdConnect,
}

/// Which password-verification branch handles a password login attempt.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PasswordAuthRoute {
    SingleRoot,
    UserList,
    OpenIdConnect,
    Disabled,
}

/// Which grant-id collection mode computes the canonical configured policy digest.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyDigestRoute {
    Empty,
    Superuser,
    UserList,
    OpenIdConnect,
}

/// Where a caller's remote address stands relative to an optional rule CIDR block.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn decimal_prefix(bytes: Seq<u8>, limit: u8) -> Option<u8> {
    if bytes.len() < 1 || bytes.len() > 3
        || !(b'0' <= bytes[0] <= b'9')
        || (bytes.len() >= 2 && !(b'0' <= bytes[1] <= b'9'))
        || (bytes.len() == 3 && !(b'0' <= bytes[2] <= b'9'))
    {
        None
    } else {
        let first = bytes[0] as int - b'0' as int;
        let value = if bytes.len() == 1 {
            first
        } else {
            let pair = first * 10 + (bytes[1] as int - b'0' as int);
            if bytes.len() == 2 { pair } else { pair * 10 + (bytes[2] as int - b'0' as int) }
        };
        if value <= limit as int { Some(value as u8) } else { None }
    }
}

}

/// Parses a 1..=3 ASCII decimal digit CIDR prefix length bounded by `max_prefix`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == decimal_prefix(prefix@, max_prefix),
        out matches Some(v) ==> v <= max_prefix,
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
        prefix matches Some(bytes) ==> out == decimal_prefix(bytes@, if is_ipv4 { 32u8 } else { 128u8 }),
        out matches Some(v) ==> v <= if is_ipv4 { 32u8 } else { 128u8 },
))]
pub fn resolve_prefix_length(is_ipv4: bool, prefix: Option<&[u8]>) -> Option<u8> {
    let max_prefix = cidr_prefix_max(is_ipv4);
    match prefix {
        None => Some(max_prefix),
        Some(bytes) => parse_cidr_prefix(bytes, max_prefix),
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

/// A decoy supplies work for a missing name and carries no account identity.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PasswordCheck<P, I> {
    Listed(P, I),
    Decoy(P),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        listed matches Some((hash, id)) ==> out == Some(PasswordCheck::Listed(hash, id)),
        listed is None && first is None ==> out is None,
        first matches Some(hash) ==> (listed is None ==> out == Some(PasswordCheck::Decoy(hash))),
))]
pub(crate) fn password_check<P, I>(listed: Option<(P, I)>, first: Option<P>) -> Option<PasswordCheck<P, I>> {
    match listed {
        Some((hash, id)) => Some(PasswordCheck::Listed(hash, id)),
        None => match first {
            Some(hash) => Some(PasswordCheck::Decoy(hash)),
            None => None,
        },
    }
}

/// A successful hash check proves only the incarnation bound to that name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (verified && check is Listed),
        check matches PasswordCheck::Listed(_, id) ==> out == if verified { Some(id) } else { None },
))]
pub(crate) fn user_list_password_admits<P, I>(check: PasswordCheck<P, I>, verified: bool) -> Option<I> {
    match check {
        PasswordCheck::Listed(_, id) if verified => Some(id),
        PasswordCheck::Listed(_, _) | PasswordCheck::Decoy(_) => None,
    }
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

/// Only the methods that present a secret to the listener require the encrypted transport.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (password || client_credentials),
))]
pub fn needs_secret_transport(password: bool, client_credentials: bool) -> bool {
    password || client_credentials
}

/// A client identifier is never an account name for the first matching login rule.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if client_credentials { None } else { asked },
))]
pub fn rule_name<T>(client_credentials: bool, asked: Option<T>) -> Option<T> {
    if client_credentials { None } else { asked }
}

/// What a caller is told whose login was proved and refused.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Refusal {
    /// The same answer as to a wrong password.
    Password,
    /// The same answer as to a wrong client secret.
    Client,
    Unauthenticated,
}

/// A refused login reads like one whose secret was wrong, so its answer does not tell that the secret was right.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Password <==> password,
        out is Client <==> (!password && client_credentials),
))]
pub(crate) fn refusal_step(password: bool, client_credentials: bool) -> Refusal {
    if password {
        Refusal::Password
    } else if client_credentials {
        Refusal::Client
    } else {
        Refusal::Unauthenticated
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PasswordAccounts {
    SingleRoot,
    Listed { count: usize, trust: bool },
    None,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> accounts is SingleRoot || (accounts matches PasswordAccounts::Listed { count, trust }
        && count == 1 && !trust),
))]
pub fn one_password_account(accounts: PasswordAccounts) -> bool {
    match accounts {
        PasswordAccounts::SingleRoot => true,
        PasswordAccounts::Listed { count, trust } => count == 1 && !trust,
        PasswordAccounts::None => false,
    }
}

/// The part of an IPv6 address that names its source: the network of 64 bits, since one host has every address of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >> 64 == bits >> 64, out & 0xffff_ffff_ffff_ffff == 0,
))]
pub(crate) fn source_network(bits: u128) -> u128 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((bits & !0xffff_ffff_ffff_ffffu128) >> 64 == bits >> 64) by (bit_vector);
        assert((bits & !0xffff_ffff_ffff_ffffu128) & 0xffff_ffff_ffff_ffff == 0) by (bit_vector);
    }
    bits & !0xffff_ffff_ffff_ffffu128
}

/// One actor may have every place only where nobody else can log in, by an account or by a bearer token.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_account && !bearers))]
pub(crate) fn sole_actor(one_account: bool, bearers: bool) -> bool {
    one_account && !bearers
}

/// Only the explicit development mode supplies an owner without a login.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> mode is InsecureLocalRoot))]
pub fn embedded_owner(mode: AuthModeKind) -> bool {
    matches!(mode, AuthModeKind::InsecureLocalRoot)
}

/// An account with no configured policy has the denied one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        configured matches Some(policy) ==> out == policy,
        configured is None ==> out == denied,
))]
pub(crate) fn policy_or_denied<'a, P>(configured: Option<&'a P>, denied: &'a P) -> &'a P {
    match configured {
        Some(policy) => policy,
        None => denied,
    }
}

/// A listed account named like the fixed root still has its own incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        mode is UserList ==> out == listed,
        (mode is SingleRoot || mode is InsecureLocalRoot) ==> out == if root_name { Some(fixed) } else { None },
        (mode is Disabled || mode is OpenIdConnect) ==> out is None,
))]
pub(crate) fn account_incarnation<T>(mode: AuthModeKind, root_name: bool, fixed: T, listed: Option<T>) -> Option<T> {
    match mode {
        AuthModeKind::UserList => listed,
        AuthModeKind::SingleRoot | AuthModeKind::InsecureLocalRoot => if root_name { Some(fixed) } else { None },
        AuthModeKind::Disabled | AuthModeKind::OpenIdConnect => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        typed is Some ==> out == typed,
        typed is None && mode is InsecureLocalRoot ==> out == Some(root),
        typed is None && !(mode is InsecureLocalRoot) ==> out is None,
))]
pub fn trusted_name<T>(mode: AuthModeKind, typed: Option<T>, root: T) -> Option<T> {
    match typed {
        Some(name) => Some(name),
        None if embedded_owner(mode) => Some(root),
        None => None,
    }
}
