//! Pure Verus-verified pool-kind classification, client hostname routing, role/access URI
//! selection, placement validation, and certificate subject decoding decisions for
//! `identity/src/subject.rs`.
//!
//! `verification/verus/w12_aigabw_steps` mounts this file and `rust/crates/identity` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure discriminator of `NodePool` variants.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PoolTag {
    Control,
    Ingress,
    Keeper,
    Data,
}

/// How `ClientDomain::hostname` formats the certified client listener DNS name for a pool.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HostnameMode {
    None,
    Wildcard,
    PoolPrefixed,
}

/// Which RTDB role URI, if any, a `PoolRole` carries in its certificate.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RoleUriKind {
    Follower,
    AnalyticalReader,
    None,
}

/// Pure discriminator of `Access` variants for Logkeeper role URI formatting.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AccessUriKind {
    Writer,
    Reader,
}

/// Pure discriminator of `CertificatePlacement` variants.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlacementTag {
    StorageDomain,
    KeeperZone,
}

/// Classifies a pool name into its reserved pool tag (`Control`, `Ingress`, `Keeper`) or `Data`.
#[cfg_attr(verus_keep_ghost, verus_spec(tag =>
    ensures
        tag is Control <==> is_control,
        tag is Ingress <==> (!is_control && is_ingress),
        tag is Keeper <==> (!is_control && !is_ingress && is_keeper),
        tag is Data <==> (!is_control && !is_ingress && !is_keeper),
))]
pub fn pool_tag_from_name(is_control: bool, is_ingress: bool, is_keeper: bool) -> PoolTag {
    if is_control {
        PoolTag::Control
    } else if is_ingress {
        PoolTag::Ingress
    } else if is_keeper {
        PoolTag::Keeper
    } else {
        PoolTag::Data
    }
}

/// Whether a `PoolTag` names the control pool.
#[cfg_attr(verus_keep_ghost, verus_spec(is_ctrl =>
    ensures
        is_ctrl == (tag is Control),
))]
pub fn pool_tag_is_control(tag: PoolTag) -> bool {
    matches!(tag, PoolTag::Control)
}

/// Whether a `PoolTag` names the ingress pool.
#[cfg_attr(verus_keep_ghost, verus_spec(is_ing =>
    ensures
        is_ing == (tag is Ingress),
))]
pub fn pool_tag_is_ingress(tag: PoolTag) -> bool {
    matches!(tag, PoolTag::Ingress)
}

/// Determines the client-listener hostname mode for a pool: control and keeper pools have none,
/// ingress uses a wildcard, and data pools use `<pool>.<domain>`.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        mode is None <==> (tag is Control || tag is Keeper),
        mode is Wildcard <==> (tag is Ingress),
        mode is PoolPrefixed <==> (tag is Data),
))]
pub fn client_hostname_mode(tag: PoolTag) -> HostnameMode {
    match tag {
        PoolTag::Control | PoolTag::Keeper => HostnameMode::None,
        PoolTag::Ingress => HostnameMode::Wildcard,
        PoolTag::Data => HostnameMode::PoolPrefixed,
    }
}

/// Determines the RTDB role URI kind for a pool role: only `Follower` and `AnalyticalReader` carry one.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        kind is Follower <==> is_follower,
        kind is AnalyticalReader <==> (!is_follower && is_analytical_reader),
        kind is None <==> (!is_follower && !is_analytical_reader),
))]
pub fn role_uri_kind(is_follower: bool, is_analytical_reader: bool) -> RoleUriKind {
    if is_follower {
        RoleUriKind::Follower
    } else if is_analytical_reader {
        RoleUriKind::AnalyticalReader
    } else {
        RoleUriKind::None
    }
}

/// Selects the Logkeeper access URI kind (`Writer` or `Reader`).
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        kind is Writer <==> is_writer,
        kind is Reader <==> !is_writer,
))]
pub fn access_uri_kind(is_writer: bool) -> AccessUriKind {
    if is_writer {
        AccessUriKind::Writer
    } else {
        AccessUriKind::Reader
    }
}

/// Whether a certificate placement names a storage domain.
#[cfg_attr(verus_keep_ghost, verus_spec(has_dom =>
    ensures
        has_dom == (tag is StorageDomain),
))]
pub fn placement_is_domain(tag: PlacementTag) -> bool {
    matches!(tag, PlacementTag::StorageDomain)
}

/// Whether a certificate placement names a keeper availability zone.
#[cfg_attr(verus_keep_ghost, verus_spec(has_zone =>
    ensures
        has_zone == (tag is KeeperZone),
))]
pub fn placement_is_zone(tag: PlacementTag) -> bool {
    matches!(tag, PlacementTag::KeeperZone)
}

/// Whether a `NodeSubject` may carry a storage domain placement: only data-pool subjects may.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == is_data_pool,
))]
pub fn subject_domain_admitted(is_data_pool: bool) -> bool {
    is_data_pool
}

/// Whether two peers share the same home: same pool address and agreeing optional storage domain.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_pool && domains_agree),
))]
pub fn same_home_admitted(same_pool: bool, domains_agree: bool) -> bool {
    same_pool && domains_agree
}

/// Whether a decoded certificate URI set carries all three required core URIs (`node`, `cell`, `pool`).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (has_node && has_cell && has_pool),
))]
pub fn decoded_core_uris_present(has_node: bool, has_cell: bool, has_pool: bool) -> bool {
    has_node && has_cell && has_pool
}

/// Whether a decoded node URI holds a canonical hyphenated nonzero UUID.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (parsed_ok && canonical_matches && nonzero_ok),
))]
pub fn canonical_node_uuid_valid(
    parsed_ok: bool,
    canonical_matches: bool,
    nonzero_ok: bool,
) -> bool {
    parsed_ok && canonical_matches && nonzero_ok
}
