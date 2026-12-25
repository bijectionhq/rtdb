//! Pure verified AWS attestation, Private CA issuance, register lookup, and credential/origin policy rules for `rtdb-identity-aws`.
//!
//! `verification/verus/infra_small_crates` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classified task role derived from an AWS assumed-role name.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TaskRoleKind {
    Control,
    Ingress,
    Member,
    Follower,
    AnalyticalReader,
    Rejected,
}

/// Decides the task role from its segment count, `rtdb` prefix, home-account status, reserved pool status, and role kind code.
/// `kind_code`: 1 = `control`, 2 = `ingress`, 3 = `node`/`worker`, 4 = `follower`, 5 = `analytical`, other = unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Control <==> (is_rtdb && part_count == 3 && home && kind_code == 1),
        out is Ingress <==> (is_rtdb && part_count == 3 && home && kind_code == 2),
        out is Member <==> (is_rtdb && part_count == 4 && !is_reserved_pool && kind_code == 3),
        out is Follower <==> (is_rtdb && part_count == 4 && !is_reserved_pool && kind_code == 4),
        out is AnalyticalReader <==> (is_rtdb && part_count == 4 && !is_reserved_pool && kind_code == 5),
))]
pub fn task_role_kind(
    part_count: usize,
    is_rtdb: bool,
    home: bool,
    is_reserved_pool: bool,
    kind_code: u8,
) -> TaskRoleKind {
    if !is_rtdb {
        return TaskRoleKind::Rejected;
    }
    if part_count == 3 && home {
        if kind_code == 1 {
            TaskRoleKind::Control
        } else if kind_code == 2 {
            TaskRoleKind::Ingress
        } else {
            TaskRoleKind::Rejected
        }
    } else if part_count == 4 && !is_reserved_pool {
        if kind_code == 3 {
            TaskRoleKind::Member
        } else if kind_code == 4 {
            TaskRoleKind::Follower
        } else if kind_code == 5 {
            TaskRoleKind::AnalyticalReader
        } else {
            TaskRoleKind::Rejected
        }
    } else {
        TaskRoleKind::Rejected
    }
}

/// Whether the caller account owns the pool namespace (`home` owns non-`m-` pools; member accounts own only their own `m-<account>-` pools).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((home && !has_member_prefix) || (!home && has_member_prefix && owner_matches_account)),
))]
pub fn member_pool_owner_admitted(
    home: bool,
    has_member_prefix: bool,
    owner_matches_account: bool,
) -> bool {
    if home {
        !has_member_prefix
    } else {
        has_member_prefix && owner_matches_account
    }
}

/// Whether the caller's cell-account state admits issuance (home always admitted; member must be `Open`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (home || account_open),
))]
pub fn member_account_admitted(home: bool, account_open: bool) -> bool {
    home || account_open
}

/// High-level attestation dispatch route for an AWS caller ARN.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttestRoute {
    Keeper,
    RejectNonKeeperZone,
    Operator,
    Task,
}

/// Routes an attested caller to keeper attestation, non-keeper zone refusal, operator attestation, or task attestation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keeper <==> (has_keepers && is_home && role_is_keeper),
        out is RejectNonKeeperZone <==> (!(has_keepers && is_home && role_is_keeper) && has_requested_zone),
        out is Operator <==> (!(has_keepers && is_home && role_is_keeper) && !has_requested_zone && is_operator_prefix && !operator_is_task_kind),
        out is Task <==> (!(has_keepers && is_home && role_is_keeper) && !has_requested_zone && !(is_operator_prefix && !operator_is_task_kind)),
))]
pub fn attest_route(
    has_keepers: bool,
    is_home: bool,
    role_is_keeper: bool,
    has_requested_zone: bool,
    is_operator_prefix: bool,
    operator_is_task_kind: bool,
) -> AttestRoute {
    if has_keepers && is_home && role_is_keeper {
        AttestRoute::Keeper
    } else if has_requested_zone {
        AttestRoute::RejectNonKeeperZone
    } else if is_operator_prefix && !operator_is_task_kind {
        AttestRoute::Operator
    } else {
        AttestRoute::Task
    }
}

/// Whether an operator caller is in the home account with a single-segment non-empty session name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_home && session_non_empty && !session_has_slash),
))]
pub fn operator_caller_admitted(
    is_home: bool,
    session_non_empty: bool,
    session_has_slash: bool,
) -> bool {
    is_home && session_non_empty && !session_has_slash
}

/// Whether an EC2 instance ID hex suffix has a valid AWS length (`8` or `17` lowercase hex digits).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (suffix_len == 8 || suffix_len == 17),
))]
pub fn instance_id_len_valid(suffix_len: usize) -> bool {
    suffix_len == 8 || suffix_len == 17
}

/// Whether `byte` is a lowercase hexadecimal ASCII digit (`0`..=`9` or `a`..=`f`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((b'0' <= byte && byte <= b'9') || (b'a' <= byte && byte <= b'f')),
))]
pub fn lower_hex_byte(byte: u8) -> bool {
    (b'0' <= byte && byte <= b'9') || (b'a' <= byte && byte <= b'f')
}

/// Whether an ECS task session identifier has the exact 32-hex-digit UUID length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (len == 32),
))]
pub fn task_node_len_valid(len: usize) -> bool {
    len == 32
}

/// HTTP status code returned by the Lambda issuance handler (`200` on success, `403` on forbidden, `503` otherwise).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ok ==> out == 200u16,
        (!ok && is_forbidden) ==> out == 403u16,
        (!ok && !is_forbidden) ==> out == 503u16,
))]
pub fn issuance_http_status(ok: bool, is_forbidden: bool) -> u16 {
    if ok {
        200
    } else if is_forbidden {
        403
    } else {
        503
    }
}

/// Whether a `DescribeInstances` response binds the exact reservation count, instance count, owner account, and instance ID.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reservation_count == 1 && instance_count == 1 && owner_matches && instance_matches),
))]
pub fn ec2_placement_matches(
    reservation_count: usize,
    instance_count: usize,
    owner_matches: bool,
    instance_matches: bool,
) -> bool {
    reservation_count == 1 && instance_count == 1 && owner_matches && instance_matches
}

/// Validation result for Private CA certificate leaf and chain parts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CertPartsCheck {
    Complete,
    MissingLeaf,
    MissingChain,
}

/// Requires both a non-empty leaf certificate and a non-empty issuer chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MissingLeaf <==> !has_leaf,
        out is MissingChain <==> (has_leaf && !has_chain),
        out is Complete <==> (has_leaf && has_chain),
))]
pub fn cert_parts_present(has_leaf: bool, has_chain: bool) -> CertPartsCheck {
    if !has_leaf {
        CertPartsCheck::MissingLeaf
    } else if !has_chain {
        CertPartsCheck::MissingChain
    } else {
        CertPartsCheck::Complete
    }
}

/// Whether a Function URL is an HTTPS URL with a host and without fragment or userinfo.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_https && has_host && !has_fragment && !has_username && !has_password),
))]
pub fn function_url_valid(
    is_https: bool,
    has_host: bool,
    has_fragment: bool,
    has_username: bool,
    has_password: bool,
) -> bool {
    is_https && has_host && !has_fragment && !has_username && !has_password
}

/// Classification of an HTTP response status from the Lambda Function URL.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FunctionResponseAction {
    Success,
    Refused,
    Unavailable,
}

/// Classifies a Function URL HTTP status: 403 is definite refusal, 2xx is success, all else is unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Refused <==> (status == 403),
        out is Success <==> (status >= 200 && status < 300),
        out is Unavailable <==> (status != 403 && !(status >= 200 && status < 300)),
))]
pub fn function_response_action(status: u16) -> FunctionResponseAction {
    if status == 403 {
        FunctionResponseAction::Refused
    } else if status >= 200 && status < 300 {
        FunctionResponseAction::Success
    } else {
        FunctionResponseAction::Unavailable
    }
}

/// Whether an S3 issuer register object's content length is within `1..=max_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_len && len >= 1 && len <= max_bytes),
))]
pub fn register_size_valid(has_len: bool, len: i64, max_bytes: i64) -> bool {
    has_len && len >= 1 && len <= max_bytes
}

/// Outcome of an S3 `GetObject` error on an issuer register.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RegisterUnreadAction {
    PermissionDenied,
    Absent,
    Unavailable,
}

/// Only HTTP 404 with `NoSuchKey` is absence; HTTP 403 is definite permission denial; all else is unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is PermissionDenied <==> (status == Some(403u16)),
        out is Absent <==> (status == Some(404u16) && is_no_such_key),
        out is Unavailable <==> (status != Some(403u16) && !(status == Some(404u16) && is_no_such_key)),
))]
pub fn register_unread_action(status: Option<u16>, is_no_such_key: bool) -> RegisterUnreadAction {
    match status {
        Some(403) => RegisterUnreadAction::PermissionDenied,
        Some(404) if is_no_such_key => RegisterUnreadAction::Absent,
        _ => RegisterUnreadAction::Unavailable,
    }
}

/// Whether an ECS credential configuration avoids `AWS_CONTAINER_CREDENTIALS_FULL_URI`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !has_full_uri,
))]
pub fn ecs_source_admitted(has_full_uri: bool) -> bool {
    !has_full_uri
}

/// Whether a host strictly extends an AWS regional service prefix (`host.len() > prefix.len() && host.starts_with(prefix)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (starts_with && host_len > prefix_len),
))]
pub fn host_under_prefix(host_len: usize, prefix_len: usize, starts_with: bool) -> bool {
    starts_with && host_len > prefix_len
}

/// Whether a configured AWS HTTPS origin is an exact origin without path, query, userinfo, or fragment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_https && has_host && path_empty_or_slash && !has_query && !has_userinfo_or_fragment),
))]
pub fn https_origin_valid(
    is_https: bool,
    has_host: bool,
    path_empty_or_slash: bool,
    has_query: bool,
    has_userinfo_or_fragment: bool,
) -> bool {
    is_https && has_host && path_empty_or_slash && !has_query && !has_userinfo_or_fragment
}

/// Whether `byte` is permitted in an IMDSv2 IAM instance-profile role name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        (b'a' <= byte && byte <= b'z')
        || (b'A' <= byte && byte <= b'Z')
        || (b'0' <= byte && byte <= b'9')
        || byte == b'+' || byte == b'=' || byte == b',' || byte == b'.'
        || byte == b'@' || byte == b'_' || byte == b'-'
    ),
))]
pub fn imds_role_char_valid(byte: u8) -> bool {
    (b'a' <= byte && byte <= b'z')
        || (b'A' <= byte && byte <= b'Z')
        || (b'0' <= byte && byte <= b'9')
        || byte == b'+'
        || byte == b'='
        || byte == b','
        || byte == b'.'
        || byte == b'@'
        || byte == b'_'
        || byte == b'-'
}

/// Whether an AWS credential metadata document reports success and carries non-empty access key, secret key, and token.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (code_ok && access_non_empty && secret_non_empty && token_non_empty),
))]
pub fn metadata_document_valid(
    code_ok: bool,
    access_non_empty: bool,
    secret_non_empty: bool,
    token_non_empty: bool,
) -> bool {
    code_ok && access_non_empty && secret_non_empty && token_non_empty
}

/// Whether an ECS container credential relative URI is strictly origin-form (`/path`, never `//host`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (starts_with_slash && !starts_with_double_slash),
))]
pub fn container_uri_valid(starts_with_slash: bool, starts_with_double_slash: bool) -> bool {
    starts_with_slash && !starts_with_double_slash
}
