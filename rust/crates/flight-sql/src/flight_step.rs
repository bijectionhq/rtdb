//! Pure protocol, ticket, header, session-routing and ingest-mode decision steps
//! for the Arrow Flight SQL server.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const CUT_DB_HEX_LEN: usize = 32;

/// Pure decoded bulk-ingest table definition mode.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IngestDecision {
    AppendOnExists,
    CreateOnMissing,
    AppendOrCreate,
}

/// Pure wire tag classification for sealed Flight SQL tickets.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum TicketKind {
    Empty,
    Run,
    Inspect,
    Transaction,
    PartitionRun,
}

/// Pure session-routing decision for an incoming Flight SQL call.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RouteVerdict {
    SessionClosed,
    WrongDatabase,
    Allowed,
}

/// Pure classification of a `SetSessionOptions` key.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SessionOptionKind {
    Catalog,
    Schema,
    Unknown,
}

/// Pure `EndTransaction` action tag (`1` = Commit, `2` = Rollback).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EndTxAction {
    Commit,
    Rollback,
}

/// The values that a call gives for a header that it may name once.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HeaderValues<T> {
    Absent,
    Single(T),
    Repeated,
}

/// Judges a header by its first value and by whether a second one follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Absent <==> first is None,
    out is Repeated <==> (first is Some && second),
    first is Some && !second ==> out == HeaderValues::Single(first->0),
))]
pub(crate) fn header_values<T>(first: Option<T>, second: bool) -> HeaderValues<T> {
    match first {
        None => HeaderValues::Absent,
        Some(_) if second => HeaderValues::Repeated,
        Some(value) => HeaderValues::Single(value),
    }
}

/// Decodes Flight SQL `TableDefinitionOptions` `(if_exists, if_not_exist)` into a supported [`IngestDecision`].
/// Protocol codes: `if_exists`: `0` = Unspecified, `2` = Append; `if_not_exist`: `0` = Unspecified, `1` = Create.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(IngestDecision::AppendOnExists) <==> (if_exists == 2 && if_not_exist == 0),
    out == Some(IngestDecision::CreateOnMissing) <==> (if_exists == 0 && if_not_exist == 1),
    out == Some(IngestDecision::AppendOrCreate) <==> ((if_exists == 0 && if_not_exist == 0) || (if_exists == 2 && if_not_exist == 1)),
    out is None <==> !((if_exists == 0 || if_exists == 2) && (if_not_exist == 0 || if_not_exist == 1)),
))]
pub(crate) fn decode_ingest_mode(if_exists: i32, if_not_exist: i32) -> Option<IngestDecision> {
    if (if_exists != 0 && if_exists != 2) || (if_not_exist != 0 && if_not_exist != 1) {
        return None;
    }
    if if_exists == 2 && if_not_exist == 0 {
        Some(IngestDecision::AppendOnExists)
    } else if if_exists == 0 && if_not_exist == 1 {
        Some(IngestDecision::CreateOnMissing)
    } else {
        Some(IngestDecision::AppendOrCreate)
    }
}

/// Computes the effective parallel partition slice count `max(configured_slices, clamped_endpoints, 1)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 1u32,
    out >= configured_slices,
    (endpoint_count <= u32::MAX as usize) ==> out >= endpoint_count as u32,
    (endpoint_count > u32::MAX as usize) ==> out == u32::MAX,
))]
pub(crate) fn effective_parallel_slices(configured_slices: u32, endpoint_count: usize) -> u32 {
    let endpoints: u32 = if endpoint_count > (u32::MAX as usize) {
        u32::MAX
    } else {
        endpoint_count as u32
    };
    let wider = if configured_slices >= endpoints { configured_slices } else { endpoints };
    if wider >= 1 { wider } else { 1 }
}

/// Validates that all Flight transport timeouts, budgets, slice counts and endpoint URIs are positive and non-empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (all_timeouts_positive && max_msg_bytes > 0 && max_calls > 0 && max_leases > 0
        && parallel_slices > 0 && !stateless_mem_zero && !any_blank_uri),
))]
pub(crate) fn transport_config_valid(
    all_timeouts_positive: bool,
    max_msg_bytes: usize,
    max_calls: usize,
    max_leases: usize,
    parallel_slices: u32,
    stateless_mem_zero: bool,
    any_blank_uri: bool,
) -> bool {
    all_timeouts_positive
        && max_msg_bytes != 0
        && max_calls != 0
        && max_leases != 0
        && parallel_slices != 0
        && !stateless_mem_zero
        && !any_blank_uri
}

/// Maps the leading ticket discriminator byte to its [`TicketKind`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(TicketKind::Empty) <==> tag == 0u8,
    out == Some(TicketKind::Run) <==> tag == 1u8,
    out == Some(TicketKind::Inspect) <==> tag == 2u8,
    out == Some(TicketKind::Transaction) <==> tag == 3u8,
    out == Some(TicketKind::PartitionRun) <==> tag == 4u8,
    out is None <==> tag > 4u8,
))]
pub(crate) fn ticket_tag_kind(tag: u8) -> Option<TicketKind> {
    match tag {
        0 => Some(TicketKind::Empty),
        1 => Some(TicketKind::Run),
        2 => Some(TicketKind::Inspect),
        3 => Some(TicketKind::Transaction),
        4 => Some(TicketKind::PartitionRun),
        _ => None,
    }
}

/// Whether a ticket variant carries an announced-column digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (kind is Run || kind is PartitionRun || kind is Transaction),
))]
pub(crate) fn ticket_has_announced_columns(kind: TicketKind) -> bool {
    matches!(kind, TicketKind::Run | TicketKind::PartitionRun | TicketKind::Transaction)
}

/// The statement that a ticket is redeemed under.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum TicketStatement {
    /// The answer of an empty ticket reads nothing.
    Nothing,
    /// One of the node, for a reader that holds no session of the database.
    Reader,
    /// One of the session, whose attempts share no read.
    Session,
    /// One of the open transaction, whose kept read every attempt uses.
    Transaction,
}

/// Which statement redeems a ticket of `kind`. Only a run is `stateless`, since the other tickets name what a session holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> kind is Empty,
    out is Reader <==> (stateless && (kind is Run || kind is PartitionRun)),
    out is Session <==> (kind is Inspect || (!stateless && (kind is Run || kind is PartitionRun))),
    out is Transaction <==> kind is Transaction,
))]
pub(crate) fn ticket_statement(kind: TicketKind, stateless: bool) -> TicketStatement {
    match kind {
        TicketKind::Empty => TicketStatement::Nothing,
        TicketKind::Transaction => TicketStatement::Transaction,
        TicketKind::Inspect => TicketStatement::Session,
        TicketKind::Run | TicketKind::PartitionRun => {
            if stateless { TicketStatement::Reader } else { TicketStatement::Session }
        }
    }
}

/// Validates the mutual-exclusion invariants of a Flight SQL `Run`/`PartitionRun` ticket basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!(has_valid_at && has_valid_range)
        && (!has_valid_at || valid_at_ok)),
))]
pub(crate) fn run_basis_valid(
    has_valid_at: bool,
    valid_at_ok: bool,
    has_valid_range: bool,
) -> bool {
    !(has_valid_at && has_valid_range)
        && (!has_valid_at || valid_at_ok)
}

/// Validates the valid-time invariants of a session-bound transaction ticket.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((!has_valid_at || valid_at_ok)),
))]
pub(crate) fn transaction_query_valid(
    has_valid_at: bool,
    valid_at_ok: bool,
) -> bool {
    (!has_valid_at || valid_at_ok)
}

/// Whether a `PartitionRun` ticket carries both a partition slice and an exact log cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (has_partition && has_exact_cut)))]
pub(crate) fn partition_run_admitted(has_partition: bool, has_exact_cut: bool) -> bool {
    has_partition && has_exact_cut
}

/// Whether an `x-rtdb-cut` header has a 32-char database id hex prefix and a non-empty ASCII digit position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (db_hex_len == CUT_DB_HEX_LEN && pos_nonempty && pos_all_digits),
))]
pub(crate) fn cut_header_shape_valid(
    db_hex_len: usize,
    pos_nonempty: bool,
    pos_all_digits: bool,
) -> bool {
    db_hex_len == CUT_DB_HEX_LEN && pos_nonempty && pos_all_digits
}

/// Decodes one lowercase hexadecimal ASCII byte (`0-9`, `a-f`) to its nibble value `0..=15`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> (n <= 15u8
        && ((b'0' <= byte && byte <= b'9' && n == byte - b'0')
            || (b'a' <= byte && byte <= b'f' && n == byte - b'a' + 10))),
    out is None <==> !((b'0' <= byte && byte <= b'9') || (b'a' <= byte && byte <= b'f')),
))]
pub(crate) fn lower_hex_nibble(byte: u8) -> Option<u8> {
    if b'0' <= byte && byte <= b'9' {
        Some(byte - b'0')
    } else if b'a' <= byte && byte <= b'f' {
        Some(byte - b'a' + 10)
    } else {
        None
    }
}

/// Whether request valid-time headers avoid combining `x-rtdb-valid-at` with `x-rtdb-valid-from` or `x-rtdb-valid-to`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(has_valid_at && (has_valid_from || has_valid_to)),
))]
pub(crate) fn valid_time_headers_compatible(
    has_valid_at: bool,
    has_valid_from: bool,
    has_valid_to: bool,
) -> bool {
    !(has_valid_at && (has_valid_from || has_valid_to))
}

/// Resolves whether a Flight SQL session call is admitted for the target database and close mode.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is SessionClosed <==> (!is_close && is_closed),
    out is WrongDatabase <==> ((is_close || !is_closed) && !same_database),
    out is Allowed <==> ((is_close || !is_closed) && same_database),
))]
pub(crate) fn session_route_allowed(
    is_close: bool,
    is_closed: bool,
    same_database: bool,
) -> RouteVerdict {
    if !is_close && is_closed {
        RouteVerdict::SessionClosed
    } else if !same_database {
        RouteVerdict::WrongDatabase
    } else {
        RouteVerdict::Allowed
    }
}

/// Computes the Flight SQL `SetSessionOptions` error code (`1` = unknown name, `2` = invalid value, `None` = ok).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match kind {
        SessionOptionKind::Catalog => if is_string && (is_empty || value_matches) { None } else { Some(2i32) },
        SessionOptionKind::Schema => if is_string && value_matches { None } else { Some(2i32) },
        SessionOptionKind::Unknown => Some(1i32),
    },
))]
pub(crate) fn set_session_option_error(
    kind: SessionOptionKind,
    is_string: bool,
    value_matches: bool,
    is_empty: bool,
) -> Option<i32> {
    match kind {
        SessionOptionKind::Catalog => {
            if is_string && (is_empty || value_matches) { None } else { Some(2) }
        }
        SessionOptionKind::Schema => {
            if is_string && value_matches { None } else { Some(2) }
        }
        SessionOptionKind::Unknown => Some(1),
    }
}

/// Decodes a Flight SQL `EndTransaction` action integer (`1` = Commit, `2` = Rollback).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(EndTxAction::Commit) <==> code == 1i32,
    out == Some(EndTxAction::Rollback) <==> code == 2i32,
    out is None <==> (code != 1i32 && code != 2i32),
))]
pub(crate) fn end_transaction_action(code: i32) -> Option<EndTxAction> {
    match code {
        1 => Some(EndTxAction::Commit),
        2 => Some(EndTxAction::Rollback),
        _ => None,
    }
}

/// Whether a leased resource owner matches the calling principal and placement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_principal && same_placement)))]
pub(crate) fn resource_owner_matches(same_principal: bool, same_placement: bool) -> bool {
    same_principal && same_placement
}
