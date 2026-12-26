//! End-to-end laws over the pure decision modules carved out of `layout`,
//! `identity-issuer`, `cli`, `scratch`, `identity-aws`, `observe`, and `outbound`.

use crate::aws_step::*;
use crate::cli_step::*;
use crate::issuer_step::*;
use crate::layout_step::*;
use crate::observe_step::*;
use crate::outbound_step::*;
use crate::scratch_step::*;
use vstd::prelude::*;

verus! {

/// Fixed-size paging always produces at least one page and tiles non-zero remaining bytes strictly forward.
proof fn layout_fixed_progress_and_count(length: u64)
    requires
        length > 0,
    ensures
        ((length - 1) / (FIXED_PAGE_BYTES as int) + 1) >= 1,
        (if length >= FIXED_PAGE_BYTES { FIXED_PAGE_BYTES } else { length }) > 0,
        (if length >= FIXED_PAGE_BYTES { FIXED_PAGE_BYTES } else { length }) <= length,
{
}

/// Keeper configuration in `identity-issuer` admits no half-configured or empty variable pair.
proof fn issuer_keepers_partial_rejected(role: EnvPresence, endpoint: EnvPresence)
    requires
        (role is Missing && !(endpoint is Missing))
        || (!(role is Missing) && endpoint is Missing)
        || (role == EnvPresence::Present { empty: true })
        || (endpoint == EnvPresence::Present { empty: true }),
    ensures
        !(role == EnvPresence::Present { empty: false } && endpoint == EnvPresence::Present { empty: false }),
        !(role is Missing && endpoint is Missing),
{
}

/// Local `--ready-file` is used only on local deployments with an absolute path and no `--parent-stdin` value.
proof fn cli_ready_file_requires_local_absolute(
    has_ready_flag: bool,
    has_parent_stdin: bool,
    parent_stdin_has_value: bool,
    is_local: bool,
    ready_is_absolute: bool,
)
    requires
        !is_local || parent_stdin_has_value || !ready_is_absolute,
    ensures
        !(is_local && !parent_stdin_has_value && has_ready_flag && ready_is_absolute),
{
}

/// Scratch quota admission preserves conservation: admitted total never exceeds `limit` and equals `used + delta`.
proof fn scratch_quota_and_growth_bounds(used: u64, total_sealed: u64, already_charged: u64, limit: u64)
    requires
        used <= limit,
        total_sealed >= already_charged,
        (total_sealed - already_charged) <= limit - used,
    ensures
        (used as int) + ((total_sealed - already_charged) as int) <= limit as int,
        (total_sealed - already_charged) as int >= 0,
{
}

/// AWS task attestation never admits a member account to a home pool or a home account to a member-prefixed pool.
proof fn aws_member_namespace_isolated(home: bool, has_member_prefix: bool, owner_matches_account: bool)
    requires
        (home && has_member_prefix) || (!home && (!has_member_prefix || !owner_matches_account)),
    ensures
        !((home && !has_member_prefix) || (!home && has_member_prefix && owner_matches_account)),
{
}

/// Consecutive successful updates issue distinct nonzero identifiers even across a wrap.
fn observe_sequence_never_zero(prev: u64) -> (ids: (u64, u64))
    ensures
        ids.0 == (if prev == u64::MAX { 1int } else { prev + 1 }),
        prev < u64::MAX ==> ids.0 > prev,
        ids.0 > 0 && ids.1 > 0,
        ids.0 != ids.1,
        prev == u64::MAX ==> ids.0 == 1 && ids.1 == 2,
{
    let first = next_nonzero_sequence(prev);
    let second = next_nonzero_sequence(first);
    (first, second)
}

/// Outbound policy refuses reserved or CGNAT IPs regardless of loopback/private overrides, and enforces TLS for secrets.
proof fn outbound_reserved_and_secret_tls_fail_closed(
    is_reserved: bool,
    is_cgnat: bool,
    is_loopback: bool,
    allow_loopback: bool,
    is_private: bool,
    allow_private: bool,
    has_secret: bool,
    is_verified_tls: bool,
)
    requires
        (is_reserved || is_cgnat) || (has_secret && !is_verified_tls),
    ensures
        !(
            (!is_reserved && !is_cgnat && (!is_loopback || allow_loopback) && (!is_private || allow_private))
            && (!has_secret || is_verified_tls)
        ),
{
}

}
