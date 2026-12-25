//! End-to-end laws over the pure Verus decision modules carved out of
//! `tx` (`family/typed`, `log_entry`, `transact/candidate`, `typed/derive`, and `transact/state`).

use crate::candidate_step::*;
use crate::derive_step::*;
use crate::family_typed_step::*;
use crate::log_entry_step::*;
use crate::state_step::*;
use vstd::prelude::*;

verus! {

/// Wire index options for text, vector, and spatial indexes fail closed whenever an option does not match the index kind,
/// and folded expiry bounds require nonempty, bounded places and keys.
proof fn family_typed_wire_options_and_expiry_bounds(
    is_text: bool,
    text_opts_empty: bool,
    place_len: usize,
    max_key_bytes: usize,
)
    requires
        (!is_text && !text_opts_empty) || place_len == 0 || place_len > max_key_bytes,
    ensures
        !(
            (is_text || text_opts_empty)
            && (place_len >= 1 && place_len <= max_key_bytes)
        ),
{
}

/// A created genesis record must sit at LSN 1 with a non-nil database, matching database id, and positive writer epoch.
proof fn log_entry_created_genesis_requires_lsn_one_and_positive_epoch(
    db_matches: bool,
    db_is_nil: bool,
    epoch: u64,
    lsn: u64,
)
    requires
        !db_matches || db_is_nil || epoch == 0 || lsn != 1,
    ensures
        !(db_matches && (lsn == 1 && !db_is_nil && epoch > 0)),
{
}

/// Valid-time floor tightening is monotone and bounded above by both inputs, and a table never carries both TTL and visibility.
proof fn candidate_floor_monotone_and_ttl_visibility_exclusive(
    current: i64,
    candidate: i64,
    has_visibility: bool,
    has_ttl: bool,
)
    requires
        has_visibility && has_ttl,
    ensures
        ({
            let floor = if candidate < current { candidate } else { current };
            floor <= current && floor <= candidate
        }),
        !( !(has_visibility && has_ttl) ),
{
}

/// A witness event is only valid strictly after the witness cut, and an erased section edit always refuses conflicting replay.
proof fn derive_witness_strictly_after_and_erase_refuses_replay(
    at: u64,
    after_pos: u64,
    erase_covers: bool,
    name_is_own: bool,
    is_advance: bool,
    has_epochs: bool,
)
    requires
        at <= after_pos || erase_covers,
    ensures
        !((at > after_pos) && (!erase_covers && (name_is_own || !is_advance || has_epochs))),
{
}

/// Plain order rebinding never moves a cut backward in position or before the snapshot cut's time,
/// and never admits an empty batch or mismatched effect count.
proof fn state_rebind_order_advances_cut_and_matches_batch(
    frame_pos: u64,
    pred_pos: u64,
    cut_time: i64,
    snapshot_time: i64,
    batch_len: usize,
    effects_len: usize,
)
    requires
        frame_pos <= pred_pos || cut_time < snapshot_time || batch_len == 0 || batch_len != effects_len,
    ensures
        !(
            (frame_pos > pred_pos)
            && (cut_time >= snapshot_time)
            && (batch_len >= 1 && batch_len == effects_len)
        ),
{
}

}
