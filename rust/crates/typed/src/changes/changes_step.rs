//! Pure verified decision steps and state machines for `typed::changes`.
//!
//! Covers series event byte accounting, erase-reader/remains classification,
//! coalescing-key eligibility, RowChange table/place/projection admission,
//! incomplete-history guards, valid-time end-bound normalization, and history
//! window limit clamping.
//!
//! `verification/verus/w11_ttqel_steps` mounts this file and `rust/crates/typed` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `rtdb_value::labels::RowAccess`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RowAccessTag {
    All,
    Hidden,
    Labels,
}

/// Pure tag mirroring `erase_notice::Reader`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EraseReaderTag {
    Every,
    Nothing,
    Labels,
}

/// Pure tag mirroring `erase_notice::Remains`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RemainsTag {
    Place(bool),
    Recorded(bool),
    Unknown,
}

/// Pure tag mirroring `ChangeAction`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ChangeActionTag {
    InstantSeries,
    Put,
    Touched,
    Delete,
    Erased,
    ErasedAddress,
    Schema,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum InvalidPage {
    Window,
    Group,
    Receipt,
    DeliveryLimit,
    ByteLimit,
    Continuation,
    PartialEvidence,
}

impl ChangeActionTag {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (self is InstantSeries || self is Put || self is Touched || self is Delete || self is Erased),
    ))]
    pub fn names_place(self) -> bool { !matches!(self, Self::Schema | Self::ErasedAddress) }

    /// The host also checks the projected columns, row address, filter and reader authority.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> ((!ids_only || before == 0)
            && (self is InstantSeries ==> !ids_only && valid_all && unfiltered)
            && (self is Put ==> !ids_only) && (self is Touched ==> ids_only)),
    ))]
    pub fn admits_projection(self, ids_only: bool, valid_all: bool, unfiltered: bool, before: usize) -> bool {
        if ids_only && before != 0 { return false; }
        match self {
            Self::InstantSeries => !ids_only && valid_all && unfiltered,
            Self::Put => !ids_only,
            Self::Touched => ids_only,
            Self::Delete | Self::Erased | Self::Schema | Self::ErasedAddress => true,
        }
    }
}

/// Check the receipt first, even for an invalid address.
/// Only an erased range may start at the prefix of a named place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !(receipt || (!positioned && (action is Schema || action is Erased)))
        || (admission && (action is Erased || action is ErasedAddress)) {
        Err(InvalidPage::Receipt)
    } else if (before == 0 || action is Put || action is Delete)
        && (if action is Schema || action is ErasedAddress {
            place == 0 && id == 0
        } else {
            0 < place <= limit && id <= limit && (id > 0 || action is Erased)
        }) {
        Ok(())
    } else {
        Err(InvalidPage::PartialEvidence)
    },
))]
pub(crate) fn delivery_shape(
    action: ChangeActionTag, positioned: bool, receipt: bool, admission: bool,
    place: usize, id: usize, before: usize, limit: usize,
) -> Result<(), InvalidPage> {
    if (!receipt && (positioned || !matches!(action, ChangeActionTag::Schema | ChangeActionTag::Erased)))
        || (admission && matches!(action, ChangeActionTag::Erased | ChangeActionTag::ErasedAddress))
    {
        return Err(InvalidPage::Receipt);
    }
    let addressed = if action.names_place() {
        keyed_place_valid(place, limit) && (id != 0 || matches!(action, ChangeActionTag::Erased)) && id <= limit
    } else {
        place == 0 && id == 0
    };
    if !addressed || (before != 0 && !matches!(action, ChangeActionTag::Put | ChangeActionTag::Delete)) {
        return Err(InvalidPage::PartialEvidence);
    }
    Ok(())
}

/// An exact feed address has a nonempty place within the typed key budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (0 < bytes && bytes <= limit),
))]
pub(crate) fn keyed_place_valid(bytes: usize, limit: usize) -> bool {
    bytes != 0 && bytes <= limit
}

/// A marker has no surviving labels with which to admit a restricted reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> governed && !unrestricted))]
pub(crate) fn marker_visible(governed: bool, unrestricted: bool) -> bool {
    !governed || unrestricted
}

/// A point transition has at most one predecessor and carries no system-time index evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !valid_time && !reads_written && before <= 1,
))]
pub(crate) fn transition_source(valid_time: bool, reads_written: bool, before: usize) -> bool {
    !valid_time && !reads_written && before <= 1
}

/// Bind only an image-bearing selection over the entire valid-time axis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !ids_only && valid_all && before <= 1,
))]
pub(crate) fn transition_selection(ids_only: bool, valid_all: bool, before: usize) -> bool {
    !ids_only && valid_all && before <= 1
}

/// Only a put can witness a point edit without a matching predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> ((action is Put) || ((action is Delete) && prior)),
    out matches Some(count) ==> (count == if prior { 1u32 } else { 0u32 }),
))]
pub(crate) fn transition_matches(action: ChangeActionTag, prior: bool) -> Option<u32> {
    match action {
        ChangeActionTag::Put => Some(if prior { 1 } else { 0 }),
        ChangeActionTag::Delete => if prior { Some(1) } else { None },
        ChangeActionTag::InstantSeries | ChangeActionTag::Touched | ChangeActionTag::Erased
        | ChangeActionTag::ErasedAddress | ChangeActionTag::Schema => None,
    }
}

/// The transition digest omits units, expiry and valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_address && units == 0 && !expires && always,
))]
pub(crate) fn image_is_clear(same_address: bool, units: usize, expires: bool, always: bool) -> bool {
    same_address && units == 0 && !expires && always
}

/// Computes the saturating retained byte estimate for an instant-series change event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 128usize,
        (128 + schema_len as int + name_len as int + place_len as int
            + series_id_len as int + key_payload_len as int + label_len as int + payload_len as int
            <= usize::MAX as int)
            ==> (out as int == 128 + schema_len as int + name_len as int + place_len as int
                + series_id_len as int + key_payload_len as int + label_len as int + payload_len as int),
        (128 + schema_len as int + name_len as int + place_len as int
            + series_id_len as int + key_payload_len as int + label_len as int + payload_len as int
            > usize::MAX as int) ==> out == usize::MAX,
))]
pub(crate) fn series_event_total_bytes(
    schema_len: usize,
    name_len: usize,
    place_len: usize,
    series_id_len: usize,
    key_payload_len: usize,
    label_len: usize,
    payload_len: usize,
) -> usize {
    let a = 128usize.saturating_add(schema_len);
    let b = a.saturating_add(name_len);
    let c = b.saturating_add(place_len);
    let d = c.saturating_add(series_id_len);
    let e = d.saturating_add(key_payload_len);
    let f = e.saturating_add(label_len);
    f.saturating_add(payload_len)
}

/// Computes `unit_len + 32` saturating bytes for one series unit entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 32usize,
        (unit_len as int + 32 <= usize::MAX as int) ==> (out as int == unit_len as int + 32),
        (unit_len as int + 32 > usize::MAX as int) ==> (out == usize::MAX),
))]
pub(crate) fn series_unit_entry_bytes(unit_len: usize) -> usize {
    unit_len.saturating_add(32)
}

/// Classifies the erase-notice reader role from table row access and whether label sets are empty.
#[cfg_attr(verus_keep_ghost, verus_spec(reader =>
    ensures
        (access is All) ==> (reader is Every),
        (access is Hidden) ==> (reader is Nothing),
        (access is Labels && labels_empty) ==> (reader is Nothing),
        (access is Labels && !labels_empty) ==> (reader is Labels),
))]
pub(crate) fn erase_reader_tag(access: RowAccessTag, labels_empty: bool) -> EraseReaderTag {
    match access {
        RowAccessTag::All => EraseReaderTag::Every,
        RowAccessTag::Hidden => EraseReaderTag::Nothing,
        RowAccessTag::Labels => {
            if labels_empty {
                EraseReaderTag::Nothing
            } else {
                EraseReaderTag::Labels
            }
        }
    }
}

/// Determines the `Remains` classification for an erased row given place visibility and recorded label match.
#[cfg_attr(verus_keep_ghost, verus_spec(rem =>
    ensures
        by_place ==> (rem == RemainsTag::Place(place_admitted)),
        !by_place ==> (recorded matches Some(names) ==> (rem == RemainsTag::Recorded(names))),
        (!by_place && recorded is None) ==> (rem is Unknown),
))]
pub(crate) fn erased_row_remains_tag(
    by_place: bool,
    place_admitted: bool,
    recorded: Option<bool>,
) -> RemainsTag {
    if by_place {
        RemainsTag::Place(place_admitted)
    } else {
        match recorded {
            Some(names) => RemainsTag::Recorded(names),
            None => RemainsTag::Unknown,
        }
    }
}

/// Whether a change action carries a point coalescing key `(place, id)`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> ((action is Put) || (action is Touched) || (action is Delete) || (action is Erased)),
))]
pub(crate) fn coalescing_key_applicable(action: ChangeActionTag) -> bool {
    matches!(
        action,
        ChangeActionTag::Put | ChangeActionTag::Touched | ChangeActionTag::Delete | ChangeActionTag::Erased
    )
}

/// Whether a change event applies to any place regardless of the selection's place filter.
#[cfg_attr(verus_keep_ghost, verus_spec(any =>
    ensures
        any <==> ((action is Schema) || ((action is ErasedAddress) && place_empty)),
))]
pub(crate) fn matching_is_anywhere(action: ChangeActionTag, place_empty: bool) -> bool {
    matches!(action, ChangeActionTag::Schema)
        || (matches!(action, ChangeActionTag::ErasedAddress) && place_empty)
}

/// Whether a change event passes the table-name and place-set admission check.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (same_table && (anywhere || place_admitted)),
))]
pub(crate) fn matching_table_and_place_admitted(
    same_table: bool,
    anywhere: bool,
    place_admitted: bool,
) -> bool {
    same_table && (anywhere || place_admitted)
}

/// Whether a keys-only delete may be skipped because the selection filter provably excludes its id.
#[cfg_attr(verus_keep_ghost, verus_spec(skip =>
    ensures
        skip <==> (is_ids && is_delete && filter_excludes_id),
))]
pub(crate) fn matching_ids_delete_skipped(
    is_ids: bool,
    is_delete: bool,
    filter_excludes_id: bool,
) -> bool {
    is_ids && is_delete && filter_excludes_id
}

/// Whether matched `before` images must be cleared before returning the selected change.
#[cfg_attr(verus_keep_ghost, verus_spec(clear =>
    ensures
        clear <==> (is_ids || (action is Erased) || (action is Schema)),
))]
pub(crate) fn matching_clears_before(is_ids: bool, action: ChangeActionTag) -> bool {
    is_ids || matches!(action, ChangeActionTag::Erased | ChangeActionTag::Schema)
}

/// Whether an instant-series event lacks required image evidence for the requested selection.
#[cfg_attr(verus_keep_ghost, verus_spec(inc =>
    ensures
        inc <==> (is_series && (!valid_all || has_filter || is_columns)),
))]
pub(crate) fn series_projection_incomplete(
    is_series: bool,
    valid_all: bool,
    has_filter: bool,
    is_columns: bool,
) -> bool {
    is_series && (!valid_all || has_filter || is_columns)
}

/// Whether a masked put under a column projection lacks required image evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(inc =>
    ensures
        inc <==> (masked && is_columns && same_table && place_admitted),
))]
pub(crate) fn masked_columns_incomplete(
    masked: bool,
    is_columns: bool,
    same_table: bool,
    place_admitted: bool,
) -> bool {
    masked && is_columns && same_table && place_admitted
}

/// Whether a projected column cell satisfies its declared nullability and type constraint.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> ((nullable && value_is_null) || type_holds),
))]
pub(crate) fn projected_cell_valid(
    nullable: bool,
    value_is_null: bool,
    type_holds: bool,
) -> bool {
    (nullable && value_is_null) || type_holds
}

/// Normalizes an optional valid-time end bound, mapping open-ended `None` to `i64::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(end =>
    ensures
        to matches Some(t) ==> (end == t),
        (to is None) ==> (end == i64::MAX),
))]
pub(crate) fn valid_end_bound(to: Option<i64>) -> i64 {
    match to {
        Some(t) => t,
        None => i64::MAX,
    }
}

/// Clamps `visible_history_len` examination limit to at least `1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1usize,
        (limit >= 1usize) ==> (out == limit),
        (limit == 0usize) ==> (out == 1usize),
))]
pub(crate) fn visible_history_effective_limit(limit: usize) -> usize {
    if limit >= 1 {
        limit
    } else {
        1
    }
}

/// Whether a non-put event is exempt from requiring an ended predecessor (`ValidSelect::All` or non-delete).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (valid_all || !is_delete),
))]
pub(crate) fn end_action_is_unfiltered_non_delete(valid_all: bool, is_delete: bool) -> bool {
    valid_all || !is_delete
}
