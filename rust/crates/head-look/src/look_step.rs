//! Pure decision steps for head-look birth and end reporting.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Category of a birth lookup result.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthKind {
    Signed,
    Unsigned,
    NeverBorn,
    Unreadable,
}

/// Outcome of decoding a written birth from head bytes before consulting the head itself.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthDecode {
    SignedOwn,
    SignedForeign,
    Absent,
    /// The birth is whole, and this build can't read it.
    Unread,
    OtherError,
}

/// Fallback head classification when no usable signed birth was decoded directly.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HeadState {
    Unborn,
    Settled,
    Unreadable,
}

/// Final disposition of a birth lookup.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthResolution {
    ReturnSigned,
    ReturnUnread,
    ReturnNeverBorn,
    ReturnDamaged,
    ReturnUnsigned,
    ReturnHeadError,
}

/// Pure tag mirror of [`crate::told_end::EndRead`] for report-kind projection.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EndKindTag {
    Silent,
    Dropped,
    Ended,
    Lost,
    Unexplained,
}

/// Pure tag mirror of [`crate::ReportedKind`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ReportKindTag {
    Dropped,
    Ended,
    Lost,
    NotStated,
}

/// Exit code for a birth lookup. Zero stands only for a signed birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> kind is Signed,
    out == 10 <==> kind is Unsigned,
    out == 11 <==> kind is NeverBorn,
    out == 13 <==> kind is Unreadable,
    out != 1,
))]
pub(crate) fn birth_exit_code(kind: BirthKind) -> u8 {
    match kind {
        BirthKind::Signed => 0,
        BirthKind::Unsigned => 10,
        BirthKind::NeverBorn => 11,
        BirthKind::Unreadable => 13,
    }
}

/// A signed birth from a different database never supplies the witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (if foreign { None } else { Some(birth) }),
    out.1 is SignedForeign <==> foreign,
    out.1 is SignedOwn <==> !foreign,
))]
pub(crate) fn signed_birth_step<T>(birth: T, foreign: bool) -> (Option<T>, BirthDecode) {
    if foreign { (None, BirthDecode::SignedForeign) } else { (Some(birth), BirthDecode::SignedOwn) }
}

/// Immediate birth resolution before consulting the head record itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(BirthResolution::ReturnSigned) <==> decode is SignedOwn,
    out == Some(BirthResolution::ReturnUnread) <==> decode is Unread,
    out is None <==> (decode is SignedForeign || decode is Absent || decode is OtherError),
))]
pub(crate) fn birth_decode_immediate(decode: BirthDecode) -> Option<BirthResolution> {
    match decode {
        BirthDecode::SignedOwn => Some(BirthResolution::ReturnSigned),
        BirthDecode::Unread => Some(BirthResolution::ReturnUnread),
        BirthDecode::SignedForeign | BirthDecode::Absent | BirthDecode::OtherError => None,
    }
}

/// Whether a non-immediate birth decode indicates a damaged or foreign birth rather than an absent one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (decode is SignedForeign || decode is OtherError),
))]
pub(crate) fn birth_decode_damaged(decode: BirthDecode) -> bool {
    match decode {
        BirthDecode::SignedForeign | BirthDecode::OtherError => true,
        BirthDecode::SignedOwn | BirthDecode::Absent | BirthDecode::Unread => false,
    }
}

/// Fallback birth resolution once the head object itself has been classified.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ReturnNeverBorn <==> head is Unborn,
    out is ReturnDamaged <==> (head is Settled && damaged),
    out is ReturnUnsigned <==> (head is Settled && !damaged),
    out is ReturnHeadError <==> head is Unreadable,
))]
pub(crate) fn birth_fallback_resolution(damaged: bool, head: HeadState) -> BirthResolution {
    match head {
        HeadState::Unborn => BirthResolution::ReturnNeverBorn,
        HeadState::Settled => {
            if damaged { BirthResolution::ReturnDamaged } else { BirthResolution::ReturnUnsigned }
        }
        HeadState::Unreadable => BirthResolution::ReturnHeadError,
    }
}

/// Whether a created birth explicitly names a database other than the asked one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_id == Some(false),
))]
pub(crate) fn birth_names_other(same_id: Option<bool>) -> bool {
    match same_id {
        Some(false) => true,
        Some(true) | None => false,
    }
}

/// A settled head requires a readable annex so an unreadable annex never hides an end order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!settled || annex_ok),
))]
pub(crate) fn annex_required_ok(settled: bool, annex_ok: bool) -> bool {
    !settled || annex_ok
}

/// Projects an [`EndKindTag`] into its external report kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Dropped <==> end is Dropped,
    out is Ended <==> end is Ended,
    out is Lost <==> end is Lost,
    out is NotStated <==> (end is Unexplained || end is Silent),
))]
pub(crate) fn reported_kind_tag(end: EndKindTag) -> ReportKindTag {
    match end {
        EndKindTag::Dropped => ReportKindTag::Dropped,
        EndKindTag::Ended => ReportKindTag::Ended,
        EndKindTag::Lost => ReportKindTag::Lost,
        EndKindTag::Unexplained | EndKindTag::Silent => ReportKindTag::NotStated,
    }
}
