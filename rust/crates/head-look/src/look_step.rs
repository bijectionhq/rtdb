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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RegisterFault<E> {
    Missing,
    Store(E),
}

/// Only a present register supplies bytes to either decoder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    read matches Ok(Some((bytes, _))) ==> out == Ok(bytes),
    out == Err(RegisterFault::Missing) <==> read == Ok(None),
    read matches Err(error) ==> out == Err(RegisterFault::Store(error)),
))]
pub(crate) fn register_value<B, Tag, E>(read: Result<Option<(B, Tag)>, E>) -> Result<B, RegisterFault<E>> {
    match read {
        Ok(Some((bytes, _))) => Ok(bytes),
        Ok(None) => Err(RegisterFault::Missing),
        Err(error) => Err(RegisterFault::Store(error)),
    }
}

/// A fence names its child, a public record names its log.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HeadSource<T> {
    Fence { same_database: bool },
    Record { same_database: bool, head: T },
    Damaged,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HeadFault { Foreign, Damaged }

/// Only a fence of the requested database establishes that it was never born.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Ok(None) <==> source == (HeadSource::Fence { same_database: true }),
    out == Err(HeadFault::Damaged) <==> source is Damaged,
    source matches HeadSource::Record { same_database, head } ==>
        out == (if same_database { Ok(Some(head)) } else { Err(HeadFault::Foreign) }),
    source == (HeadSource::Fence { same_database: false }) ==> out == Err(HeadFault::Foreign),
))]
pub(crate) fn scoped_head<T>(source: HeadSource<T>) -> Result<Option<T>, HeadFault> {
    match source {
        HeadSource::Fence { same_database } => if same_database { Ok(None) } else { Err(HeadFault::Foreign) },
        HeadSource::Record { same_database, head } => if same_database { Ok(Some(head)) } else { Err(HeadFault::Foreign) },
        HeadSource::Damaged => Err(HeadFault::Damaged),
    }
}

/// Outcome of decoding a written birth before consulting the head itself.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthDecode<B, E> {
    SignedOwn(B),
    SignedForeign,
    Absent,
    Unread(E),
    OtherError,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthStep<B, E> {
    Signed(B),
    Unread(E),
    InspectHead { damaged: bool },
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthFallback<E> {
    NeverBorn,
    Damaged,
    Unsigned,
    HeadError(E),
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
    out == BirthDecode::SignedOwn(birth) <==> !foreign,
    out is SignedForeign <==> foreign,
))]
pub(crate) fn signed_birth_step<B, E>(birth: B, foreign: bool) -> BirthDecode<B, E> {
    if foreign { BirthDecode::SignedForeign } else { BirthDecode::SignedOwn(birth) }
}

/// Preserve a whole but unreadable birth's refusal without trying to reinterpret the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    decode matches BirthDecode::SignedOwn(birth) ==> out == BirthStep::Signed(birth),
    decode matches BirthDecode::Unread(reason) ==> out == BirthStep::Unread(reason),
    out == (BirthStep::InspectHead { damaged: false }) <==> decode is Absent,
    out == (BirthStep::InspectHead { damaged: true }) <==> (decode is SignedForeign || decode is OtherError),
))]
pub(crate) fn birth_decode_immediate<B, E>(decode: BirthDecode<B, E>) -> BirthStep<B, E> {
    match decode {
        BirthDecode::SignedOwn(birth) => BirthStep::Signed(birth),
        BirthDecode::Unread(reason) => BirthStep::Unread(reason),
        BirthDecode::Absent => BirthStep::InspectHead { damaged: false },
        BirthDecode::SignedForeign | BirthDecode::OtherError => BirthStep::InspectHead { damaged: true },
    }
}

/// Without a usable birth, only a scoped record can distinguish damage from an unsigned head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NeverBorn <==> head == Ok(None),
    head matches Ok(Some(_)) ==> out == (if damaged { BirthFallback::Damaged } else { BirthFallback::Unsigned }),
    head matches Err(reason) ==> out == BirthFallback::HeadError(reason),
))]
pub(crate) fn birth_fallback_resolution<T, E>(damaged: bool, head: Result<Option<T>, E>) -> BirthFallback<E> {
    match head {
        Ok(None) => BirthFallback::NeverBorn,
        Ok(Some(_)) => if damaged { BirthFallback::Damaged } else { BirthFallback::Unsigned },
        Err(reason) => BirthFallback::HeadError(reason),
    }
}

/// Only a creation header explicitly names a database to compare.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (created is Some && created != Some(asked)),
))]
pub(crate) fn birth_names_other(created: Option<u128>, asked: u128) -> bool {
    match created {
        Some(id) => id != asked,
        None => false,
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
