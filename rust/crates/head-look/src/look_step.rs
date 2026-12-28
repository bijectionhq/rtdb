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

/// The store's error category, without its object name or diagnostic text.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum StoreFailure { Denied, Busy, Ambiguous, Lost, Failed, Unprovisioned }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ReadAdvice { Refused, Retry, CheckStore }

/// Only a busy or unanswered read warrants asking the operator to retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refused <==> failure is Denied,
    out is Retry <==> (failure is Busy || failure is Ambiguous),
    out is CheckStore <==> (failure is Lost || failure is Failed || failure is Unprovisioned),
))]
pub(crate) fn read_advice(failure: StoreFailure) -> ReadAdvice {
    match failure {
        StoreFailure::Denied => ReadAdvice::Refused,
        StoreFailure::Busy | StoreFailure::Ambiguous => ReadAdvice::Retry,
        StoreFailure::Lost | StoreFailure::Failed | StoreFailure::Unprovisioned => ReadAdvice::CheckStore,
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
    out == BirthDecode::SignedOwn(birth) <==> (created is None || created == Some(asked)),
    out is SignedForeign <==> (created is Some && created != Some(asked)),
))]
pub(crate) fn signed_birth_step<B, E>(birth: B, created: Option<u128>, asked: u128) -> BirthDecode<B, E> {
    if birth_names_other(created, asked) { BirthDecode::SignedForeign } else { BirthDecode::SignedOwn(birth) }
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct DamagedAnnex;

/// Only a readable annex can establish the presence or absence of an end order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(DamagedAnnex) <==> annex is None,
    annex matches Some(order) ==> out == Ok(order),
))]
pub(crate) fn annex_order<T>(annex: Option<Option<T>>) -> Result<Option<T>, DamagedAnnex> {
    match annex {
        Some(order) => Ok(order),
        None => Err(DamagedAnnex),
    }
}
