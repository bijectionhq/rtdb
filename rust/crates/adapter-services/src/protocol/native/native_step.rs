//! Pure decisions for native.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CommitTarget {
    From,
    To,
    Expires,
    Invalid,
    Column,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn frame_control(versions: bool, quorum: bool) -> bool { versions || quorum }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == frame_control(versions, quorum),
))]
pub(crate) fn ordered_frame(versions: bool, quorum: bool) -> bool {
    versions || quorum
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DataFrame {
    EnvelopeExceeded,
    RequiresOrder,
    WrongDatabase,
    Decode(usize),
}

/// The envelope takes precedence over routing, and routing precedes the writer check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is EnvelopeExceeded <==> bytes is None,
    out is RequiresOrder <==> bytes is Some && ordered,
    out is WrongDatabase <==> bytes is Some && !ordered && named != writer,
    out is Decode <==> bytes is Some && !ordered && named == writer,
    out matches DataFrame::Decode(size) ==> bytes == Some(size),
))]
pub(super) fn data_frame(bytes: Option<usize>, ordered: bool, named: [u8; 16], writer: [u8; 16]) -> DataFrame {
    let Some(size) = bytes else { return DataFrame::EnvelopeExceeded; };
    if ordered { return DataFrame::RequiresOrder; }
    if named != writer { return DataFrame::WrongDatabase; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(named =~= writer); }
    DataFrame::Decode(size)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count != 0),
))]
pub(crate) fn has_bindings(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (units <= limit),
))]
pub(crate) fn unit_limit(units: usize, limit: usize) -> bool {
    units <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unique == supplied),
))]
pub(crate) fn distinct_entries(unique: usize, supplied: usize) -> bool {
    unique == supplied
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if from { CommitTarget::From }
        else if to { CommitTarget::To }
        else if expires { CommitTarget::Expires }
        else if reserved { CommitTarget::Invalid }
        else { CommitTarget::Column }),
))]
pub(crate) fn commit_target(from: bool, to: bool, expires: bool, reserved: bool) -> CommitTarget {
    if from { CommitTarget::From }
    else if to { CommitTarget::To }
    else if expires { CommitTarget::Expires }
    else if reserved { CommitTarget::Invalid }
    else { CommitTarget::Column }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!prior_unknown),
))]
pub(crate) fn refusal_settled(prior_unknown: bool) -> bool {
    !prior_unknown
}

/// Only the requested database's own evidence can answer a submission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if named == held { evidence } else { None },
))]
pub(super) fn receipt<T>(named: [u8; 16], held: [u8; 16], evidence: Option<T>) -> Option<T> {
    if named == held {
        #[cfg(verus_keep_ghost)]
        proof! { assert(named =~= held); }
        evidence
    } else {
        None
    }
}

/// Whether a receipt without a record validates the request: it is of the requested log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> requested == actual))]
pub(super) fn validates(requested: [u8; 32], actual: [u8; 32]) -> bool {
    if requested != actual { return false; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(requested =~= actual); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 0 || put))]
pub(super) fn outer_debits(count: usize, put: bool) -> bool {
    count == 0 || put
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Definition<V> {
    Plain,
    Governed(V),
    Coverage(Option<V>),
}

/// Coverage takes precedence even for a governed definition, retaining its visibility.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Coverage <==> uncovered > 0,
    out matches Definition::Coverage(held) ==> held == visibility,
    out is Governed <==> uncovered == 0 && visibility is Some,
    out matches Definition::Governed(held) ==> visibility == Some(held),
    out is Plain <==> uncovered == 0 && visibility is None,
))]
pub(super) fn definition<V>(uncovered: usize, visibility: Option<V>) -> Definition<V> {
    if uncovered > 0 { return Definition::Coverage(visibility); }
    match visibility {
        Some(held) => Definition::Governed(held),
        None => Definition::Plain,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Assignment {
    From(i64),
    To(i64),
    Expires(i64),
    ColumnTime(i64),
    ColumnPosition,
    Reserved,
    NeedsTime,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match target {
        CommitTarget::Invalid => Assignment::Reserved,
        CommitTarget::Column => match plus {
            Some(delta) => Assignment::ColumnTime(delta),
            None => Assignment::ColumnPosition,
        },
        CommitTarget::From => match plus { Some(d) => Assignment::From(d), None => Assignment::NeedsTime },
        CommitTarget::To => match plus { Some(d) => Assignment::To(d), None => Assignment::NeedsTime },
        CommitTarget::Expires => match plus { Some(d) => Assignment::Expires(d), None => Assignment::NeedsTime },
    },
))]
pub(super) fn assignment(target: CommitTarget, plus: Option<i64>) -> Assignment {
    match (target, plus) {
        (CommitTarget::Invalid, _) => Assignment::Reserved,
        (CommitTarget::Column, None) => Assignment::ColumnPosition,
        (CommitTarget::Column, Some(d)) => Assignment::ColumnTime(d),
        (CommitTarget::From, Some(d)) => Assignment::From(d),
        (CommitTarget::To, Some(d)) => Assignment::To(d),
        (CommitTarget::Expires, Some(d)) => Assignment::Expires(d),
        (CommitTarget::From | CommitTarget::To | CommitTarget::Expires, None) => Assignment::NeedsTime,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0))]
pub(super) fn erase_has_scope(count: usize) -> bool {
    count != 0
}

/// Only the envelope limit is a typed refusal inside an otherwise decoded frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match measured {
        Ok(bytes) => out == Ok::<Option<usize>, E>(Some(bytes)),
        Err(None) => out == Ok::<Option<usize>, E>(None),
        Err(Some(error)) => out == Err::<Option<usize>, E>(error),
    },
))]
pub(super) fn append_charge<E>(measured: Result<usize, Option<E>>) -> Result<Option<usize>, E> {
    match measured {
        Ok(bytes) => Ok(Some(bytes)),
        Err(None) => Ok(None),
        Err(Some(error)) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match named { Some(reason) => reason, None => invalid },
))]
pub(super) fn malformed_reason<T>(named: Option<T>, invalid: T) -> T {
    match named { Some(reason) => reason, None => invalid }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if incarnation { None } else { Some(submission) },
))]
pub(super) fn unordered_submit<T>(incarnation: bool, submission: T) -> Option<T> {
    if incarnation { None } else { Some(submission) }
}

/// An erased answer takes precedence over uncertainty about prior use.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match erased {
        Some(at) => Ok::<u64, bool>(at),
        None => Err::<u64, bool>(prior_unknown),
    },
))]
pub(super) fn retry_answer(erased: Option<u64>, prior_unknown: bool) -> Result<u64, bool> {
    match erased { Some(at) => Ok(at), None => Err(prior_unknown) }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum TermWrite {
    From(i64), To(i64), Expires(i64), Column(Option<i64>),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum TermFault { Reserved, NeedsTime }

/// Only a column assignment can name a commit position rather than a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match assigned {
        Assignment::From(d) => Ok::<TermWrite, TermFault>(TermWrite::From(d)),
        Assignment::To(d) => Ok::<TermWrite, TermFault>(TermWrite::To(d)),
        Assignment::Expires(d) => Ok::<TermWrite, TermFault>(TermWrite::Expires(d)),
        Assignment::ColumnTime(d) => Ok::<TermWrite, TermFault>(TermWrite::Column(Some(d))),
        Assignment::ColumnPosition => Ok::<TermWrite, TermFault>(TermWrite::Column(None)),
        Assignment::Reserved => Err::<TermWrite, TermFault>(TermFault::Reserved),
        Assignment::NeedsTime => Err::<TermWrite, TermFault>(TermFault::NeedsTime),
    },
))]
pub(super) fn term_write(assigned: Assignment) -> Result<TermWrite, TermFault> {
    match assigned {
        Assignment::From(d) => Ok(TermWrite::From(d)),
        Assignment::To(d) => Ok(TermWrite::To(d)),
        Assignment::Expires(d) => Ok(TermWrite::Expires(d)),
        Assignment::ColumnTime(d) => Ok(TermWrite::Column(Some(d))),
        Assignment::ColumnPosition => Ok(TermWrite::Column(None)),
        Assignment::Reserved => Err(TermFault::Reserved),
        Assignment::NeedsTime => Err(TermFault::NeedsTime),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn envelope_limits_and_prior_use_are_distinct_from_malformed_input() {
    assert_eq!(append_charge::<u8>(Err(None)), Ok(None));
    assert_eq!(append_charge(Err(Some(7))), Err(7));
    assert_eq!(malformed_reason(Some(7), 8), 7);
    assert_eq!(unordered_submit(true, 7), None);
    assert_eq!(retry_answer(Some(7), true), Ok(7));
    assert_eq!(retry_answer(None, true), Err(true));
    assert!(matches!(term_write(Assignment::To(3)), Ok(TermWrite::To(3))));
    assert!(matches!(term_write(Assignment::NeedsTime), Err(TermFault::NeedsTime)));
}
