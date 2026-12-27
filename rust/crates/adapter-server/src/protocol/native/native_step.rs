//! Pure decisions for native.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CommitTarget {
    From,
    To,
    Expires,
    Invalid,
    Column,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn frame_control(tag: bool, lease: bool, versions: bool, quorum: bool) -> bool { tag || lease || versions || quorum }
pub(crate) open spec fn transaction_control(fences: bool, custody: bool) -> bool { fences || custody }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length == 0),
))]
pub(crate) fn lease_absent(length: usize) -> bool {
    length == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == frame_control(tag, lease, versions, quorum),
))]
pub(crate) fn ordered_frame(tag: bool, lease: bool, versions: bool, quorum: bool) -> bool {
    tag || lease || versions || quorum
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
    ensures out == transaction_control(fences, custody),
))]
pub(crate) fn ordered_transaction(fences: bool, custody: bool) -> bool {
    fences || custody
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

/// Whether a receipt without a record validates the request: it is of the requested log and carries no fences.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> requested == actual && !fences))]
pub(super) fn validates(requested: [u8; 32], actual: [u8; 32], fences: bool) -> bool {
    if fences || requested != actual { return false; }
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
