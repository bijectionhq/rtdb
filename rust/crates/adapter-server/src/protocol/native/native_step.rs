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

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Debit {
    Refuse,
    Owe,
    Invalid,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn frame_control(tag: bool, lease: bool, epochs: bool, quorum: bool) -> bool { tag || lease || epochs || quorum }
pub(crate) open spec fn transaction_control(fences: bool, custody: bool) -> bool { fences || custody }

// lean-link: submit_order = RTDB.Transaction.Submission.lineageFrame
pub(super) open spec fn write_lineage_spec(named: bool, primary: bool, alternative: bool) -> bool {
    if named { primary || alternative } else { !primary && !alternative }
}
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WriteLineage<T> {
    Mismatch,
    Unfenced,
    Fenced(T),
}

/// A conditional fence write needs its lineage before either arm has been chosen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Mismatch) <==> write_lineage_spec(name is Some, primary, alternative),
    out is Unfenced <==> name is None && !primary && !alternative,
    out is Fenced <==> name is Some && (primary || alternative),
    out matches WriteLineage::Fenced(held) ==> name == Some(held),
))]
pub(super) fn write_lineage<T>(name: Option<T>, primary: bool, alternative: bool) -> WriteLineage<T> {
    match (name, primary || alternative) {
        (Some(held), true) => WriteLineage::Fenced(held),
        (None, false) => WriteLineage::Unfenced,
        (Some(_), false) | (None, true) => WriteLineage::Mismatch,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length == 0),
))]
pub(crate) fn lease_absent(length: usize) -> bool {
    length == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == frame_control(tag, lease, epochs, quorum),
))]
pub(crate) fn ordered_frame(tag: bool, lease: bool, epochs: bool, quorum: bool) -> bool {
    tag || lease || epochs || quorum
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PublicationBody<T> {
    Transaction,
    Continuation(T),
}

/// A staged continuation contributes edits to a condition supplied by another part.
/// The shared append envelope still checks that those edits are nonempty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> frame_control(false, false, epochs, quorum),
    !epochs && !quorum ==> out == Some(match alternative {
        Some((false, edits)) => PublicationBody::Continuation(edits),
        _ => PublicationBody::Transaction,
    }),
))]
pub(super) fn publication_body<T>(epochs: bool, quorum: bool, alternative: Option<(bool, T)>) -> Option<PublicationBody<T>> {
    if epochs || quorum { return None; }
    match alternative {
        Some((false, edits)) => Some(PublicationBody::Continuation(edits)),
        Some((true, _)) | None => Some(PublicationBody::Transaction),
    }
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
    ensures out <==> (log_bytes == 0 && through == 0 && tuples == 0),
))]
pub(crate) fn awaiting_claim(log_bytes: usize, through: u64, tuples: usize) -> bool {
    log_bytes == 0 && through == 0 && tuples == 0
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
    ensures out == (if wire == refuse { Debit::Refuse }
        else if wire == owe { Debit::Owe }
        else { Debit::Invalid }),
))]
pub(crate) fn debit_policy(wire: i32, refuse: i32, owe: i32) -> Debit {
    if wire == refuse { Debit::Refuse }
    else if wire == owe { Debit::Owe }
    else { Debit::Invalid }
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Validation<F> {
    WrongLog,
    Validated,
    FenceNoop(F),
}

/// An explicitly empty fence list still answers a fence operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is WrongLog <==> requested != actual,
    out is Validated <==> requested == actual && fences is None,
    out is FenceNoop <==> requested == actual && fences is Some,
    out matches Validation::FenceNoop(held) ==> fences == Some(held),
))]
pub(super) fn validation<F>(requested: [u8; 32], actual: [u8; 32], fences: Option<F>) -> Validation<F> {
    if requested != actual { return Validation::WrongLog; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(requested =~= actual); }
    match fences {
        Some(held) => Validation::FenceNoop(held),
        None => Validation::Validated,
    }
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
