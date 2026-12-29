//! What a page of a feed holds, reads whole and lets go, over the counts and flags that `feed` reads of its rows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a page does with a row that was opened by its id.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Addressed {
    Keep,
    /// It has no readable put, or it lies outside and nobody placed it inside.
    Leave,
    /// The postings placed it inside of the bounds, and its key lies outside.
    Contradiction,
}

/// The put projection is empty when counting and holds the decoded key when resolving.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RowName<P, K> {
    Put(P),
    Redacted(Option<K>),
    Unnamed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match source {
        RowName::Put(_) => true,
        RowName::Redacted(key) => key is Some,
        RowName::Unnamed => false,
    },
))]
pub(super) fn names_version<P, K>(source: RowName<P, K>) -> bool {
    match source {
        RowName::Put(_) => true,
        RowName::Redacted(key) => key.is_some(),
        RowName::Unnamed => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match source {
        RowName::Put(Some(key)) => out == Ok(Some(key)),
        RowName::Put(None) => out is Err,
        RowName::Redacted(key) => out == Ok(key),
        RowName::Unnamed => out == Ok(None),
    },
))]
pub(super) fn resolved_name<K>(source: RowName<Option<K>, K>) -> Result<Option<K>, ()> {
    match source {
        RowName::Put(None) => Err(()),
        RowName::Put(key) | RowName::Redacted(key) => Ok(key),
        RowName::Unnamed => Ok(None),
    }
}

/// The second pass compares a put by its ordered key, or by its IID if the key has no order.
/// An unnamed version supplies no contradictory evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match evidence {
        RowName::Put(Some(same)) => out == same,
        RowName::Put(None) => out == same_iid,
        RowName::Redacted(key) => out <==> key != Some(false),
        RowName::Unnamed => out,
    },
))]
pub(super) fn confirms_name(evidence: RowName<Option<bool>, bool>, same_iid: bool) -> bool {
    match evidence {
        RowName::Put(Some(same)) => same,
        RowName::Put(None) => same_iid,
        RowName::Redacted(Some(same)) => same,
        RowName::Redacted(None) | RowName::Unnamed => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> observed == nominated))]
pub(super) fn confirms_count(observed: usize, nominated: usize) -> bool {
    observed == nominated
}

/// The position that a version records: that of its written basis, or else that of its transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures basis is Some ==> out == basis, basis is None ==> out == transaction,
))]
pub(super) fn position_of(basis: Option<u64>, transaction: Option<u64>) -> Option<u64> {
    match basis {
        Some(position) => Some(position),
        None => transaction,
    }
}

/// Whether a version newer than the page is left at once. One put or named redaction is enough.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (newer && !(put && !named))))]
pub(super) fn passes_over(newer: bool, named: bool, put: bool) -> bool {
    newer && (named || !put)
}

/// Whether enough older versions came in to judge them again: `least`, and twice as many as stood the last time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (older >= least && older >= 2 * standing)))]
pub(super) fn settles(older: usize, least: usize, standing: usize) -> bool {
    older >= least && standing <= older / 2
}

/// How many events a list grows by before it takes one more. A full list doubles, and one with room does not grow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        length != capacity ==> out == 0,
        length == capacity ==> out >= 1 && out >= length && (out == length || out == 1),
))]
pub(super) fn grows_by(length: usize, capacity: usize) -> usize {
    if length != capacity {
        0
    } else if length == 0 {
        1
    } else {
        length
    }
}

/// The bytes still held after `bytes` were given back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures bytes <= held ==> out == held - bytes, bytes > held ==> out == 0,
))]
pub(super) fn left_after(held: usize, bytes: usize) -> usize {
    if bytes <= held { held - bytes } else { 0 }
}

/// One more put, or None where they cannot be counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures puts < usize::MAX ==> out == Some((puts + 1) as usize), puts == usize::MAX ==> out is None,
))]
pub(super) fn one_more(puts: usize) -> Option<usize> {
    if puts < usize::MAX { Some(puts + 1) } else { None }
}

/// Whether the snapshot lost a source of the table: another archive than the head names, or files without an entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (same_archive && (entered || (!archived && !filed))),
))]
pub(super) fn source_lost(same_archive: bool, entered: bool, archived: bool, filed: bool) -> bool {
    !same_archive || (!entered && (archived || filed))
}

/// Whether a row is read whole: nothing that the page holds names it, or a reader of labels is to be told of an erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unnamed || (labels && erase_held) || (labels && erase_recorded)),
))]
pub(super) fn reads_whole(labels: bool, erase_held: bool, erase_recorded: bool, unnamed: bool) -> bool {
    (labels && (erase_held || erase_recorded)) || unnamed
}

/// Whether the key of a row is looked up before the row is read. A row that an erase named is read whatever its key is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (named && !erased)))]
pub(super) fn asks_key(named: bool, erased: bool) -> bool {
    named && !erased
}

/// Whether a row is left out, by whether an interest selects its key. A row that shows no key is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> selected == Some(false)))]
pub(super) fn unselected(selected: Option<bool>) -> bool {
    match selected {
        Some(selected) => !selected,
        None => false,
    }
}

/// What a page does with a row that was opened by its id: `contained` says that its key lies in the bounds, and `placed` that
/// the postings say so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> (keyed && contained),
        out is Contradiction <==> (keyed && !contained && placed),
))]
pub(super) fn addressed(keyed: bool, contained: bool, placed: bool) -> Addressed {
    if keyed && contained {
        Addressed::Keep
    } else if keyed && placed {
        Addressed::Contradiction
    } else {
        Addressed::Leave
    }
}

/// Whether the ids of a table's rows follow from their keys. Those of a table without types and of the retention holds do not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !typed))]
pub(super) fn ids_follow_keys(typed: bool) -> bool {
    typed
}

/// Whether bounds name one row by its key alone. A locality beside the key would have to be known too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (one_key && !(local && !placed_by_key))))]
pub(super) fn names_one_row(local: bool, placed_by_key: bool, one_key: bool) -> bool {
    (!local || placed_by_key) && one_key
}
