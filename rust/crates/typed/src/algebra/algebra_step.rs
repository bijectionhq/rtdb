//! How an operator changes the rows, the identity and the pages of its input.
//!
//! `verification/verus/w17_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How rows repeat in what an operator hands on.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Rows {
    AtMostOne,
    Unique,
    Bag,
    /// Distinct rows, each with the number of its copies.
    Counted,
}

/// How the next page of an answer is reached.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Paging {
    Unpaged,
    Forbidden,
    Seek,
    Recompute,
}

/// What names a row of a join.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum JoinedName {
    Left,
    Pair,
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// No row occurs twice.
pub(crate) open spec fn single(rows: Rows) -> bool {
    rows is AtMostOne || rows is Unique
}

pub(crate) open spec fn after_projection(rows: Rows, keeps_identity: bool) -> Rows {
    if rows is Unique && !keeps_identity { Rows::Bag } else { rows }
}

pub(crate) open spec fn after_join(one_sided: bool, left: Rows, right: Rows, right_unique: bool) -> Rows {
    if one_sided {
        left
    } else if left is Counted || right is Counted {
        Rows::Counted
    } else if right_unique && single(right) {
        left
    } else {
        Rows::Bag
    }
}

}

/// Whether time alone can change an answer: it is read at the present, or its rows expire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (moving || expires)))]
pub(super) const fn clock_bound(moving: bool, expires: bool) -> bool {
    moving || expires
}

/// Whether a read asks for pages of an answer that may miss rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (paged && bounded)))]
pub(super) const fn pages_approximately(paged: bool, bounded: bool) -> bool {
    paged && bounded
}

/// The pages of a scan or a ranked read. `bounded`: the answer may miss rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Forbidden <==> bounded,
        out is Seek <==> paged && !bounded,
        out is Unpaged <==> !paged && !bounded,
))]
pub(super) const fn read_paging(bounded: bool, paged: bool) -> Paging {
    if bounded {
        Paging::Forbidden
    } else if paged {
        Paging::Seek
    } else {
        Paging::Unpaged
    }
}

/// The pages of a join or a union. `erasing`: an erasure is pending, so no later page may rest on this cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Forbidden <==> bounded || erasing,
        out is Seek <==> streaming && !bounded && !erasing,
        !(out is Unpaged),
))]
pub(super) const fn joined_paging(bounded: bool, erasing: bool, streaming: bool) -> Paging {
    if bounded || erasing {
        Paging::Forbidden
    } else if streaming {
        Paging::Seek
    } else {
        Paging::Recompute
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unpaged <==> !paged,
        out is Forbidden <==> paged && erasing,
        out is Seek <==> paged && !erasing && streaming,
))]
pub(super) const fn window_paging(paged: bool, erasing: bool, streaming: bool) -> Paging {
    if !paged {
        Paging::Unpaged
    } else if erasing {
        Paging::Forbidden
    } else if streaming {
        Paging::Seek
    } else {
        Paging::Recompute
    }
}

/// Whether a projection would merge counted rows that differ only in a key column that it drops.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (rows is Counted && drops_keys)))]
pub(super) const fn merges_counts(rows: Rows, drops_keys: bool) -> bool {
    match rows {
        Rows::Counted => drops_keys,
        Rows::AtMostOne | Rows::Unique | Rows::Bag => false,
    }
}

/// The rows of a projection. Without its identity, a row may repeat.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after_projection(rows, keeps_identity)))]
pub(super) const fn projected_rows(rows: Rows, keeps_identity: bool) -> Rows {
    match rows {
        Rows::Unique => if keeps_identity { Rows::Unique } else { Rows::Bag },
        Rows::AtMostOne | Rows::Bag | Rows::Counted => rows,
    }
}

/// Whether a seek still crosses tied rows once each, after an operator that may leave ties.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (held && total)))]
pub(super) const fn seek_stays_total(held: bool, total: bool) -> bool {
    held && total
}

/// What names a joined row. A semi or an anti join hands on its left rows. A pair is a name only where both of its parts are,
/// and the join does not fold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Left <==> one_sided,
        out is Pair <==> !one_sided && streaming && left_stable && right_stable,
))]
pub(super) const fn joined_name(one_sided: bool, streaming: bool, left_stable: bool, right_stable: bool) -> JoinedName {
    if one_sided {
        JoinedName::Left
    } else if streaming && left_stable && right_stable {
        JoinedName::Pair
    } else {
        JoinedName::Nothing
    }
}

/// The rows of a join. A right side that matches at most once repeats no left row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after_join(one_sided, left, right, right_unique)))]
pub(super) const fn joined_rows(one_sided: bool, left: Rows, right: Rows, right_unique: bool) -> Rows {
    if one_sided { return left; }
    match (left, right) {
        (Rows::Counted, _) | (_, Rows::Counted) => Rows::Counted,
        (_, Rows::AtMostOne | Rows::Unique) => if right_unique { left } else { Rows::Bag },
        (_, Rows::Bag) => Rows::Bag,
    }
}

/// The rows of a group. Without a key there is one group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        single(out),
        out is AtMostOne <==> keys == 0,
))]
pub(super) const fn grouped_rows(keys: usize) -> Rows {
    if keys == 0 { Rows::AtMostOne } else { Rows::Unique }
}

/// The rows of a window. One that removes duplicates hands on a row of each partition. A rank hands on every row, and may count
/// the equal ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        deduplicates ==> single(out) && (out is AtMostOne <==> !partitioned),
        !deduplicates && counts ==> out is Counted,
        !deduplicates && !counts ==> out == (if rows is Counted { Rows::Bag } else { rows }),
))]
pub(super) const fn window_rows(deduplicates: bool, partitioned: bool, counts: bool, rows: Rows) -> Rows {
    if deduplicates {
        if partitioned { Rows::Unique } else { Rows::AtMostOne }
    } else if counts {
        Rows::Counted
    } else {
        match rows {
            Rows::Counted => Rows::Bag,
            Rows::AtMostOne | Rows::Unique | Rows::Bag => rows,
        }
    }
}

/// Whether a page may end at the byte limit of a reply. What it leaves out needs a next page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(erasing || paging is Forbidden)))]
pub(super) const fn splits_replies(erasing: bool, paging: Paging) -> bool {
    match paging {
        Paging::Forbidden => false,
        Paging::Unpaged | Paging::Seek | Paging::Recompute => !erasing,
    }
}

/// Whether a vector ranking has to be exact: the caller said so, or asks for every match.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !exact && !full_recall))]
pub(super) const fn wants_exact(exact: bool, full_recall: bool) -> bool {
    exact || full_recall
}

/// Whether a limit makes an exact ranking exact only down to its depth. A later page of one goes on below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (exact && ranked && limited && !paged)))]
pub(super) const fn ends_at_depth(exact: bool, ranked: bool, limited: bool, paged: bool) -> bool {
    exact && ranked && limited && !paged
}
