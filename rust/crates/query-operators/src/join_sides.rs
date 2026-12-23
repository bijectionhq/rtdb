//! Which rows a hash join keeps whole: the decisions behind its null extension.
//!
//! An outer join keeps the rows of a side whether or not they match. A hash join probes one side against a table built
//! from the other, so it keeps a probe row by extending it with NULL when nothing matched it (`extends_probe`), and a
//! build row by tracking whether any probe row matched it (`tracks_build`). Which of the two a kept side is depends on
//! which side was built (`keeps_probe`). A semi or anti join keeps a probe row by whether anything matched it
//! (`keeps_member`), and an anti join probes the build table's hash buckets only for key families that share them
//! (`shares_buckets`), each column's family being the one its reader's keys lie in (`reader_family`). A marked join gives
//! each probe row the truth of `IN` over the build rows (`membership`).
//!
//! Lean `RTDB.Query.OuterJoin` states these (`keepsProbe`, `tracksBuild`, `extendsProbe`) and proves that one probe
//! row's output is `matchFor` (`probe_output_is_match`), so a left join probed from the left is `leftJoin`
//! (`left_probe_is_left_join`). Verus area `join_sides` checks the code against the specs, and link area `join_sides`
//! proves the code equal to the Lean definitions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The side a join keeps whole. A single-row join keeps its probe side, which holds the outer rows.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
pub enum Kept {
    Neither,
    Left,
    Right,
    Both,
    Probe,
}

/// The family of a hash join key column, as an anti join's direct bucket probe reads it. Lean
/// `RTDB.Query.OuterJoin.KeyFamily`.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
pub enum KeyFamily {
    Null,
    Bool,
    Signed,
    Float,
    Bytes,
}

/// The reader a typed key column binds (`ScalarColumn`'s variants): which keys it yields is `reader_rank`.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
pub enum KeyReader {
    Null,
    Bool,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
    Text,
    Bytes,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The order rank of every present key a reader yields (`order.rs` `family_rank`: booleans 1, integers and doubles 2,
/// text 10, binary values 11), or `None` for the NULL column, which yields only NULL. That `ScalarColumn::visit` yields,
/// for each reader, NULL or a key of this rank is the reading `scalar_key.rs` states beside `ScalarColumn::reader`.
pub open spec fn reader_rank(reader: KeyReader) -> Option<int> {
    match reader {
        KeyReader::Null => None,
        KeyReader::Bool => Some(1),
        KeyReader::I8 | KeyReader::I16 | KeyReader::I32 | KeyReader::I64 => Some(2),
        KeyReader::F32 | KeyReader::F64 => Some(2),
        KeyReader::Text => Some(10),
        KeyReader::Bytes => Some(11),
    }
}

/// Whether a value of the family can have order rank `rank`. Lean `RTDB.Query.OuterJoin.inFamily`.
pub open spec fn in_family(family: KeyFamily, rank: int) -> bool {
    match family {
        KeyFamily::Null => false,
        KeyFamily::Bool => rank == 1,
        KeyFamily::Signed => rank == 2,
        KeyFamily::Float => rank == 2,
        KeyFamily::Bytes => rank == 10 || rank == 11,
    }
}

/// The order rank of a family's values (`order.rs` `family_rank`: integers and doubles share rank 2); text and
/// binary values (10 and 11) are one family here, and a NULL key, which equals nothing, has rank 0.
pub open spec fn family_rank(family: KeyFamily) -> int {
    match family {
        KeyFamily::Null => 0,
        KeyFamily::Bool => 1,
        KeyFamily::Signed => 2,
        KeyFamily::Float => 2,
        KeyFamily::Bytes => 10,
    }
}

// lean-link: join_sides
pub open spec fn probe_kept(kept: Kept, build_left: bool) -> bool {
    match kept {
        Kept::Neither => false,
        Kept::Left => !build_left,
        Kept::Right => build_left,
        Kept::Both => true,
        Kept::Probe => true,
    }
}

// lean-link: join_sides
pub open spec fn build_tracked(kept: Kept, build_left: bool) -> bool {
    match kept {
        Kept::Neither => false,
        Kept::Left => build_left,
        Kept::Right => !build_left,
        Kept::Both => true,
        Kept::Probe => false,
    }
}

/// The disjunction of the comparisons of a probe key with every build key.
pub open spec fn any_equal(truths: Seq<Option<bool>>) -> Option<bool> {
    if truths.contains(Some(true)) { Some(true) } else if truths.contains(None) { None } else { Some(false) }
}

}

/// Whether the probe side is kept, for a table built from the left side or from the right.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == probe_kept(kept, build_left),
))]
// lean-link: join_sides = RTDB.Query.OuterJoin.keepsProbe
pub fn keeps_probe(kept: Kept, build_left: bool) -> bool {
    match kept {
        Kept::Neither => false,
        Kept::Left => !build_left,
        Kept::Right => build_left,
        Kept::Both => true,
        Kept::Probe => true,
    }
}

/// Whether the build side is kept, so the join tracks which build rows a probe row matched.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == build_tracked(kept, build_left),
))]
// lean-link: join_sides = RTDB.Query.OuterJoin.tracksBuild
pub fn tracks_build(kept: Kept, build_left: bool) -> bool {
    match kept {
        Kept::Neither => false,
        Kept::Left => build_left,
        Kept::Right => !build_left,
        Kept::Both => true,
        Kept::Probe => false,
    }
}

/// Whether a probe row is extended with NULL: its side is kept and no build row matched it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (keeps && !matched),
))]
// lean-link: join_sides = RTDB.Query.OuterJoin.extendsProbe
pub fn extends_probe(keeps: bool, matched: bool) -> bool {
    keeps && !matched
}

/// Whether a semi (`semi`) or anti join emits a probe row, given whether some build row matched it with a true ON: a
/// semi join keeps the matched rows (`EXISTS`), an anti join the others (`NOT EXISTS`), so an unknown ON counts as no
/// match. `INTERSECT` and `EXCEPT` keep a left row the same way (`batches::BatchSet`).
/// Lean `OuterJoin.keepsMember` (`semi_anti_partition`, `mem_semiJoin`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if semi { matched } else { !matched }),
))]
// lean-link: join_sides = RTDB.Query.OuterJoin.keepsMember
pub fn keeps_member(semi: bool, matched: bool) -> bool {
    matched == semi
}

/// The truth of `probe IN (build rows)` from what an index of the build keys knows: whether a key equals the probe's, or
/// `None` for a NULL probe key, whether there is no build row, and whether a build key is NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(truths): Ghost<Seq<Option<bool>>>
    requires
        empty == (truths.len() == 0),
        equal matches Some(found) ==> found == truths.contains(Some(true)) && null == truths.contains(None),
        equal is None ==> forall|i: int| 0 <= i < truths.len() ==> #[trigger] truths[i] is None,
    ensures out == any_equal(truths),
))]
pub fn membership(equal: Option<bool>, empty: bool, null: bool) -> Option<bool> {
    #[cfg(verus_keep_ghost)]
    proof! {
        if truths.len() > 0 && equal is None { assert(truths[0] is None && truths.contains(truths[0])); }
    }
    match equal {
        Some(true) => Some(true),
        _ if empty => Some(false),
        None => None,
        Some(false) => if null { None } else { Some(false) },
    }
}

/// The family of the keys a reader yields: every present key it reads lies in the family (Lean
/// `OuterJoin.equal_keys_share_buckets`'s premise `ranks`), and the NULL column's family is `Null`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match reader_rank(reader) {
            Some(rank) => in_family(out, rank),
            None => out is Null,
        },
))]
pub fn reader_family(reader: KeyReader) -> KeyFamily {
    match reader {
        KeyReader::Null => KeyFamily::Null,
        KeyReader::Bool => KeyFamily::Bool,
        KeyReader::I8 | KeyReader::I16 | KeyReader::I32 | KeyReader::I64 => KeyFamily::Signed,
        KeyReader::F32 | KeyReader::F64 => KeyFamily::Float,
        KeyReader::Text | KeyReader::Bytes => KeyFamily::Bytes,
    }
}

/// Whether an anti join may probe the build table's hash buckets for a key whose build column is of family `build` and
/// whose probe column is of family `probe`: a NULL key matches nothing, and otherwise the two families hold values of
/// one rank, so equal values hash alike. Lean `OuterJoin.sharesBuckets` (`equal_keys_share_buckets`: the direct probe
/// misses no match; `Controls.sound_rule_shares_numbers`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (build is Null || probe is Null || family_rank(build) == family_rank(probe)),
))]
// lean-link: join_sides = RTDB.Query.OuterJoin.sharesBuckets
pub fn shares_buckets(build: KeyFamily, probe: KeyFamily) -> bool {
    match build {
        KeyFamily::Null => true,
        KeyFamily::Bool => match probe {
            KeyFamily::Null => true,
            KeyFamily::Bool => true,
            _ => false,
        },
        KeyFamily::Signed => match probe {
            KeyFamily::Null => true,
            KeyFamily::Signed => true,
            KeyFamily::Float => true,
            _ => false,
        },
        KeyFamily::Float => match probe {
            KeyFamily::Null => true,
            KeyFamily::Signed => true,
            KeyFamily::Float => true,
            _ => false,
        },
        KeyFamily::Bytes => match probe {
            KeyFamily::Null => true,
            KeyFamily::Bytes => true,
            _ => false,
        },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_kept_side_is_the_probe_or_the_build_side_by_which_side_was_built() {
        assert!(keeps_probe(Kept::Left, false) && !tracks_build(Kept::Left, false));
        assert!(!keeps_probe(Kept::Left, true) && tracks_build(Kept::Left, true));
        assert!(keeps_probe(Kept::Right, true) && tracks_build(Kept::Right, false));
        assert!(keeps_probe(Kept::Both, true) && tracks_build(Kept::Both, false));
        assert!(keeps_probe(Kept::Probe, true) && !tracks_build(Kept::Probe, true));
        assert!(!keeps_probe(Kept::Neither, false) && !tracks_build(Kept::Neither, true));
        assert!(extends_probe(true, false) && !extends_probe(true, true) && !extends_probe(false, false));
        assert!(keeps_member(true, true) && !keeps_member(true, false) && keeps_member(false, false) && !keeps_member(false, true));
        for (equal, empty, null, truth) in [
            (Some(true), false, true, Some(true)), (Some(false), false, true, None), (Some(false), false, false, Some(false)),
            (None, false, false, None), (None, true, false, Some(false)), (Some(false), true, false, Some(false)),
        ] {
            assert_eq!(membership(equal, empty, null), truth);
        }
        use KeyFamily::{Bool, Bytes, Float, Null, Signed};
        assert!(shares_buckets(Signed, Float) && shares_buckets(Float, Signed) && shares_buckets(Null, Bytes));
        assert!(shares_buckets(Bool, Null) && !shares_buckets(Bool, Signed) && !shares_buckets(Bytes, Float));
    }
}
