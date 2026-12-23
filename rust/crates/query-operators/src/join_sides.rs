//! Which rows a hash join keeps whole: the decisions behind its null extension.
//!
//! An outer join keeps the rows of a side whether or not they match. A hash join probes one side against a table built
//! from the other, so it keeps a probe row by extending it with NULL when nothing matched it (`extends_probe`), and a
//! build row by tracking whether any probe row matched it (`tracks_build`). Which of the two a kept side is depends on
//! which side was built (`keeps_probe`). A semi or anti join keeps a probe row by whether anything matched it
//! (`keeps_member`), and an anti join probes the build table's hash buckets only for key families that share them
//! (`shares_buckets`), each column's family being the one its reader's keys lie in (`reader_family`). A marked join gives
//! each probe row the truth of `IN` over the build rows (`BuildKeys::membership`). A single-row join or subquery refuses a
//! row's second match (`refuses_match`).
//!
//! Lean `RTDB.Query.OuterJoin` states these (`keepsProbe`, `tracksBuild`, `extendsProbe`) and proves that one probe
//! row's output is `matchFor` (`probe_output_is_match`), so a left join probed from the left is `leftJoin`
//! (`left_probe_is_left_join`). It states the mark (`marked`) and proves that it is `x IN (values)` of the three-valued
//! semantics (`marked_is_within`). Verus area `join_sides` checks the code against the specs, and link area `join_sides`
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

/// What an `IN` join knows of its build keys: whether there is none and whether one is NULL.
#[derive(Clone, Copy)]
pub struct BuildKeys {
    empty: bool,
    null: bool,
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
// lean-link: join_sides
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

/// The truth of `IN` from whether a build key equals the probe's (`None` for a NULL probe key), whether there is no build
/// key and whether one is NULL.
// lean-link: join_sides = RTDB.Query.OuterJoin.marked
pub open spec fn marked(equal: Option<bool>, empty: bool, null: bool) -> Option<bool> {
    if empty {
        Some(false)
    } else {
        match equal {
            Some(found) => if found { Some(true) } else if null { None } else { Some(false) },
            None => None,
        }
    }
}

/// Whether a row with `held` matches that gets `more` has two or more in a join that gives each row at most one.
// lean-link: join_sides = RTDB.Query.Decorrelate.refusesMatch
pub open spec fn second_match(single: bool, held: nat, more: nat) -> bool {
    single && 1 < held + more
}

impl BuildKeys {
    pub closed spec fn has_none(self) -> bool { self.empty }

    pub closed spec fn has_null(self) -> bool { self.null }

    /// These are the facts of the build keys whose NULLs are `nulls`.
    pub open spec fn of(self, nulls: Seq<bool>) -> bool {
        self.has_none() == (nulls.len() == 0) && self.has_null() == nulls.contains(true)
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

/// Whether a row with `held` matches may not get `more`: a single-row join gives each outer row at most one. Lean
/// `Decorrelate.single_refuses` and `a_page_refuses`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == second_match(single, held as nat, more as nat),
))]
pub fn refuses_match(single: bool, held: usize, more: usize) -> bool {
    single && (held > 1 || more > 1 - held)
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BuildKeys {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.of(seq![])))]
    pub fn none() -> Self { Self { empty: true, null: false } }

    /// These keys and one more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(nulls): Ghost<Seq<bool>>
        requires self.of(nulls),
        ensures out.of(nulls.push(null)),
    ))]
    pub fn with(self, null: bool) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            let more = nulls.push(null);
            if null { assert(more[nulls.len() as int]); }
            if nulls.contains(true) {
                let at = choose|at: int| 0 <= at < nulls.len() && nulls[at];
                assert(more[at]);
            }
            if more.contains(true) && !null {
                let at = choose|at: int| 0 <= at < more.len() && more[at];
                assert(nulls[at]);
            }
        }
        Self { empty: false, null: self.null || null }
    }

    /// The truth of `probe IN (build rows)`, given whether a build key equals the probe's, or `None` for a NULL probe key.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(nulls): Ghost<Seq<bool>>, Ghost(truths): Ghost<Seq<Option<bool>>>
        requires
            self.of(nulls),
            truths.len() == nulls.len(),
            equal matches Some(found) ==> found == truths.contains(Some(true))
                && forall|i: int| 0 <= i < truths.len() ==> (#[trigger] truths[i] is None) == nulls[i],
            equal is None ==> forall|i: int| 0 <= i < truths.len() ==> #[trigger] truths[i] is None,
        ensures
            out == marked(equal, self.has_none(), self.has_null()),
            out == any_equal(truths),
    ))]
    pub fn membership(self, equal: Option<bool>) -> Option<bool> {
        #[cfg(verus_keep_ghost)]
        proof! {
            if truths.len() > 0 && equal is None { assert(truths[0] is None && truths.contains(truths[0])); }
            if equal is Some {
                if nulls.contains(true) {
                    let at = choose|at: int| 0 <= at < nulls.len() && nulls[at];
                    assert(truths[at] is None);
                    assert(truths.contains(truths[at]));
                }
                if truths.contains(None) {
                    let at = choose|at: int| 0 <= at < truths.len() && truths[at] == None::<bool>;
                    assert(truths[at] is None && nulls[at]);
                }
            }
        }
        if self.empty { return Some(false); }
        match equal {
            Some(true) => Some(true),
            Some(false) => if self.null { None } else { Some(false) },
            None => None,
        }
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
        for (nulls, equal, truth) in [
            (&[false, true][..], Some(true), Some(true)), (&[true, false], Some(false), None), (&[false], Some(false), Some(false)),
            (&[false], None, None), (&[], None, Some(false)), (&[], Some(false), Some(false)),
        ] {
            let keys = nulls.iter().fold(BuildKeys::none(), |keys, &null| keys.with(null));
            assert_eq!(keys.membership(equal), truth);
        }
        for (held, more, refused) in [(0, 0, false), (0, 1, false), (1, 0, false), (1, 1, true), (0, 2, true), (2, 0, true), (1, usize::MAX, true)] {
            assert_eq!((refuses_match(true, held, more), refuses_match(false, held, more)), (refused, false), "{held} and {more}");
        }
        use KeyFamily::{Bool, Bytes, Float, Null, Signed};
        assert!(shares_buckets(Signed, Float) && shares_buckets(Float, Signed) && shares_buckets(Null, Bytes));
        assert!(shares_buckets(Bool, Null) && !shares_buckets(Bool, Signed) && !shares_buckets(Bytes, Float));
    }
}
