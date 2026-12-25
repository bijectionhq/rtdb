//! Which column of a page stands for each declared column.
//!
//! Columns are found by name. A column at its declared place is taken there, so a page in the declared order may name two
//! columns alike. Anywhere else a name has to say which column is meant: each given column is taken by exactly one declared
//! one, or the page is refused. `verification/verus/declared_places` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Placed {
    /// The given column of each declared one, or none where the page has no such name.
    All(Vec<Option<usize>>),
    /// The given column whose name isn't declared.
    Undeclared(usize),
    /// A given column whose name has more than one meaning.
    Ambiguous(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The declared columns so far have the given columns of `places`, and `taken` marks those.
pub open spec fn placed(places: Seq<Option<usize>>, taken: Seq<bool>, names: spec_fn(int, int) -> bool) -> bool {
    &&& forall|d: int| 0 <= d < places.len() ==> match #[trigger] places[d] {
        Some(s) => s < taken.len() && names(d, s as int) && taken[s as int],
        None => forall|s: int| 0 <= s < taken.len() ==> !#[trigger] names(d, s),
    }
    &&& forall|d: int, e: int| 0 <= d < e < places.len() && #[trigger] places[d] is Some ==> places[d] != #[trigger] places[e]
    &&& forall|s: int| 0 <= s < taken.len() && #[trigger] taken[s] ==> places.contains(Some(s as usize))
    &&& forall|d: int| 0 <= d < places.len() && d < taken.len() && names(d, d) ==> #[trigger] places[d] == Some(d as usize)
}

/// Two declared columns have the name of the given column `s`, or one of them names another given column as well.
pub open spec fn two_meanings(declared: int, given: int, names: spec_fn(int, int) -> bool, s: int) -> bool {
    ||| exists|d: int, e: int| 0 <= d < e < declared && #[trigger] names(d, s) && #[trigger] names(e, s)
    ||| exists|d: int, t: int| 0 <= d < declared && 0 <= t < given && t != s && #[trigger] names(d, s) && #[trigger] names(d, t)
}

/// Each given column stands at the place of the declared one of its name, and no declared column beyond them has the name of
/// one. Such a page is accepted, whatever names it repeats.
pub open spec fn in_order(declared: int, given: int, names: spec_fn(int, int) -> bool) -> bool {
    &&& given <= declared
    &&& forall|s: int| 0 <= s < given ==> #[trigger] names(s, s)
    &&& forall|d: int, s: int| given <= d < declared && 0 <= s < given ==> !#[trigger] names(d, s)
}

pub type SameName = spec_fn(int, int) -> bool;

/// `same` answers according to `names`.
pub open spec fn tells_name<F: Fn(usize, usize) -> bool>(same: F, names: SameName) -> bool {
    forall|d: usize, s: usize, said: bool| #[trigger] call_ensures(same, (d, s), said) ==> said == names(d as int, s as int)
}

}

/// The given column of each of the `declared` columns. `same` says whether a declared and a given column have one name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|d: usize, s: usize| d < declared && s < given ==> #[trigger] call_requires(same, (d, s)),
    ensures
        forall|names: SameName| #[trigger] tells_name(same, names) ==> {
            &&& match out {
                Placed::All(places) => {
                    &&& places@.len() == declared
                    &&& placed(places@, Seq::new(given as nat, |s: int| true), names)
                },
                Placed::Undeclared(s) => s < given && forall|d: int| 0 <= d < declared ==> !#[trigger] names(d, s as int),
                Placed::Ambiguous(s) => s < given && two_meanings(declared as int, given as int, names, s as int),
            }
            &&& in_order(declared as int, given as int, names) ==> out is All
        },
))]
pub fn declared_places<F: Fn(usize, usize) -> bool>(declared: usize, given: usize, same: F) -> Placed {
    let mut taken: Vec<bool> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant taken@.len() <= given, forall|s: int| 0 <= s < taken@.len() ==> !#[trigger] taken@[s],
        decreases given - taken@.len(),
    ))]
    while taken.len() < given { taken.push(false); }
    let mut places: Vec<Option<usize>> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            places@.len() <= declared,
            taken@.len() == given,
            forall|names: SameName| #[trigger] tells_name(same, names) ==> placed(places@, taken@, names),
            forall|d: usize, s: usize| d < declared && s < given ==> #[trigger] call_requires(same, (d, s)),
        decreases declared - places@.len(),
    ))]
    while places.len() < declared {
        let own = places.len();
        let mut found: Option<usize> = None;
        if own < given && same(own, own) {
            found = Some(own);
        } else {
            let mut at: usize = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    at <= given,
                    own < declared,
                    found matches Some(s) ==> s < at,
                    forall|names: SameName| #[trigger] tells_name(same, names) ==> {
                        &&& own < given ==> !names(own as int, own as int)
                        &&& found matches Some(s) ==> s < at && names(own as int, s as int)
                        &&& found is None ==> forall|s: int| 0 <= s < at ==> !#[trigger] names(own as int, s)
                    },
                    forall|d: usize, s: usize| d < declared && s < given ==> #[trigger] call_requires(same, (d, s)),
                decreases given - at,
            ))]
            while at < given {
                if same(own, at) {
                    if let Some(other) = found {
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            assert forall|names: SameName| #[trigger] tells_name(same, names) implies {
                                &&& two_meanings(declared as int, given as int, names, at as int)
                                &&& !in_order(declared as int, given as int, names)
                            } by {
                                assert(names(own as int, at as int) && names(own as int, other as int));
                            }
                        }
                        return Placed::Ambiguous(at);
                    }
                    found = Some(at);
                }
                at += 1;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            // A page in order never needs the scan to name a column.
            assert forall|names: SameName| #[trigger] tells_name(same, names) && in_order(declared as int, given as int, names)
                implies (found is Some ==> own < given && found == Some(own)) by {
                if own < given { assert(names(own as int, own as int)); }
            }
        }
        if let Some(s) = found {
            if taken[s] {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|names: SameName| #[trigger] tells_name(same, names) implies {
                        &&& two_meanings(declared as int, given as int, names, s as int)
                        &&& !in_order(declared as int, given as int, names)
                    } by {
                        assert(places@.contains(Some(s)));
                        let first = choose|d: int| 0 <= d < places@.len() && places@[d] == Some(s);
                        assert(places@[first] == Some(s));
                        assert(names(first, s as int) && names(own as int, s as int));
                        if in_order(declared as int, given as int, names) {
                            assert(own < given && s == own);
                            assert(names(first, first));
                            assert(places@[first] == Some(first as usize));
                        }
                    }
                }
                return Placed::Ambiguous(s);
            }
            taken[s] = true;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = places@; }
        places.push(found);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(places@[own as int] == found);
            assert forall|names: SameName| #[trigger] tells_name(same, names) implies placed(places@, taken@, names) by {
                assert forall|s: int| 0 <= s < taken@.len() && #[trigger] taken@[s] implies places@.contains(Some(s as usize)) by {
                    if found == Some(s as usize) {
                        assert(places@[own as int] == Some(s as usize));
                    } else {
                        assert(before.contains(Some(s as usize)));
                        let d = choose|d: int| 0 <= d < before.len() && before[d] == Some(s as usize);
                        assert(places@[d] == Some(s as usize));
                    }
                }
            }
        }
    }
    let mut left: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= given,
            taken@.len() == given,
            places@.len() == declared,
            forall|names: SameName| #[trigger] tells_name(same, names) ==> placed(places@, taken@, names),
            forall|s: int| 0 <= s < left ==> #[trigger] taken@[s],
            forall|d: usize, s: usize| d < declared && s < given ==> #[trigger] call_requires(same, (d, s)),
        decreases given - left,
    ))]
    while left < given {
        if !taken[left] {
            let mut by: usize = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    by <= declared,
                    left < given,
                    taken@.len() == given,
                    !taken@[left as int],
                    places@.len() == declared,
                    forall|names: SameName| #[trigger] tells_name(same, names) ==> {
                        &&& placed(places@, taken@, names)
                        &&& forall|d: int| 0 <= d < by ==> !#[trigger] names(d, left as int)
                    },
                    forall|d: usize, s: usize| d < declared && s < given ==> #[trigger] call_requires(same, (d, s)),
                decreases declared - by,
            ))]
            while by < declared {
                if same(by, left) {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|names: SameName| #[trigger] tells_name(same, names) implies {
                            &&& two_meanings(declared as int, given as int, names, left as int)
                            &&& !in_order(declared as int, given as int, names)
                        } by {
                            assert(names(by as int, left as int));
                            let other = places@[by as int];
                            assert(other is Some);
                            assert(names(by as int, other->0 as int));
                            if in_order(declared as int, given as int, names) {
                                assert(names(left as int, left as int));
                                assert(places@[left as int] == Some(left));
                            }
                        }
                    }
                    return Placed::Ambiguous(left);
                }
                by += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|names: SameName| #[trigger] tells_name(same, names) implies {
                    &&& forall|d: int| 0 <= d < declared ==> !#[trigger] names(d, left as int)
                    &&& !in_order(declared as int, given as int, names)
                } by {
                    if in_order(declared as int, given as int, names) { assert(names(left as int, left as int)); }
                }
            }
            return Placed::Undeclared(left);
        }
        left += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(taken@ =~= Seq::new(given as nat, |s: int| true)); }
    Placed::All(places)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn told(declared: &[&str], given: &[&str]) -> Result<Vec<Option<usize>>, String> {
        match declared_places(declared.len(), given.len(), |d, s| declared[d] == given[s]) {
            Placed::All(places) => Ok(places),
            Placed::Undeclared(at) => Err(format!("undeclared {}", given[at])),
            Placed::Ambiguous(at) => Err(format!("ambiguous {}", given[at])),
        }
    }

    #[test]
    fn a_name_that_two_columns_have_counts_only_at_its_place() {
        assert_eq!(told(&["a", "b", "c"], &["c", "a"]), Ok(vec![Some(1), None, Some(0)]));
        assert_eq!(told(&["a", "a"], &["a", "a"]), Ok(vec![Some(0), Some(1)]));
        for (declared, given) in [(&["b", "a"][..], &["a", "a", "b"][..]), (&["a"], &["a", "a"]), (&["a", "a"], &["a"]), (&["b", "a"], &["a", "a"])] {
            assert_eq!(told(declared, given), Err("ambiguous a".into()), "{declared:?} {given:?}");
        }
        assert_eq!(told(&["a"], &["a", "z"]), Err("undeclared z".into()));
    }
}
