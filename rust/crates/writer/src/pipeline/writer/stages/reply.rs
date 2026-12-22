//! Select the unique original receipt for a serial waiter.

#![allow(unexpected_cfgs)]

use rtdb_history::frame_header::original_position;
use rtdb_value::coord::Cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) type Fields<R> = spec_fn(R) -> (Cut, bool);
    pub(crate) type Keyed<R> = spec_fn(R) -> bool;

    pub(crate) open spec fn reads<R, P: Fn(&R) -> (Cut, bool)>(
        project: P, fields: spec_fn(R) -> (Cut, bool),
    ) -> bool {
        &&& forall|r: R| #[trigger] call_requires(project, (&r,))
        &&& forall|r: R, result: (Cut, bool)| #[trigger] call_ensures(project, (&r,), result) ==>
            result == fields(r)
    }

    pub(crate) open spec fn key_test<R, K: Fn(&R) -> bool>(test: K, keyed: spec_fn(R) -> bool) -> bool {
        &&& forall|r: R| #[trigger] call_requires(test, (&r,))
        &&& forall|r: R, result: bool| #[trigger] call_ensures(test, (&r,), result) ==> result == keyed(r)
    }

    pub(crate) open spec fn original(database: [u8; 16], offset: i64, fields: (Cut, bool), at: u64) -> bool {
        !fields.1 && database == fields.0.database.0 && at + offset == fields.0.version.0
    }

    pub(crate) open spec fn same_receipt<R>(
        database: [u8; 16], offset: i64, position: u64, fields: Fields<R>, keyed: Keyed<R>,
    ) -> Keyed<R> {
        |r: R| keyed(r) && original(database, offset, fields(r), position)
    }

    pub(crate) open spec fn only<R>(rows: Seq<R>, eligible: spec_fn(R) -> bool, i: int) -> bool {
        &&& 0 <= i < rows.len()
        &&& eligible(rows[i])
        &&& forall|j: int| 0 <= j < rows.len() && eligible(#[trigger] rows[j]) ==> i == j
    }
}

/// Other transactions' receipts do not prevent selection. Two matches,
/// including two copies of the same receipt, make the answer ambiguous.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires reads(project, fields@), key_test(test, keyed@),
    ensures ({
        let eligible = same_receipt(database, offset, position, fields@, keyed@);
        &&& out.is_some() == (exists|i: int| #[trigger] only(rows@, eligible, i))
        &&& forall|i: int| #[trigger] only(rows@, eligible, i) ==> out == Some(rows@[i])
    }),
))]
pub(crate) fn unique<R, P: Fn(&R) -> (Cut, bool), K: Fn(&R) -> bool>(
    rows: Vec<R>, database: [u8; 16], offset: i64, position: u64, project: P, test: K,
    #[cfg(verus_keep_ghost)] fields: Ghost<Fields<R>>,
    #[cfg(verus_keep_ghost)] keyed: Ghost<Keyed<R>>,
) -> Option<R> {
    #[cfg(verus_keep_ghost)]
    let eligible = verus_exec_expr! { Ghost(same_receipt(database, offset, position, fields@, keyed@)) };
    let mut found: Option<usize> = None;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            reads(project, fields@), key_test(test, keyed@),
            i <= rows.len(),
            eligible@ == same_receipt(database, offset, position, fields@, keyed@),
            found matches Some(j) ==> j < i,
            forall|j: int| 0 <= j < i ==> ((eligible@)(#[trigger] rows@[j]) == (found == Some(j as usize))),
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        let row = &rows[i];
        let (basis, replayed) = project(row);
        let same = test(row);
        let at = original_position(database, offset, basis, replayed);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(project, (row,), (basis, replayed)));
            assert(call_ensures(test, (row,), same));
            assert((fields@)(*row) == (basis, replayed) && (keyed@)(*row) == same);
            assert((eligible@)(*row) == (same && at == Some(position)));
        }
        if same && at == Some(position) {
            if found.is_some() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let chosen = found.unwrap() as int;
                    assert((eligible@)(rows@[chosen]));
                    assert forall|j: int| !#[trigger] only(rows@, eligible@, j) by {
                        if only(rows@, eligible@, j) {
                            assert(chosen == j);
                            assert(j == i);
                        }
                    }
                }
                return None;
            }
            found = Some(i);
        }
        i += 1;
    }
    let j = found?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(only(rows@, eligible@, j as int)); }
    let mut rows = rows;
    Some(rows.swap_remove(j))
}
