//! Select the unique original receipt for a serial waiter.

#![allow(unexpected_cfgs)]

use rtdb_history::frame_header::original_position;
use rtdb_value::{coord::Cut, retry_identity::RetryIdentity};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) type Fields<R> = spec_fn(R) -> (Cut, bool, RetryIdentity);

    pub(crate) open spec fn reads<R, P: Fn(&R) -> (Cut, bool, &RetryIdentity)>(
        project: P, fields: Fields<R>,
    ) -> bool {
        &&& forall|r: R| #[trigger] call_requires(project, (&r,))
        &&& forall|r: R, result: (Cut, bool, &RetryIdentity)| #[trigger] call_ensures(project, (&r,), result) ==>
            (result.0, result.1, *result.2) == fields(r)
    }

    pub(crate) open spec fn original(database: [u8; 16], offset: i64, fields: (Cut, bool, RetryIdentity), at: u64) -> bool {
        !fields.1 && database == fields.0.database.0 && at + offset == fields.0.version.0
    }

    pub(crate) open spec fn same_receipt<R>(
        database: [u8; 16], offset: i64, position: u64, fields: Fields<R>, requested: RetryIdentity,
    ) -> spec_fn(R) -> bool {
        |r: R| fields(r).2.wire() == requested.wire() && original(database, offset, fields(r), position)
    }

    pub(crate) open spec fn only<R>(rows: Seq<R>, eligible: spec_fn(R) -> bool, i: int) -> bool {
        &&& 0 <= i < rows.len()
        &&& eligible(rows[i])
        &&& forall|j: int| 0 <= j < rows.len() && eligible(#[trigger] rows[j]) ==> i == j
    }
}

/// A slot is named by the complete ledger word, including its lifetime tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (left.wire() == right.wire()),
        left.valid() && right.valid() && out ==> ((left is Bounded) == (right is Bounded)),
))]
pub(crate) fn same_key(left: &RetryIdentity, right: &RetryIdentity) -> bool {
    same_bytes(left.as_bytes(), right.as_bytes())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a@ == b@)))]
pub(crate) fn same_bytes(a: &[u8], b: &[u8]) -> bool {
    let same = a == b;
    #[cfg(verus_keep_ghost)]
    proof! { assert(same == (a@ =~= b@)); }
    same
}

/// Other transactions' receipts do not prevent selection. Two matches,
/// including two copies of the same receipt, make the answer ambiguous.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires reads(project, fields@),
    ensures ({
        let eligible = same_receipt(database, offset, position, fields@, *requested);
        &&& out.is_some() == (exists|i: int| #[trigger] only(rows@, eligible, i))
        &&& forall|i: int| #[trigger] only(rows@, eligible, i) ==> out == Some(rows@[i])
    }),
))]
pub(crate) fn unique<R, P: Fn(&R) -> (Cut, bool, &RetryIdentity)>(
    rows: Vec<R>, database: [u8; 16], offset: i64, position: u64, requested: &RetryIdentity, project: P,
    #[cfg(verus_keep_ghost)] fields: Ghost<Fields<R>>,
) -> Option<R> {
    #[cfg(verus_keep_ghost)]
    let eligible = verus_exec_expr! { Ghost(same_receipt(database, offset, position, fields@, *requested)) };
    let mut found: Option<usize> = None;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            reads(project, fields@),
            i <= rows.len(),
            eligible@ == same_receipt(database, offset, position, fields@, *requested),
            found matches Some(j) ==> j < i,
            forall|j: int| 0 <= j < i ==> ((eligible@)(#[trigger] rows@[j]) == (found == Some(j as usize))),
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        let row = &rows[i];
        let (basis, replayed, key) = project(row);
        let same = same_key(key, requested);
        let at = original_position(database, offset, basis, replayed);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(project, (row,), (basis, replayed, key)));
            assert((fields@)(*row) == (basis, replayed, *key));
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
