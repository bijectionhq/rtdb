//! Select the unique original receipt for a serial waiter.

#![allow(unexpected_cfgs)]

use rtdb_tx_contract::receipt::Receipt;
use rtdb_domain::retry_identity::{RetryIdentity, same_slot};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn same_receipt<R, G>(
        database: [u8; 16], offset: i64, position: u64, requested: RetryIdentity,
    ) -> spec_fn(Receipt<R, G>) -> bool {
        |r: Receipt<R, G>| r.key.wire() == requested.wire() && !r.request_local()
            && r.basis.database.0 == database && r.basis.version.0 == position + offset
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
    same_slot(left.as_bytes(), None, right.as_bytes(), None)
}

/// Other transactions' receipts do not prevent selection. Two matches,
/// including two copies of the same receipt, make the answer ambiguous.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let eligible = same_receipt(database, offset, position, *requested);
        &&& out.is_some() == (exists|i: int| #[trigger] only(rows@, eligible, i))
        &&& forall|i: int| #[trigger] only(rows@, eligible, i) ==> out == Some(rows@[i])
    }),
))]
pub(crate) fn unique<R, G>(
    rows: Vec<Receipt<R, G>>, database: [u8; 16], offset: i64, position: u64, requested: &RetryIdentity,
) -> Option<Receipt<R, G>> {
    let version = position.checked_add_signed(offset)?;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost eligible = same_receipt::<R, G>(database, offset, position, *requested); }
    let mut found: Option<usize> = None;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            version as int == position + offset,
            i <= rows.len(),
            eligible == same_receipt::<R, G>(database, offset, position, *requested),
            found matches Some(j) ==> j < i,
            forall|j: int| 0 <= j < i ==> (eligible(#[trigger] rows@[j]) == (found == Some(j as usize))),
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        let row = &rows[i];
        let same = same_key(&row.key, requested);
        let original = row.original_at(database, version);
        #[cfg(verus_keep_ghost)]
        proof! { assert(eligible(*row) == (same && original)); }
        if same && original {
            if found.is_some() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let chosen = found.unwrap() as int;
                    assert(eligible(rows@[chosen]));
                    assert forall|j: int| !#[trigger] only(rows@, eligible, j) by {
                        if only(rows@, eligible, j) {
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
    proof! { assert(only(rows@, eligible, j as int)); }
    let mut rows = rows;
    Some(rows.swap_remove(j))
}
