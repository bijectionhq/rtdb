#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::iter::IteratorSpec;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn exact_page<T, E>(
        visible: Seq<Result<T, E>>, limit: nat, result: Result<(Vec<T>, bool), E>,
    ) -> bool {
        match result {
            Ok((entries, more)) => {
                &&& entries@.len() <= limit
                &&& entries@.len() <= visible.len()
                &&& forall|i: int| 0 <= i < entries@.len() ==> #[trigger] visible[i] == Ok(entries@[i])
                &&& if more {
                    entries@.len() == limit && visible.len() > limit && visible[limit as int].is_ok()
                } else {
                    entries@.len() == visible.len()
                }
            },
            Err(error) => exists|i: int| 0 <= i <= limit && i < visible.len()
                && #[trigger] visible[i] == Err(error)
                && forall|j: int| 0 <= j < i ==> (#[trigger] visible[j]).is_ok(),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires visible.obeys_prophetic_iter_laws(), visible.decrease() is Some, limit > 0,
    ensures exact_page(visible.remaining(), limit as nat, out),
))]
pub(super) fn collect_page<T, E>(
    visible: impl Iterator<Item = Result<T, E>>, limit: usize,
) -> Result<(Vec<T>, bool), E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = visible.remaining(); }
    let mut remaining = visible;
    let mut entries = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        all == visible.remaining(),
        remaining.obeys_prophetic_iter_laws(), remaining.decrease() is Some,
        entries@.len() <= limit, entries@.len() <= all.len(),
        remaining.remaining() == all.skip(entries@.len() as int),
        forall|i: int| 0 <= i < entries@.len() ==> #[trigger] all[i] == Ok(entries@[i]),
        decreases remaining.decrease()->0,
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost seen = entries@.len(); }
        let Some(next) = remaining.next() else {
            return Ok((entries, false));
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(next == all[seen as int]); };
        let entry = match next {
            Ok(entry) => entry,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|i: int| 0 <= i < seen implies (#[trigger] all[i]).is_ok() by {
                        assert(all[i] == Ok(entries@[i]));
                    }
                }
                return Err(error);
            },
        };
        if entries.len() == limit {
            return Ok((entries, true));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(remaining.remaining() =~= all.skip(seen as int + 1));
        };
        entries.push(entry);
    }
}
