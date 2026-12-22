#![allow(unexpected_cfgs)]

//! The decision of a status inquiry. `TxStatus` answers a principal's query from the durable summary alone, the write
//! admission it discloses included (the receipt row holds it beside the body, so no log entry is read): the only
//! other thing the writer holds that reaches the answer is whether the serving writer is still deciding the queried
//! key, and a writer never decides a key at or below its durable cut. A writer that recovered from a fresh checkpoint
//! holds the summary the uninterrupted writer holds (Lean `CheckpointReadback.selected_replay`), so both give every
//! principal the same answer to every query (Lean `CheckpointReadback.recovered_answers`, Verus
//! `laws::recovered_inquiry`).

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The answer to `query` asked by `principal`: what `pending` reports while the serving writer is still `deciding` the
/// queried key, else what `read` answers from the durable `summary`, the principal and the query. The caller passes the
/// durable summary as `summary` and the principal's receipt namespace as `principal`; `read` sees nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        deciding ==> call_requires(pending, ()),
        !deciding ==> call_requires(read, (summary, principal, query)),
    ensures
        deciding ==> call_ensures(pending, (), out),
        !deciding ==> call_ensures(read, (summary, principal, query), out),
))]
pub(crate) fn answer<S, P, Q, A, F: FnOnce(&S, &P, Q) -> A, G: FnOnce() -> A>(
    deciding: bool, summary: &S, principal: &P, query: Q, read: F, pending: G,
) -> A {
    if deciding { pending() } else { read(summary, principal, query) }
}
