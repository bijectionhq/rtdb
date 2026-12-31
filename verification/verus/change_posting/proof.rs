#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
pub mod ordered;

#[path = "../../../rust/crates/storage-encoding/src/index_key/component.rs"]
pub mod component;
pub mod index_key {
    pub use crate::component::{component_is_its_form, component_of, component_read_back, split_ordered_component};
    pub use crate::ordered::{ordered_bytes, ordered_spec};
}

#[path = "../../../rust/crates/storage-encoding/src/row_key/key.rs"]
pub mod row_key;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/typed-index/src/seek/posting.rs"]
mod posting;

use posting::{RowBatch, Step, posts_row, puts_of, row_posted, rows_of};
use vstd::prelude::*;

verus! {

/// The change index of the table that a step's row belongs to is the caller's choice, so the law takes the keys alone:
/// whatever steps a batch takes, and in whatever order, a row it changes has its own identity posted at the batch's
/// position. The batch is any one that the constructors make.
fn a_changed_row_is_posted_at_its_batch<Name, Table, Edit, Note: Copy, Other>(
    batch: RowBatch<Name, Table, Edit, Note, Other>, i: usize,
) -> (steps: Vec<Step<Name, Table, Edit, Note, Other>>)
    requires i < batch.taken().len(),
    ensures
        steps@ == batch.taken(),
        steps@[i as int].row() matches Some(key) ==> exists|j: int| i < j < steps@.len()
            && #[trigger] posts_row(steps@[j].put(), key, batch.at()),
{
    let steps = batch.into_steps();
    proof {
        let (rows, puts) = (rows_of(steps@), puts_of(steps@));
        assert(row_posted(rows, puts, batch.at(), i as int));
        if let Some(key) = steps@[i as int].row() {
            assert(rows[i as int] == Some(key));
            let j = choose|j: int| i < j < puts.len() && #[trigger] posts_row(puts[j], key, batch.at());
            assert(puts[j] == steps@[j].put());
        }
    }
    steps
}

/// A batch that posts no change changes no row.
proof fn a_batch_without_posts_changes_no_row(
    rows: Seq<Option<Seq<u8>>>, puts: Seq<Option<(Seq<u8>, Seq<u8>)>>, position: u64, i: int,
)
    requires
        posting::every_row_posted(rows, puts, position),
        0 <= i < rows.len(),
        forall|j: int| 0 <= j < puts.len() ==> #[trigger] puts[j] is None,
    ensures rows[i] is None,
{
    assert(row_posted(rows, puts, position, i));
    if let Some(key) = rows[i] {
        let j = choose|j: int| i < j < puts.len() && #[trigger] posts_row(puts[j], key, position);
        assert(puts[j] is None);
    }
}

}

fn main() {}
