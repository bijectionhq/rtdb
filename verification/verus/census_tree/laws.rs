use crate::census_shape::{key, under};
use vstd::prelude::*;

verus! {

/// Two rows that all the branch bytes lead to are one row. So more rows than a leaf holds leave a byte to cut by, and no
/// writer makes a branch that a reader refuses for its depth.
pub(crate) proof fn a_whole_key_names_one_row(iid: [u8; 16], table: [u8; 16], iid2: [u8; 16], table2: [u8; 16], path: Seq<u8>)
    requires
        path.len() == 32,
        under(key(iid, table), path),
        under(key(iid2, table2), path),
    ensures iid@ == iid2@, table@ == table2@,
{
    let (a, b) = (key(iid, table), key(iid2, table2));
    assert forall|d: int| 0 <= d < 32 implies a[d] == b[d] by { assert(path[d] == a[d]); assert(path[d] == b[d]); }
    assert forall|d: int| 0 <= d < 16 implies iid@[d] == iid2@[d] by { assert(a[d] == iid@[d]); assert(b[d] == iid2@[d]); }
    assert forall|d: int| 0 <= d < 16 implies table@[d] == table2@[d] by {
        assert(a[16 + d] == table@[d]);
        assert(b[16 + d] == table2@[d]);
    }
    assert(iid@ =~= iid2@);
    assert(table@ =~= table2@);
}

/// The child that a writer cuts a row into is the one child under which a reader admits it.
pub(crate) proof fn a_row_lies_under_one_child(key: Seq<u8>, path: Seq<u8>, byte: u8)
    requires under(key, path), path.len() < key.len(),
    ensures under(key, path.push(byte)) == (byte == key[path.len() as int]),
{
    let next = path.push(byte);
    assert(next[path.len() as int] == byte);
    if byte == key[path.len() as int] {
        assert forall|d: int| 0 <= d < next.len() implies next[d] == #[trigger] key[d] by {
            if d < path.len() { assert(next[d] == path[d]); }
        }
    }
}

}
