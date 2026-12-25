use crate::ancestry::{Ancestor, reaches};
use vstd::prelude::*;

verus! {

proof fn nearer(rows: Seq<Ancestor>, p: u64, i: int, j: int)
    requires reaches(rows, p, i), 0 <= j <= i,
    ensures reaches(rows, p, j),
{
    assert forall|k: int| 0 <= k <= j implies p <= (#[trigger] rows[k]).forked_at by {}
}

/// The line of a regional replacement ends in its cell. The caller puts the database of the lost region behind it. That one
/// is named for exactly the positions that the oldest database of the line inherited, and every other position keeps the name
/// that it had.
pub(crate) fn a_source_behind_the_line_takes_only_what_the_oldest_inherited(line: &[Ancestor], longer: &[Ancestor], position: u64)
    requires
        longer@.len() == line@.len() + 1,
        forall|i: int| 0 <= i < line@.len() ==> #[trigger] longer@[i] == line@[i],
{
    let _ = longer.len();
    let short = Ancestor::holder(line, position);
    let long = Ancestor::holder(longer, position);
    proof {
        let n = line@.len() as int;
        assert forall|i: int| 0 <= i < n implies #[trigger] reaches(line@, position, i) == reaches(longer@, position, i) by {
            if reaches(line@, position, i) {
                assert forall|j: int| 0 <= j <= i implies position <= (#[trigger] longer@[j]).forked_at by {
                    assert(longer@[j] == line@[j]);
                }
            }
            if reaches(longer@, position, i) {
                assert forall|j: int| 0 <= j <= i implies position <= (#[trigger] line@[j]).forked_at by {
                    assert(longer@[j] == line@[j]);
                }
            }
        }
        match long {
            Some(b) => {
                if b < n {
                    assert(reaches(line@, position, b as int));
                    assert(!reaches(line@, position, b + 1));
                    if let Some(a) = short {
                        if a < b { nearer(line@, position, b as int, a + 1); }
                        if b < a { nearer(line@, position, a as int, b + 1); }
                    } else {
                        nearer(line@, position, b as int, 0);
                    }
                    assert(short == long);
                } else {
                    assert(position <= longer@[n].forked_at);
                    if n > 0 {
                        nearer(longer@, position, n, n - 1);
                        assert(reaches(line@, position, n - 1));
                    }
                }
            }
            None => {
                if let Some(a) = short {
                    nearer(line@, position, a as int, 0);
                    assert(reaches(longer@, position, 0));
                }
                assert(short is None);
            }
        }
        assert(reaches(longer@, position, n) <==> long == Some(n as usize)) by {
            if reaches(longer@, position, n) {
                if let Some(b) = long {
                    if b < n { nearer(longer@, position, n, b + 1); }
                } else {
                    nearer(longer@, position, n, 0);
                }
            }
        }
        assert(long != Some(n as usize) ==> long == short);
    }
}

}
