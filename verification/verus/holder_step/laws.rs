//! The name against the whole line, with the source behind it. The search is the shipped `Ancestor::holder`.

use crate::{ancestry::{Ancestor, reaches}, holder_step::{Behind, Named, names}};
use vstd::prelude::*;

verus! {

proof fn nearer(rows: Seq<Ancestor>, p: u64, i: int, j: int)
    requires
        reaches(rows, p, i),
        0 <= j <= i,
    ensures
        reaches(rows, p, j),
{
    assert forall|k: int| 0 <= k <= j implies p <= (#[trigger] rows[k]).forked_at by {}
}

/// Only one ancestor is the most distant one that the position reaches.
proof fn the_most_distant(rows: Seq<Ancestor>, p: u64, i: int, found: Option<usize>)
    requires
        reaches(rows, p, i),
        !reaches(rows, p, i + 1),
        match found {
            Some(at) => reaches(rows, p, at as int) && !reaches(rows, p, at + 1),
            None => !reaches(rows, p, 0),
        },
    ensures
        found matches Some(at) && at == i,
{
    match found {
        Some(at) => {
            if at < i { nearer(rows, p, i, at + 1); }
            if i < at { nearer(rows, p, at as int, i + 1); }
        }
        None => nearer(rows, p, i, 0),
    }
}

/// LAW: `longer` is the line with the source as one more ancestor behind it. A search of the listed line and one look at the
/// source give the name that a search of the whole line gives.
fn the_name_is_that_of_the_whole_line(line: &[Ancestor], longer: &[Ancestor], position: u64)
    requires
        longer@.len() == line@.len() + 1,
        forall|i: int| 0 <= i < line@.len() ==> #[trigger] longer@[i] == line@[i],
{
    let found = Ancestor::holder(line, position);
    let whole = Ancestor::holder(longer, position);
    let through = longer[line.len()].forked_at;
    let named = names(found, line.len(), Behind::Source { through }, position);
    proof {
        let n = line@.len() as int;
        assert forall|i: int| 0 <= i < n implies #[trigger] reaches(line@, position, i) == reaches(longer@, position, i) by {
            assert forall|j: int| 0 <= j <= i implies (#[trigger] longer@[j]).forked_at == line@[j].forked_at by {
                assert(longer@[j] == line@[j]);
            }
            if reaches(line@, position, i) {
                assert forall|j: int| 0 <= j <= i implies position <= (#[trigger] longer@[j]).forked_at by {
                    assert(position <= line@[j].forked_at);
                }
            }
            if reaches(longer@, position, i) {
                assert forall|j: int| 0 <= j <= i implies position <= (#[trigger] line@[j]).forked_at by {
                    assert(position <= longer@[j].forked_at);
                }
            }
        }
        match whole {
            Some(at) => {
                if at < n {
                    assert(reaches(line@, position, at as int));
                    assert(!reaches(line@, position, at + 1));
                    the_most_distant(line@, position, at as int, found);
                    if at + 1 == n && position <= through {
                        assert(reaches(longer@, position, n));
                    }
                    assert(named == Named::Listed(at));
                } else {
                    assert(position <= longer@[n].forked_at);
                    if n > 0 {
                        nearer(longer@, position, n, n - 1);
                        assert(reaches(line@, position, n - 1));
                        the_most_distant(line@, position, n - 1, found);
                    }
                    assert(named is Source);
                }
            }
            None => {
                if let Some(at) = found {
                    nearer(line@, position, at as int, 0);
                    assert(reaches(longer@, position, 0));
                }
                if n == 0 && position <= through {
                    assert(reaches(longer@, position, 0));
                }
                assert(named is Own);
            }
        }
    }
}

}
