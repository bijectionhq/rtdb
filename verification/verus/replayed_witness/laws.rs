
use vstd::prelude::*;

verus! {

fn later_of(held: i64, next: i64) -> (out: i64)
    ensures out == if held >= next { held } else { next },
{
    if held >= next { held } else { next }
}

}
