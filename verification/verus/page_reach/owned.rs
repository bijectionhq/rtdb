//! The directories of two databases in one family hold no common object.
use crate::path::ObjectKey;
use vstd::prelude::*;

verus! {
/// A database names its directory by a component of fixed width, so two databases' directories in one family differ and are
/// equally long.
fn one_owner(mine: &ObjectKey, theirs: &ObjectKey, key: &ObjectKey) -> (both: bool)
    requires mine.raw().len() == theirs.raw().len(), mine.raw() != theirs.raw(),
    ensures !both,
{
    let own = key.is_under(mine);
    let other = key.is_under(theirs);
    proof! {
        let n = mine.raw().len() as int;
        if own && other {
            if key.raw() != mine.raw() && key.raw() != theirs.raw() {
                assert(key.raw().take(n) == mine.raw());
                assert(key.raw().take(n) == theirs.raw());
            }
            assert(false);
        }
    }
    own && other
}
}
