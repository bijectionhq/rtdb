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

/// The key that one database's directory gives to a name lies in that directory, and in no other database's. So a name, which
/// says nothing of its database, reaches only the objects of the database whose directory is asked.
fn a_name_stays_with_its_owner(mine: &ObjectKey, theirs: &ObjectKey, name: &ObjectKey) -> (out: (bool, bool))
    requires mine.raw().len() == theirs.raw().len(), mine.raw() != theirs.raw(),
    ensures out.0, !out.1,
{
    let Some(key) = mine.joined(name, |_| String::new()) else { return (true, false) };
    proof! {
        assert(key.raw().take(mine.raw().len() as int) =~= mine.raw());
        assert(key.raw()[mine.raw().len() as int] == 47);
    }
    (key.is_under(mine), one_owner(mine, theirs, &key))
}
}
