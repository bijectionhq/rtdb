use crate::fork_catalog::{handed_on, read_at, read_version, sound, CatalogFacts};
use crate::version_line::{alignment, position, version};
use vstd::prelude::*;

verus! {

/// The successor of a lost fork child stands on the child's own root, whatever catalog that root named. It reads the
/// version that the child read, on the child's line. Where the child shared a capped catalog its root names no version.
pub(crate) proof fn a_lost_child_leaves_a_sound_root(birth: CatalogFacts)
    requires
        sound(birth),
    ensures
        sound(handed_on(birth)),
        read_at(handed_on(birth)) == (if birth.shared is None { read_at(birth) } else { None }),
        handed_on(birth).at == birth.at && handed_on(birth).frontier == birth.frontier,
{
}

/// The first version that a child writes follows the version of its root, so no commit that it reads shares a version with
/// one of its own. The successor of a lost database writes no version that the root it takes over covers.
pub(crate) fn a_child_writes_above_all_that_it_reads(birth: CatalogFacts)
    requires
        sound(birth),
        birth.at < u64::MAX,
{
    let line = alignment(birth.at, birth.frontier);
    assert(line is Some <==> birth.frontier - birth.at <= i64::MAX);
    if let Some(offset) = line {
        let root = position(birth.frontier, offset);
        assert(root == Some(birth.at));
        let inherited = read_version(birth);
        if let Some(read) = inherited {
            let mapped = position(read, offset);
            assert(mapped is Some <==> read >= offset as int);
            if let Some(at) = mapped {
                assert(at <= birth.at);
            }
        }
        let first = version(birth.at + 1, offset);
        assert(first is None <==> birth.frontier == u64::MAX);
        if let Some(first) = first {
            assert(first == birth.frontier + 1);
            if let Some(read) = inherited {
                assert(read < first);
            }
        }
    }
}

}
