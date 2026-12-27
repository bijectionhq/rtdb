//! A directory extension authorizes exactly the additional path.
//! A directory disjoint from both relay paths cannot capture either RPC.

use crate::pool_relay_w44_step::listed;
use vstd::prelude::*;

verus! {

proof fn extending_directory(directory: Seq<&[u8]>, added: &[u8], path: Seq<u8>)
    ensures listed(directory.push(added), path) <==> listed(directory, path) || path == added@,
{
    let extended = directory.push(added);
    assert(extended[directory.len() as int] == added);
    if listed(extended, path) {
        let i = choose|i: int| 0 <= i < extended.len() && (#[trigger] extended[i])@ == path;
        if i < directory.len() {
            assert(directory[i] == extended[i]);
        }
    }
    if listed(directory, path) {
        let i = choose|i: int| 0 <= i < directory.len() && (#[trigger] directory[i])@ == path;
        assert(extended[i] == directory[i]);
    }
}

proof fn relay_paths_stay_outside_directory(directory: Seq<&[u8]>, feed: Seq<u8>, probe: Seq<u8>, path: Seq<u8>)
    requires
        forall|i: int| 0 <= i < directory.len() ==> (#[trigger] directory[i])@ != feed && directory[i]@ != probe,
        path == feed || path == probe,
    ensures !listed(directory, path),
{
    if listed(directory, path) {
        let i = choose|i: int| 0 <= i < directory.len() && (#[trigger] directory[i])@ == path;
        assert(directory[i]@ != feed && directory[i]@ != probe);
    }
}

}
