// What a writer keeps of a replay that stopped (`rtdb_writer` `keep_replayed`).
use crate::kept::{Keeps, Stopped, kept};
use vstd::prelude::*;

verus! {

/// The writer goes on only over a prefix that this process holds and that the log did not contradict.
fn a_writer_goes_on_only_over_one_history(stopped: Stopped) {
    let keeps = kept(stopped);
    assert(keeps is Prefix ==> !(stopped is Regressed)
        && (stopped matches Stopped::Failed { prefix, contradicts } ==> prefix && !contradicts));
    assert(stopped is Regressed ==> keeps is Fault);
}

}
