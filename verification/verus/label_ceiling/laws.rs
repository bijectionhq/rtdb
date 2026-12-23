// Who writes state that has no label.
use crate::label_ceiling::{admits, Unlabelled};
use vstd::prelude::*;

verus! {

/// A writer of some labels only never writes state that others rely on under every label.
pub fn a_writer_of_some_labels_is_refused(state: Unlabelled, reads_every_label: bool) {
    let out = admits(state, true, reads_every_label, false);
    assert(!out);
}

/// A reader of some labels only never writes a global or settles a counter.
pub fn a_reader_of_some_labels_settles_nothing(writes_every_label: bool) {
    let out = admits(Unlabelled::GlobalOrCounter, true, false, writes_every_label);
    assert(!out);
}

/// A submission without such writes is never refused for its labels.
pub fn an_ordinary_submission_is_not_refused(state: Unlabelled, reads_every_label: bool, writes_every_label: bool) {
    let out = admits(state, false, reads_every_label, writes_every_label);
    assert(out);
}

}
