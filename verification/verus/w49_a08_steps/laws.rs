//! Boundary cases for store recognition, publication and suspension retries.

use crate::admission_w49_step::same_order;
use crate::offline_w49_step::{FileKind, ImageEntry, PAYLOAD_OVERHEAD, has_local_markers, image_entry, valid_length};
use vstd::prelude::*;

verus! {

proof fn incomplete_keys_need_next(primary: bool, secondary: bool, keeper: bool, register: bool)
    requires !primary || !secondary,
    ensures
        !has_local_markers(false, primary, secondary, keeper, register),
        has_local_markers(true, primary, secondary, keeper, register) <==> keeper || register,
{
}

proof fn staging_never_publishes(valid: bool, root: bool, image: bool)
    ensures
        image_entry(valid, true, root, image) != ImageEntry::Root,
        image_entry(valid, true, root, image) != ImageEntry::Image,
        (image_entry(valid, true, root, image) is Staged) <==> valid && (root || image),
{
}

proof fn invalid_names_never_publish(temporary: bool, root: bool, image: bool)
    ensures image_entry(false, temporary, root, image) is Unexpected,
{
}

fn only_staged_files_accept_every_length(len: u64) {
    let staged = valid_length(FileKind::Staged, len);
    let marker = valid_length(FileKind::Marker, 1);
    let image = valid_length(FileKind::Image, 1);
    let checkpoint = valid_length(FileKind::Checkpoint, 1);
    assert(staged && !marker && !image && !checkpoint);
}

fn header_alone_is_no_manifest() {
    let image = valid_length(FileKind::Image, PAYLOAD_OVERHEAD as u64);
    let checkpoint = valid_length(FileKind::Checkpoint, PAYLOAD_OVERHEAD as u64);
    assert(image && !checkpoint);
}

fn checkpoint_has_image_room(len: u64) {
    let checkpoint = valid_length(FileKind::Checkpoint, len);
    let image = valid_length(FileKind::Image, len);
    assert(checkpoint ==> image);
}

proof fn a_conflicting_retry_cannot_reuse_a_plan(database: bool, retry: bool)
    requires !database || !retry,
    ensures !same_order(database, retry),
{
}

}
