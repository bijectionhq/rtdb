//! Boundary cases for store recognition, publication and suspension retries.

use crate::admission_w49_step::same_order;
use crate::offline_w49_step::{Envelope, ImageEntry, envelope_fits, has_local_markers, image_entry};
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

proof fn header_alone_is_no_manifest(overhead: u64)
    ensures
        envelope_fits(Envelope::Object, overhead, overhead),
        !envelope_fits(Envelope::Manifest, overhead, overhead),
        !envelope_fits(Envelope::Key, overhead, overhead),
{
}

proof fn key_has_manifest_room(len: u64, overhead: u64)
    requires envelope_fits(Envelope::Key, len, overhead),
    ensures envelope_fits(Envelope::Manifest, len, overhead), envelope_fits(Envelope::Object, len, overhead),
{
}

proof fn a_conflicting_retry_cannot_reuse_a_plan(database: bool, retry: bool)
    requires !database || !retry,
    ensures !same_order(database, retry),
{
}

}
