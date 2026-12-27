//! A certified birth preserves its lineage and admits only canonical tags.

use crate::image_w42_step::{ImageLineage, decoded, encoded};
use vstd::prelude::*;

verus! {

proof fn lineage_survives_recovery(policy: ImageLineage)
    ensures decoded(encoded(policy)) == Some(policy),
{
}

proof fn accepted_tags_are_canonical(tag: u8, policy: ImageLineage)
    requires decoded(tag) == Some(policy),
    ensures encoded(policy) == tag,
{
}

proof fn unknown_tags_have_no_lineage(tag: u8)
    requires tag > 1,
    ensures decoded(tag) == None::<ImageLineage>,
{
}

}
