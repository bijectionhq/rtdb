//! Embedded capability and checkpoint admission.
use crate::{capability_step, limits_step};
use vstd::prelude::*;

verus! {

/// The kinds that are not served fall into two answers, and only one of them says that the kind belongs here.
proof fn only_a_missing_kind_can_still_arrive(capability: capability_step::Capability)
    requires !(capability_step::served(capability) is Present),
    ensures
        capability_step::served(capability) is Missing <==> capability is MaintainedView,
        capability_step::served(capability) is OutOfScope <==> capability is Restore,
{
}

/// A fitting upper bound can discharge the image check. A missing or
/// over-limit bound leaves the exact successor size to decide admission.
fn submission_fits(
    body: u64, image: u64, upper: Option<u64>, append: u64, configured: usize, maximum: usize, count: usize, all_remove: bool,
) -> (out: bool)
    requires upper matches Some(bound) ==> image <= bound,
    ensures out <==> (body <= append && if count > 0 && all_remove {
        body as int <= maximum as int && image as int <= maximum as int
    } else {
        body as int <= configured as int && image as int <= configured as int
    }),
{
    let reducing = limits_step::removal_only(count, all_remove);
    let limit = limits_step::image_limit(reducing, configured, maximum) as u64;
    let bounded = match upper {
        Some(bound) => limits_step::fits(bound, limit),
        None => false,
    };
    limits_step::fits(body, append) && limits_step::fits(body, limit) && (bounded || limits_step::fits(image, limit))
}

}
