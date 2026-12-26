use crate::{contribution::{Contribution, Indexed, Ordinals}, stage};
use std::num::TryFromIntError;
use vstd::prelude::*;

verus! {

/// M59. Reading the inverse map at any staged position recovers its
/// source ordinal, independently for each arm of the submission.
fn arm_ordinals_round_trip<M>(
    primary: &[Indexed<&M>], alternative: &[Indexed<&M>],
) -> (out: Result<Ordinals, TryFromIntError>)
    requires
        forall|i: int| 0 <= i < primary@.len() ==> (#[trigger] primary@[i]).0 <= u32::MAX,
        forall|i: int| 0 <= i < alternative@.len() ==> (#[trigger] alternative@[i]).0 <= u32::MAX,
    ensures
        out.is_ok(),
        out matches Ok(maps) ==> {
            &&& maps.primary@.len() == primary@.len()
            &&& maps.alternative@.len() == alternative@.len()
            &&& forall|i: int| 0 <= i < primary@.len() ==> #[trigger] maps.primary@[i] == primary@[i].0
            &&& forall|i: int| 0 <= i < alternative@.len() ==> #[trigger] maps.alternative@[i] == alternative@[i].0
        },
{
    let mut maps = stage::plan::<(), ()>(None).ordinals;
    let first: Contribution<'_, (), M, ()> = Contribution::Primary(primary);
    let second: Contribution<'_, (), M, ()> = Contribution::Fallback(alternative);
    first.ordinals(&mut maps)?;
    second.ordinals(&mut maps)?;
    Ok(maps)
}

}
