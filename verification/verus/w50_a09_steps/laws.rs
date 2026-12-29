//! Successor authority, seat release, pool handoff and retired image boundaries.

use crate::acts_w50_step::{Seal, releases};
use crate::seats_step::standing_floor_epoch;
use crate::sources_step::interval_end;
use crate::suspension_w50_step::{retire_through, retirement};
use crate::tenure::SealedTenure;
use crate::verbs_w50_step::{PoolOrder, permitted};
use vstd::prelude::*;

verus! {

/// A writer that takes the seat after a Resume opened above every epoch that the Resume retired. A Resume refuses the last epoch
/// there is, so the premise holds of each that landed.
fn successor_clears_all_retired_epochs(won: u64, prior: u64, suspension: u64, observed: u64)
    requires retirement(prior, suspension, observed) < u64::MAX,
{
    let retired = retire_through(prior, suspension, observed);
    let tenure = SealedTenure::select(won, standing_floor_epoch(false, retired));
    if tenure.is_some() {
        assert(won > prior && won > suspension && won > observed);
    }
}

fn every_eligible_writer_keeps_its_opening_epoch(won: u64, prior: u64, suspension: u64, observed: u64)
    requires won > prior, won > suspension, won > observed,
{
    let through = retire_through(prior, suspension, observed);
    let floor = standing_floor_epoch(false, through);
    let selected = SealedTenure::select(won, floor);
    let reported = match selected {
        Some(tenure) => Some(tenure.epoch()),
        None => None,
    };
    assert(reported == Some(won));
}

fn a_retired_epoch_cannot_reopen(won: u64, prior: u64, suspension: u64, observed: u64)
    requires
        retirement(prior, suspension, observed) < u64::MAX,
        won <= prior || won <= suspension || won <= observed,
{
    let retired = retire_through(prior, suspension, observed);
    let tenure = SealedTenure::select(won, standing_floor_epoch(false, retired));
    assert(tenure is None);
}

proof fn a_suspension_releases_its_seat()
    ensures releases(Seal::Release),
{
}

proof fn adoption_keeps_the_destination_seat<M, N>(transfer: N)
    ensures permitted(PoolOrder::<M, N>::Adopt(transfer)), !releases(Seal::Adopt),
        !permitted(PoolOrder::<M, N>::Retire),
{
}

proof fn consecutive_images_partition_the_prefix(from: u64, next: u64, last: u64)
    requires from < next, next <= last,
    ensures interval_end(from, Some(next), last) == Some((next - 1) as u64),
        interval_end(next, None, last) == Some(last),
        from <= next - 1 < next,
{
}

proof fn no_image_starts_after_the_erase_prefix(from: u64, next: Option<u64>, last: u64)
    requires from > last,
    ensures interval_end(from, next, last) == None,
{
}

}
