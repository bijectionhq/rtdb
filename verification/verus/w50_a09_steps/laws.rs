//! Successor authority, suspension visibility, pool handoff and retired image boundaries.

use crate::acts_w50_step::{Seal, releases};
use crate::handoff_w50_step::advances;
use crate::reads_w50_step::settles;
use crate::sources_step::interval_end;
use crate::suspension_w50_step::retirement;
use crate::verbs_w50_step::{PoolOrder, permitted};
use vstd::prelude::*;

verus! {

proof fn successor_clears_all_retired_epochs(
    won: u64, version: u64, prior: u64, suspension: u64, observed: u64,
)
    requires advances(won, version, retirement(prior, suspension, observed)),
    ensures won > version, won > prior, won > suspension, won > observed,
{
}

proof fn a_retired_epoch_cannot_reopen(
    won: u64, version: u64, prior: u64, suspension: u64, observed: u64,
)
    requires won <= prior || won <= suspension || won <= observed,
    ensures !advances(won, version, retirement(prior, suspension, observed)),
{
}

proof fn suspension_releases_and_is_read_after_settlement()
    ensures releases(Seal::Release), settles(true, false), !settles(false, true),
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
