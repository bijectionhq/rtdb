//! What votes for an older batch say.

use crate::shown_run::links_to_votes;
use vstd::prelude::*;

verus! {

/// The links go on from the batch upwards. So votes that were stored for an older batch lead nowhere, and the record is not
/// told as shown by them.
fn votes_of_an_older_batch_show_nothing(kept: u64, sealed: u64, links: &[u64]) -> (out: Option<usize>)
    requires
        kept < sealed,
        forall|i: int| 0 <= i < links@.len() ==> sealed < #[trigger] links@[i],
    ensures
        out is None,
{
    links_to_votes(kept, sealed, links)
}

}
