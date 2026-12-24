//! Orders of events in which a due item is cleared while somebody arms it again.

use crate::{contract::{Law, Next}, unindex_run::*};
use vstd::prelude::*;

verus! {

/// **An arm that wins the index keeps its invitation.** Outside a disposal nothing was taken back before the index moved.
fn an_arm_that_won_keeps_its_invitation<H, W, F>(index: H) -> (out: Turn<H, W, F>)
    ensures out == ended::<H, W, F>(Err(Unfinished::Moved)),
{
    let run = UnindexRun { disposing: false, stage: Stage::Reading };
    let asked: Turn<H, W, F> = run.on(Told::Entry(index));
    match asked {
        Next::Ask(_, run) => run.on(Told::Moved),
        other => other,
    }
}

/// **An item loses its invitation only after the index let it go.**
proof fn an_invitation_goes_after_the_index<H, W, F>(run: UnindexRun, item: W)
    requires <UnindexRun as Law<Act<H, W>, Told<H, W, F>, End<W, F>>>::awaits(&run, Act::Clean(item)),
    ensures unindexed(item),
{
}

/// **Before the index moved, only a disposal takes an invitation back.**
proof fn only_a_disposal_uninvites_first<H, W, F>(run: UnindexRun, index: H)
    requires <UnindexRun as Law<Act<H, W>, Told<H, W, F>, End<W, F>>>::awaits(&run, Act::Uninvite(index)),
    ensures run.disposing,
{
}

}
