// The served-log settler (`logkeeper_logs/settling.rs`).
use crate::settling::{Settling, SettlingNews};
use vstd::prelude::*;

verus! {

/// Whatever arrives after a failed pass, the next state is not a pass.
pub(crate) fn a_failed_pass_waits(news: SettlingNews) -> (out: Settling)
    ensures !(out is Pass),
{
    Settling::Pass.turn(SettlingNews::Settled { failed: true }).turn(news)
}

} // verus!
