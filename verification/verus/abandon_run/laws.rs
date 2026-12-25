//! What an Abandon can't take away, and what its caller may conclude.

use crate::{abandon_run::*, contract::Law};
use vstd::prelude::*;

verus! {

/// The parts of a publication that was applied, or that lost a part, are never released a second time.
proof fn only_an_open_key_is_released<E>(run: AbandonRun)
    requires <AbandonRun as Law<Ask, Told<E>, Result<u64, Refusal<E>>>>::awaits(&run, Ask::Release),
    ensures !abandoned(), !used(),
{
}

/// Whoever gets the bytes of an Abandon finds its release in the log, and no payload key is left over from it.
proof fn an_answer_stands_on_a_release<E>(bytes: u64)
    requires <AbandonRun as Law<Ask, Told<E>, Result<u64, Refusal<E>>>>::meets((), Ok(bytes)),
    ensures freed(bytes), retired(),
{
}

}
