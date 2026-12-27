//! Composition laws for publication claims, the answers of a retry key and the replay of a served log.

use crate::{decision_step, replay_step};

use vstd::prelude::*;

verus! {

/// Each record that the replay takes leaves one fewer missing, so it ends at the base and never passes it.
proof fn each_record_leaves_one_fewer(next: u64, base: u64)
    requires replay_step::wanting(next, base),
    ensures
        replay_step::missing((next + 1) as u64, base) == replay_step::missing(next, base) - 1,
        replay_step::missing((next + 1) as u64, base) >= 0,
{
}

}
