//! What a finished publication of a root says.

use crate::{contract::Law, root_run::*};
use vstd::prelude::*;

verus! {

/// A successor that reads the log finds the root covered, or an erase job is still owed to it.
proof fn a_published_root_is_covered_or_owed<S, E>(at: u64)
    requires <RootRun<S> as Law<Ask<S>, Told<S, E>, Result<Option<u64>, Refusal<E>>>>::meets((), Ok(Some(at))),
    ensures registered(at), exists|root: Named| #[trigger] landed(at, root) && (owing(root) || covered(at, root)),
{
    let root = choose|root: Named| #[trigger] accounted(at, root);
    assert(landed(at, root) && (owing(root) || covered(at, root)));
}

}
