//! What two reads of one erase rewrite share.

use crate::{absorb_read::*, contract::Law};
use vstd::prelude::*;

verus! {

/// The writer and every replay of its record fold the same sketches: two reads for one rewrite, over catalogs that hold the
/// same of it, end alike. A read that a fault of the store stopped has no end, and is begun again.
proof fn every_read_of_a_rewrite_ends_alike<U>(outputs: nat, written: Result<End<U>, Stray>, replayed: Result<End<U>, Stray>)
    requires
        <AbsorbRead<U> as Law<Ask<U>, Told<U>, Result<End<U>, Stray>>>::meets(outputs, written),
        <AbsorbRead<U> as Law<Ask<U>, Told<U>, Result<End<U>, Stray>>>::meets(outputs, replayed),
    ensures
        written == replayed,
{
}

}
