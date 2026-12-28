//! Wide product columns, recorded sketch lengths and retention of a hold.

use crate::sketches_step;
use vstd::prelude::*;

verus! {

/// A file no longer than one that memory holds is held too.
proof fn a_shorter_file_fits(short: u64, long: u64)
    requires short <= long, sketches_step::fits(long),
    ensures sketches_step::fits(short),
{
}

}
