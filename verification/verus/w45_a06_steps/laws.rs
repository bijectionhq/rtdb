//! A second send cannot weaken the quorum requested by a caller.

use crate::database_w45_step::{Submission, may_copy, quorum_flag};
use vstd::prelude::*;

verus! {

proof fn copies_preserve_the_wire_flag(submission: Submission, operations: usize, anchored: bool)
    requires may_copy(submission, operations),
    ensures
        operations > 0,
        quorum_flag(submission, anchored) == Some(false),
        quorum_flag(submission, !anchored) == Some(false),
{
}

proof fn quorum_never_falls_back(submission: Submission, operations: usize)
    requires quorum_flag(submission, true) == Some(true),
    ensures
        quorum_flag(submission, false) == None,
        !may_copy(submission, operations),
{
}

}
