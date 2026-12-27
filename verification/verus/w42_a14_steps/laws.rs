//! The scalar visible to the folder is exactly the kernel selected by the binder.

use crate::{BinaryOp, ScalarId, program_w42_step::{Binary, kernel, lowering}};
use vstd::prelude::*;

verus! {

proof fn only_short_circuit_operators_skip_the_kernel(op: BinaryOp)
    ensures
        kernel(lowering(op)) == None <==> (op is And || op is Or),
        lowering(op) is And <==> op is And,
        lowering(op) is Or <==> op is Or,
{
}

proof fn the_folder_gets_the_bound_kernel(op: BinaryOp, id: ScalarId)
    requires lowering(op) == Binary::Kernel(id),
    ensures kernel(lowering(op)) == Some(id),
{
}

proof fn null_safe_comparisons_keep_their_polarity()
    ensures
        kernel(lowering(BinaryOp::IsDistinctFrom)) == Some(ScalarId::DistinctFrom),
        kernel(lowering(BinaryOp::IsNotDistinctFrom)) == Some(ScalarId::NullEq),
        kernel(lowering(BinaryOp::IsNotDistinctFrom)) != kernel(lowering(BinaryOp::Eq)),
{
}

}
