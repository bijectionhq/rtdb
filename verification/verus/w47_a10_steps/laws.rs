//! A receipt can carry only the decision supplied by its adapter.

use crate::state_w47_step::binding;
use vstd::prelude::*;

verus! {

proof fn signed_receipt_origin<T>(adapter: Option<Option<T>>, decision: T)
    ensures binding(adapter) == Some(decision) <==> adapter == Some(Some(decision)),
{
}

proof fn rebinding_preserves_receipt<T>(adapter: Option<Option<T>>)
    ensures binding(Some(binding(adapter))) == binding(adapter),
{
}

proof fn missing_decision_clears_binding<T>(adapter: Option<Option<T>>)
    requires adapter is None || adapter == Some(None),
    ensures binding(adapter) == None,
{
}

}
