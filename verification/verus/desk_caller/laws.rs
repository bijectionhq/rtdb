// Who may give a lifecycle order.
use crate::caller_step::{caller_step, CallerStep, Stand};
use vstd::prelude::*;

verus! {

/// A caller of one pool gives no order in another, whatever retry key it brings.
pub fn a_pool_caller_stays_in_its_pool(own_receipt: bool) {
    let out = caller_step(false, own_receipt, Stand::Pool { in_pool: false });
    assert(!(out is Held));
}

/// Nobody, an operator included, orders under the retry key of another principal.
pub fn a_retry_key_serves_only_its_principal(control: bool, stand: Stand) {
    let out = caller_step(control, false, stand);
    assert(out is AnotherReceipt);
}

/// An order of the cell is given only by an operator.
pub fn only_control_orders_for_the_cell(control: bool, own_receipt: bool) {
    let out = caller_step(control, own_receipt, Stand::Control);
    assert(out is Held ==> control);
}

}
