// What the authority of a statement lets its caller learn (spec/trust.allium `DecisionScopeSupport`).

use crate::authority::*;
use vstd::prelude::*;

verus! {

/// READ-AUTHORITY-1. A decision learns of a stored row only where a query under the same authority shows it.
pub(crate) fn a_decision_sees_what_its_query_sees(scope: ScopeFilter) {
    let queried = StatementScope::Query(scope).admits_winner();
    let decided = StatementScope::Decision(scope.for_decision()).admits_winner();
    assert(queried is Ok);
    assert(decided is Ok ==> decided == queried);
    assert(decided is Err ==> queried == Ok::<bool, ProtectedRowUnreadable>(false));
}

/// READ-AUTHORITY-2. A decision that was refused its answers clears nothing but what its own writes replace, and one
/// that was refused its writes as well clears nothing.
pub(crate) fn a_refused_right_is_not_regained(decision: DecisionScope, support: DecisionSupport) {
    let unread = decision.with_row_answers(RowAnswers::Refused);
    let cleared = unread.clear(support);
    assert(cleared is Ok ==> support is Written);
    let shut = unread.with_row_writes(RowWrites::Refused).clear(support);
    assert(shut is Err);
}

}
