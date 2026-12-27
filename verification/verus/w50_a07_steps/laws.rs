//! What must survive from seal judgement through replacement and publication.
use crate::judge_w50_step::{Review, adopts_selected, review_for};
use crate::last_question_w50_step::{Answer, answer_for};
use crate::register_w50_step::{Replacement, accepts_attachment, accepts_held, replacement_for};
use crate::staging_w50_step::{Write, can_publish, write_for};
use vstd::prelude::*;

verus! {

proof fn judged_turn_replaces_only_its_mark(current: bool, ended: bool, hidden: bool, exact: bool)
    requires review_for(current, ended, true, hidden) == Review::Judge,
    ensures
        current && !ended && hidden,
        (replacement_for(hidden, Some(exact)) == Replacement::Proceed) <==> exact,
        replacement_for(hidden, None) == Replacement::Busy,
{
}

proof fn public_move_requires_the_selected_annex(hidden: bool, selected: bool, exact: bool)
    requires adopts_selected(selected, exact), replacement_for(hidden, None) == Replacement::Proceed,
    ensures selected && exact && !hidden,
{
}

proof fn publishing_an_attached_birth(
    same_log: bool, fresh: bool, successor: bool, private: bool, prior: Option<bool>, selected: bool, parked: bool,
)
    requires
        write_for(same_log, fresh, successor) == Write::Install,
        accepts_attachment(private, prior),
        can_publish(same_log, selected, parked),
    ensures same_log && fresh && successor && private && prior != Some(false) && selected && parked,
{
}

proof fn held_end_binds_both_facts(genesis: bool, batch: bool)
    ensures accepts_held(genesis, batch) <==> (genesis && batch),
{
}

proof fn only_proof_permits_rootless_end<T, E>(reply: Result<Result<T, (bool, u64)>, E>)
    ensures
        (answer_for(reply) == Answer::Proven) <==> (match reply { Ok(Ok(_)) => true, _ => false }),
        match reply {
            Ok(Err((true, through))) => answer_for(reply) == Answer::Needed(through),
            Ok(Err((false, _))) | Err(_) => answer_for(reply) == Answer::Unreachable,
            Ok(Ok(_)) => answer_for(reply) == Answer::Proven,
        },
{
}

}
