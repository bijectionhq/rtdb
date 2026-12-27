//! Only the observed closed stage may be released, and replay cannot skip a mismatched put.
use crate::replay_w49_step::accepts;
use crate::staging_w49_step::{MarkAction, action_for};
use vstd::prelude::*;

verus! {

proof fn release_requires_the_closed_stage<T>(read: Option<(bool, T)>, stage: T)
    requires action_for(read) == MarkAction::Release(stage),
    ensures read == Some((true, stage)),
{
}

proof fn only_live_stages_are_shown<T>(read: Option<(bool, T)>, stage: T)
    ensures
        (action_for(read) == MarkAction::Show(stage)) <==> (read == Some((false, stage))),
        (action_for(read) is Retry) <==> read.is_none(),
{
}

proof fn put_requires_the_requested_units<T>(requested: T, stored: T)
    ensures
        accepts(Some(requested == stored)) <==> requested == stored,
        !accepts(None),
{
}

}
