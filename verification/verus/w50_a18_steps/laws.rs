//! Read identity flows from the put projection to keyed writes and locality evidence.
//! Session reuse requires one unambiguous source of authority.

use crate::dml_w50_step::projected;
use crate::mutation_encoding_w50_step::supplied_id_allowed;
use crate::service_w50_step::{Bearer, Conflict, refusal};
use crate::writer_batch_w50_step::entry;
use vstd::prelude::*;

verus! {

proof fn supplied_key_needs_an_update_source<I>(update: bool, source: Option<I>)
    ensures
        supplied_id_allowed(projected(update, source).is_some(), true)
            <==> (update && source.is_some()),
        supplied_id_allowed(projected(update, source).is_some(), false),
{
}

proof fn located_update_preserves_identity<I, L>(update: bool, source: Option<I>, iid: I, value: L)
    requires projected(update, source) == Some(iid),
    ensures
        entry(iid, Some(value)) == Some((iid, value)),
        entry::<I, L>(iid, None).is_none(),
        source == Some(iid),
{
}

proof fn forwarding_never_reuses_a_session(bearer: Bearer, cookie: bool, mismatch: bool)
    requires refusal(bearer, cookie, mismatch, true).is_none(),
    ensures bearer == Bearer::Absent, !cookie,
{
}

proof fn conflicting_session_names_take_precedence(forwarded: bool)
    ensures refusal(Bearer::Session, true, true, forwarded) == Some(Conflict::Mismatch),
{
}

}
