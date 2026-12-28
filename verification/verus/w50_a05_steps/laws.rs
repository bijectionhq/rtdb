//! Publication availability cannot change a terminal answer, and genesis has no timestamp.

use crate::change_feed_w50_step::stamped;
use crate::data_service_w50_step::describes;
use vstd::prelude::*;

verus! {

proof fn publication_preserves_terminal<T, P, E>(
    reply: T, place: P, error: E, ready: (Option<T>, Option<P>), absent: (Option<T>, Option<P>),
)
    requires
        describes::<T, P, E>(reply, Ok(place), ready),
        describes::<T, P, E>(reply, Err(error), absent),
    ensures
        ready.0 == absent.0,
        absent.0 == Some(reply),
        ready.1 == Some(place),
        absent.1 == None,
{
}

proof fn only_genesis_omits_time(position: u64, micros: i64, time: Option<i64>)
    requires stamped(position, micros, time),
    ensures
        time.is_none() <==> position == 0,
        position > 0 ==> time == Some(micros),
{
}

}
