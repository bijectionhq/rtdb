//! Both coordinates of a Total frame have independent presence.

use rtdb_storage_encoding::needed::{Refused, present};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (Some(live_at), Some(moving)),
))]
pub(super) fn fields(live_at: i64, moving: bool) -> (Option<i64>, Option<bool>) {
    (Some(live_at), Some(moving))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> (live_at is Some && moving is Some),
    out matches Ok(pair) ==> live_at == Some(pair.0) && moving == Some(pair.1),
    out matches Err(error) ==> error.lack is Missing
        && error.field == (if live_at is None { "total.frame.live_at_micros" } else { "total.frame.moving_valid_time" }),
))]
pub(super) fn read(live_at: Option<i64>, moving: Option<bool>) -> Result<(i64, bool), Refused> {
    let time = present("total.frame.live_at_micros", live_at)?;
    let choice = present("total.frame.moving_valid_time", moving)?;
    Ok((time, choice))
}
