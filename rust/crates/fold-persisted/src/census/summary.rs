//! Required fields of a live-row summary, before the register opens the aggregate.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Missing {
    Time,
    Moment,
    Aggregate,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (Some(time), Some(moment), Some(aggregate)),
))]
pub(super) fn write<A>(time: i64, moment: i64, aggregate: A) -> (Option<i64>, Option<i64>, Option<A>) {
    (Some(time), Some(moment), Some(aggregate))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match (time, moment, aggregate) {
        (None, _, _) => out == Err(Missing::Time),
        (Some(_), None, _) => out == Err(Missing::Moment),
        (Some(_), Some(_), None) => out == Err(Missing::Aggregate),
        (Some(t), Some(m), Some(a)) => out == Ok((t, m, a)),
    },
))]
pub(super) fn read<A>(
    time: Option<i64>, moment: Option<i64>, aggregate: Option<A>,
) -> Result<(i64, i64, A), Missing> {
    let Some(time) = time else { return Err(Missing::Time) };
    let Some(moment) = moment else { return Err(Missing::Moment) };
    let Some(aggregate) = aggregate else { return Err(Missing::Aggregate) };
    Ok((time, moment, aggregate))
}
