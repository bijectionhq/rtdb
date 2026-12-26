//! The valid time that an edit covers. The judge of a publication and the judge of a Stage ask it here, so the versions
//! that a caller must be able to write are those that the edit takes from.
#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

use super::instant::Instant;
#[cfg(verus_keep_ghost)]
use super::instant::resolved;
use crate::model::ValidTime;
#[cfg(verus_keep_ghost)]
use crate::{filter::instants::meets, model::valid_time::{holds, made}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn always() -> ValidTime { ValidTime { from: i64::MIN, to: None } }

}

/// What a put covers. One that names no start starts at its commit. A table without valid time has one version for all time, and a
/// put there names no edge. `None` refuses the put.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if valid_time {
        made(
            match from { Some(bound) => resolved(bound, time), None => time.0 },
            match to { Some(bound) => Some(resolved(bound, time)), None => None },
        )
    } else if from is None && to is None { Some(always()) } else { None },
    from is None && to is None && time.0 < i64::MAX ==> (out matches Some(valid) && holds(valid, time.0)),
))]
#[allow(clippy::manual_map)] // The contract needs the explicit match.
pub(crate) fn written(valid_time: bool, from: Option<Instant>, to: Option<Instant>, time: Timestamp) -> Option<ValidTime> {
    if !valid_time {
        return if from.is_none() && to.is_none() { Some(ValidTime { from: i64::MIN, to: None }) } else { None };
    }
    let from = match from {
        Some(bound) => bound.at_commit(time),
        None => time.0,
    };
    let to = match to {
        Some(bound) => Some(bound.at_commit(time)),
        None => None,
    };
    ValidTime::new(from, to)
}

/// What a delete covers: all that is left from its commit on, or all time in a table without valid time. So it takes from every
/// version that holds at its commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if valid_time { ValidTime { from: time, to: None } } else { always() },
    forall|held: ValidTime| #[trigger] holds(held, time) ==> meets(held.from, held.to, out.from, out.to),
))]
pub(crate) fn deleted(valid_time: bool, time: i64) -> ValidTime {
    ValidTime { from: if valid_time { time } else { i64::MIN }, to: None }
}

/// What a Stage judges for an edit whose time the publication will refuse: every version at the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match covered { Some(valid) => valid, None => always() },
    forall|at: i64| covered is None ==> #[trigger] holds(out, at),
))]
pub(crate) fn or_always(covered: Option<ValidTime>) -> ValidTime {
    match covered {
        Some(valid) => valid,
        None => ValidTime { from: i64::MIN, to: None },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_edit_covers_its_commit_unless_it_names_an_edge() {
        let at = Some(Instant::At(3));
        assert_eq!(written(true, None, None, Timestamp(7)), Some(ValidTime { from: 7, to: None }));
        assert_eq!(written(true, at, None, Timestamp(7)), Some(ValidTime { from: 3, to: None }));
        assert_eq!((written(true, None, at, Timestamp(7)), written(false, at, None, Timestamp(7))), (None, None));
        assert_eq!(written(false, None, None, Timestamp(7)), Some(ValidTime::ALWAYS));
        assert_eq!(written(false, None, at, Timestamp(7)), None);
        let overflow = Some(Instant::CommitTime { plus_micros: 2 });
        let invalid = written(true, overflow, None, Timestamp(i64::MAX - 1));
        assert_eq!(invalid, None);
        assert!(or_always(invalid).contains(i64::MIN));
        assert!(!deleted(true, 7).contains(6));
        assert_eq!((deleted(true, 7), deleted(false, 7)), (ValidTime { from: 7, to: None }, ValidTime::ALWAYS));
        assert_eq!((or_always(None), or_always(Some(deleted(true, 7)))), (ValidTime::ALWAYS, deleted(true, 7)));
    }
}
