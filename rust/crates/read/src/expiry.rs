#![allow(unexpected_cfgs)]

//! Row liveness and its equivalent typed predicate on the caller's clock.

use crate::filter::{Column, Compare, Filter};
use rtdb_schema::model::Value;
#[cfg(all(verus_keep_ghost, typed_area))]
use {crate::liveness::live, vstd::prelude::*};

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl Filter {
    /// The row is unexpired at `now`.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        ensures
            out.live_term() == Some(now),
            forall|expires: Option<i64>| #[trigger] out.matches_expiry(expires) == live(expires, now),
    ))]
    pub fn live_at(now: i64) -> Self {
        Self::Or(vec![
            Self::IsNull(Column::Expires),
            Self::Compare { column: Column::Expires, op: Compare::Gt, value: Value::Timestamp(now) },
        ])
    }
}

#[test]
fn expiry_predicate_agrees_with_row_visibility() {
    use rtdb_schema::model::{PrimaryKey, Row, ValidTime};
    for now in [i64::MIN, -1, 0, 9, 10, i64::MAX] {
        let filter = Filter::live_at(now);
        for expires in [None, Some(i64::MIN), Some(-1), Some(0), Some(10), Some(i64::MAX)] {
            let row = Row {
                key: PrimaryKey { prefix: vec![1], suffix: vec![2] },
                units: Default::default(), valid: ValidTime::ALWAYS, expires, columns: Default::default(),
            };
            assert_eq!(row.live_at(now), filter.matches(&row));
        }
    }
}
