//! Comparison domains for nullable measurements and expiry keys.

use crate::kind::{Kind, allows};
use crate::model::Value;
use crate::query_w43_step::by_expiry;
use crate::scalar_id::ScalarId;
use crate::spatial_w43_step::measurement;
use crate::tuple_expr_w43_step::domain;
use vstd::prelude::*;

verus! {

proof fn expiry_key_domain(keys: usize, expires: bool, descending: bool, at: Option<i64>)
    requires by_expiry(keys, expires, descending),
    ensures
        keys == 1 && !descending,
        allows(Kind::Timestamp, domain(match at {
            Some(time) => Value::Timestamp(time),
            None => Value::Null,
        })),
{
}

proof fn nullable_distance_domain(id: ScalarId, value: Value)
    requires
        id is StDistance || id is SpatialDistance,
        value is Float64 || value is Null,
    ensures
        measurement(id),
        allows(Kind::Float, domain(value)),
        allows(Kind::Exact, domain(value)) <==> value is Null,
{
}

proof fn exact_numbers_share_a_domain(integer: i64, unscaled: i128, scale: u8)
    ensures
        domain(Value::Int64(integer)) == domain(Value::Decimal { scale, unscaled }),
        domain(Value::Int64(integer)) == Kind::Exact,
{
}

}
