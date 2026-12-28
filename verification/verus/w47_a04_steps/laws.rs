//! Order-independent multipart expiry and the delimiters of one conditional write.

use crate::open_w47_step::{opaque, seconds, shortest, single_tag};
use vstd::prelude::*;

verus! {

proof fn rule_order_preserves_expiry(
    held: i32,
    first_enabled: bool, first_covering: bool, first: Option<i32>,
    second_enabled: bool, second_covering: bool, second: Option<i32>,
)
    requires held >= 0,
    ensures
        seconds(shortest(shortest(held, first_enabled, first_covering, first), second_enabled, second_covering, second))
            == seconds(shortest(shortest(held, second_enabled, second_covering, second), first_enabled, first_covering, first)),
{
}

proof fn enabled_limit_survives_later_rules(days: i32, enabled: bool, covering: bool, next: Option<i32>)
    requires days > 0,
    ensures
        0 < seconds(shortest(shortest(0, true, true, Some(days)), enabled, covering, next)) <= seconds(days),
        seconds(days) > 0,
{
}

proof fn single_tag_excludes_list_separators(tag: Seq<u8>, i: int)
    requires single_tag(tag), 1 <= i < tag.len() - 1,
    ensures tag[i] != 44, tag[i] != tag[0], tag[i] != tag[tag.len() - 1],
{
    assert(opaque(tag[i]));
}

}
