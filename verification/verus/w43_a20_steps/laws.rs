//! Compose the subspace verdict with both ways of looking up a page.

use crate::page_names_w43_step::{Key, selected};
use vstd::prelude::*;

verus! {

proof fn exactly_one_lookup_succeeds<T>(top: bool, digest: T)
    ensures
        (selected::<T>(top, None) == Key::Direct) <==> (selected(top, Some(digest)) == Key::UnexpectedDigest),
        (selected(top, Some(digest)) == Key::Root(digest)) <==> (selected::<T>(top, None) == Key::MissingDigest),
        (selected::<T>(top, None) == Key::Direct) != (selected(top, Some(digest)) == Key::Root(digest)),
{
}

proof fn distinct_root_inputs_remain_distinct<T>(first: T, second: T)
    requires first != second,
    ensures selected(true, Some(first)) != selected(true, Some(second)),
{
}

}
