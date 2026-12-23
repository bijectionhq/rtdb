//! When a page of the catalog keeps the name that it is stored under.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The stored page where it still holds the same content, or a new name. A page that keeps its name asks for none, so a
/// fold that changes nothing spends no page number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(name, ()),
    ensures
        same && stored is Some ==> out == Ok::<P, E>(stored->0),
        !same || stored is None ==> call_ensures(name, (), out),
))]
pub(super) fn kept_or_named<P, E, Name: FnOnce() -> Result<P, E>>(same: bool, stored: Option<P>, name: Name) -> Result<P, E> {
    match stored {
        Some(page) if same => Ok(page),
        _ => name(),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::kept_or_named;

    #[test]
    fn only_a_stored_page_of_the_same_content_keeps_its_name() {
        let mut named = 0;
        let mut page = |same, stored| kept_or_named(same, stored, || { named += 1; Ok::<_, ()>(100) }).unwrap();
        assert_eq!((page(true, Some(7)), page(false, Some(7)), page(true, None), page(false, None)), (7, 100, 100, 100));
        assert_eq!(named, 3);
        assert_eq!(kept_or_named(false, Some(7), || Err("exhausted")), Err("exhausted"));
    }
}
