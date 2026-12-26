//! A scoped image carries evidence only for a named label on a governed put.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Missing evidence and a label outside the reader's set both hide the image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (membership == Some(true))))]
// lean-link: row_image = RTDB.Read.Visibility.imageAllowed
pub(super) fn permits_image(membership: Option<bool>) -> bool {
    match membership {
        Some(held) => held,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_named_label_in_the_read_set_releases_an_image() {
        assert!(!permits_image(None));
        assert!(!permits_image(Some(false)));
        assert!(permits_image(Some(true)));
    }
}
