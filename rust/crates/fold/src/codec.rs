#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
use rtdb_types::kernel::KeyName;

#[cfg(not(verus_keep_ghost))]
use crate::{
    digest::Digest,
    history::{Folded, Machine},
    install::{ImageAnchor, ImageTable},
    intake::Watermarks,
};

#[cfg(not(verus_keep_ghost))]
pub trait Codec {
    type Machine: Machine;
    type Image;
    type Error;

    fn checkpoint(
        &self,
        version: u64,
        state: &Folded<Self::Machine>,
    ) -> Result<Self::Image, Self::Error>;

    fn restore(&self, image: &Self::Image) -> Result<Decoded<Self::Machine>, Self::Error>;
}

#[cfg(not(verus_keep_ghost))]
pub struct Decoded<M> {
    pub capture: ImageAnchor,
    pub machine: M,
    pub intake: Watermarks,
    pub version: u64,
    pub keys: Vec<KeyName>,
    pub root: Digest,
    pub fold: Digest,
    /// Every table the image's catalog holds, with its flush marks.
    pub tables: Vec<ImageTable>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == current || observed as int + 1 == current as int),
))]
pub fn supported_codec(current: u64, observed: u64) -> bool {
    observed == current || (observed < current && current - observed == 1)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn supported_codec_window_accepts_current_and_previous_versions() {
        assert!(supported_codec(2, 1));
        assert!(supported_codec(2, 2));
        assert!(!supported_codec(2, 0));
        assert!(!supported_codec(2, 3));
        assert!(supported_codec(0, 0));
        assert!(!supported_codec(0, u64::MAX));
    }
}
