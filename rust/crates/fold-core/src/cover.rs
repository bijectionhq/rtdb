#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
use std::ops::RangeInclusive;

#[cfg(not(verus_keep_ghost))]
use rtdb_budget::kernel::Digest;

#[cfg(not(verus_keep_ghost))]
pub struct CoverEdges<'a, K> {
    pub image_root: Digest,
    pub positions: Option<RangeInclusive<u64>>,
    pub keys: &'a [K],
}

#[cfg(not(verus_keep_ghost))]
pub fn cover_edges<K>(
    through: u64,
    head: u64,
    image_root: Digest,
    keys: &[K],
) -> Option<CoverEdges<'_, K>> {
    if head < through {
        return None;
    }
    let positions = first_suffix_position(through, head).map(|first| first..=head);
    Some(CoverEdges {
        image_root,
        positions,
        keys,
    })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if through < head { Some((through + 1) as u64) } else { None }),
))]
pub(crate) fn first_suffix_position(through: u64, head: u64) -> Option<u64> {
    if through < head {
        Some(through + 1)
    } else {
        None
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn coverage_roots_the_image_and_every_position_strictly_after_it() {
        let edges = cover_edges(4, 6, [1; 32], &["image-key"]).unwrap();
        assert_eq!(edges.image_root, [1; 32]);
        assert_eq!(edges.positions.unwrap().collect::<Vec<_>>(), vec![5, 6]);
        assert_eq!(edges.keys, &["image-key"]);
        assert!(cover_edges(6, 4, [1; 32], &["image-key"]).is_none());

        let at_max = cover_edges(u64::MAX, u64::MAX, [1; 32], &["image-key"]).unwrap();
        assert!(at_max.positions.is_none());
    }
}
