//! Discrete admission decisions for coordinate maps and pure operations.
//! The caller checks finite constants and supplies the comparison outcomes.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Dimension dispatch is independent of which measurement was requested.
pub(super) enum PureKernel<M> {
    Measure(M),
    GroundProjection,
    Centroid,
    Standardize,
    Affine3d,
    Destination,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!blank && bytes <= 16_384),
))]
pub(super) fn pipeline_length(bytes: usize, blank: bool) -> bool {
    bytes <= 16_384 && !blank
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count <= 64),
))]
pub(super) fn resource_count(count: usize) -> bool {
    count <= 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!x_reversed_or_flat && !y_reversed_or_flat),
))]
pub(super) fn increasing_extent(x_reversed_or_flat: bool, y_reversed_or_flat: bool) -> bool {
    !(x_reversed_or_flat || y_reversed_or_flat)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (1 <= segments <= 64),
))]
pub(super) fn quadrants(segments: u16) -> bool {
    segments != 0 && segments <= 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!negative && !above_half_meridian),
))]
pub(super) fn destination_distance(negative: bool, above_half_meridian: bool) -> bool {
    !(negative || above_half_meridian)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match kernel {
        None => false,
        Some(PureKernel::Measure(_)) => ground,
        Some(PureKernel::Centroid) => ground,
        Some(PureKernel::GroundProjection) => !ground,
        Some(PureKernel::Standardize) => true,
        Some(PureKernel::Affine3d) => true,
        Some(PureKernel::Destination) => true,
    },
))]
pub(super) fn kernel_dimension<M>(kernel: Option<PureKernel<M>>, ground: bool) -> bool {
    match kernel {
        Some(PureKernel::Measure(_) | PureKernel::Centroid) => ground,
        Some(PureKernel::GroundProjection) => !ground,
        Some(PureKernel::Standardize | PureKernel::Affine3d | PureKernel::Destination) => true,
        None => false,
    }
}
