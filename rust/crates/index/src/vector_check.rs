use rtdb_value::error::Anomaly;

use crate::direction::{Direction, direction};

/// The direction of a vector of these components.
pub fn direction_of(components: impl Iterator<Item = f32>) -> Direction {
    direction(&components.map(f32::to_bits).collect::<Vec<_>>())
}

/// Why a search refuses a row whose vector has no distance to a probe of `dimensions` components that has a direction: no
/// answer leaves such a row out in silence. `None` where the vector has a distance.
pub fn undirected(components: impl ExactSizeIterator<Item = f32>, dimensions: usize) -> Option<Anomaly> {
    if components.len() != dimensions {
        return Some(Anomaly::from_code(crate::errors::CORRUPT_SECTION, "A stored vector has another dimension than its column"));
    }
    match direction_of(components) {
        Direction::Given => None,
        Direction::Zero => Some(Anomaly::from_code(rtdb_value::errors::VECTOR_ZERO_NORM,
            "A row that a search by cosine distance reads holds a zero vector")),
        Direction::NotFinite => Some(Anomaly::from_code(rtdb_value::errors::VECTOR_COMPONENT,
            "A row that a search by cosine distance reads holds a vector with a component that is not finite")),
    }
}

/// The refusal of a row that has no distance to a probe of `dimensions` components ([`undirected`]).
pub fn no_distance(stored: impl ExactSizeIterator<Item = f32>, dimensions: usize) -> Anomaly {
    undirected(stored, dimensions)
        .unwrap_or_else(|| Anomaly::from_code(rtdb_value::errors::VECTOR_ZERO_NORM, "The probe of a search by cosine distance has no direction"))
}
