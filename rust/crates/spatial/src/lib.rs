mod access;
mod definition;
mod lane;
mod postings;

use rtdb_expr::spatial as kernel;
#[cfg(test)]
use rtdb_expr::spatial::bijection_geometry;
pub use rtdb_expr::spatial::{Classification, Predicate};
pub use access::SpatialIndex;
pub use lane::SpatialArtefacts;

#[cfg(test)]
mod tests;
