//! Point membership and distance admission agree on the orientation of a spatial relation.

use crate::spatial_w45_step::{SpatialRelation, allows_radius, needs_topology, topology};
use vstd::prelude::*;

verus! {

proof fn a_buffered_relation_tests_intersection(relation: SpatialRelation)
    requires allows_radius(relation, true),
    ensures
        topology(relation) is Intersects,
        !needs_topology(relation),
{
}

proof fn only_covered_by_shares_the_unbuffered_shortcut(relation: SpatialRelation)
    requires !needs_topology(relation), !allows_radius(relation, true),
    ensures
        relation is CoveredBy,
        topology(relation) is CoveredBy,
        allows_radius(relation, false),
{
    match relation {
        SpatialRelation::Intersects => {},
        SpatialRelation::Within => {},
        SpatialRelation::CoveredBy => {},
        SpatialRelation::Contains => {},
        SpatialRelation::Covers => {},
        SpatialRelation::Touches => {},
        SpatialRelation::Crosses => {},
        SpatialRelation::Overlaps => {},
        SpatialRelation::Equals => {},
    }
}

}
