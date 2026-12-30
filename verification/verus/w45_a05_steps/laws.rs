//! Point membership and distance admission agree on the orientation of a spatial relation.

use crate::spatial_step::{relation_step, relation_tag_step};
use crate::spatial_w45_step::{SpatialRelation, allows_radius, needs_topology, topology};
use vstd::prelude::*;

verus! {

fn encoding_preserves_the_relation(relation: SpatialRelation) {
    let tag = relation_tag_step(relation);
    let decoded = relation_step(Some(tag));
    assert(decoded == Some(relation));
}

fn wire_tags_select_the_point_and_distance_checks(raw: Option<i32>) {
    let decoded = relation_step(raw);
    if let Some(relation) = decoded {
        let buffered = relation.accepts_distance(true);
        let point = relation.point_predicate();
        let tag = relation_tag_step(relation);
        assert(raw == Some(tag) || (raw is None && tag == 0));
        assert(buffered <==> (raw is None || raw == Some(0i32)));
        assert((point is None) <==> (buffered || raw == Some(2i32)));
    } else {
        assert(match raw { Some(tag) => tag < 0 || tag > 8, None => false });
    }
}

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
