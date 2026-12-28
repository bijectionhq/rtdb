//! Pure spatial scalar callables over `rtdb-geometry` (Pass I §3.2, M11).
//!
//! No external geometry dependency or host bridge exists anywhere in this module.

#[path = "spatial_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_w43_step;

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
pub use execution::GeometryInput;
#[cfg(feature = "eval")]
use execution::{
    eval_spatial_match, eval_spatial_distance, eval_st_topology, eval_st_contains, eval_st_intersects,
    eval_st_within, eval_st_distance, eval_st_dwithin, tagged, envelope, eval_st_unary, eval_st_measure,
    eval_st_geomfromwkb, eval_constructor, eval_ordinate, eval_bound, eval_num_geometries,
    eval_geometry_n, eval_npoints, eval_st_buffer, eval_st_boundary, eval_st_overlay,
};
#[cfg(feature = "eval")]
use rtdb_geometry::{centroid, measure::Measurement, operations::Overlay, predicates::TopologyPredicate, spatial_read::geometry_error, wkt};
#[cfg(feature = "eval")]
use rtdb_storage_encoding::value::Value;
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::{Kernel, RowFn};
use crate::volatility::Volatility;

fn definition(id: ScalarId, name: &'static str, params: Params, result: ScalarType, evaluate: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::named(name),
        body: Body::Compute(vec![ComputeOverload {
            params,
            result: if spatial_w43_step::intrinsically_nullable(id) {
                ResultRule::Fixed(LogicalType::Scalar(result).maybe())
            } else {
                ResultRule::FixedNullable(LogicalType::Scalar(result))
            },
            kernel: Kernel::Elementwise(evaluate),
            volatility: Volatility::Immutable,
        }]),
    }
}

pub fn defs() -> Vec<FunctionDef> {
    let spatial = |distance| Params::Optional {
        min: spatial_step::min_arguments(distance),
        max: spatial_step::max_arguments(distance),
        pattern: TypePattern::Any,
    };
    let unary = || Params::fixed([TypePattern::Binary]);
    let pair = || Params::fixed([TypePattern::Binary, TypePattern::Binary]);
    let topology = |id: ScalarId, evaluate: RowFn| definition(id, id.canonical_name(), pair(), ScalarType::Bool, evaluate);
    let overlay = |id: ScalarId, evaluate: RowFn| definition(id, id.canonical_name(), pair(), ScalarType::Binary, evaluate);
    vec![
        definition(ScalarId::SpatialMatch, "spatial_match", spatial(false), ScalarType::Bool, callback!(eval_spatial_match)),
        definition(ScalarId::SpatialDistance, "spatial_distance", spatial(true), ScalarType::F64, callback!(eval_spatial_distance)),
        topology(ScalarId::StContains, callback!(eval_st_contains)),
        topology(ScalarId::StIntersects, callback!(eval_st_intersects)),
        topology(ScalarId::StDisjoint, callback!(|a, c| eval_st_topology(a, c, TopologyPredicate::Disjoint))),
        topology(ScalarId::StWithin, callback!(eval_st_within)),
        topology(ScalarId::StCoveredBy, callback!(|a, c| eval_st_topology(a, c, TopologyPredicate::CoveredBy))),
        topology(ScalarId::StCovers, callback!(|a, c| eval_st_topology(a, c, TopologyPredicate::Covers))),
        topology(ScalarId::StTouches, callback!(|a, c| eval_st_topology(a, c, TopologyPredicate::Touches))),
        topology(ScalarId::StCrosses, callback!(|a, c| eval_st_topology(a, c, TopologyPredicate::Crosses))),
        topology(ScalarId::StOverlaps, callback!(|a, c| eval_st_topology(a, c, TopologyPredicate::Overlaps))),
        topology(ScalarId::StEquals, callback!(|a, c| eval_st_topology(a, c, TopologyPredicate::Equals))),
        definition(ScalarId::StDWithin, "st_dwithin", Params::fixed([TypePattern::Binary, TypePattern::Binary, TypePattern::Numeric]),
            ScalarType::Bool, callback!(eval_st_dwithin)),
        definition(ScalarId::StDistance, "st_distance", pair(), ScalarType::F64, callback!(eval_st_distance)),
        definition(ScalarId::StArea, "st_area", unary(), ScalarType::F64, callback!(|a, c| eval_st_measure(a, c, Measurement::Area))),
        definition(ScalarId::StLength, "st_length", unary(), ScalarType::F64, callback!(|a, c| eval_st_measure(a, c, Measurement::Length))),
        definition(ScalarId::StPerimeter, "st_perimeter", unary(), ScalarType::F64, callback!(|a, c| eval_st_measure(a, c, Measurement::Perimeter))),
        definition(ScalarId::StCentroid, "st_centroid", unary(), ScalarType::Binary,
            callback!(|a, c| eval_st_unary(a, c, |g, w| tagged(&centroid::centroid(g, w).map_err(geometry_error)?)))),
        definition(ScalarId::StEnvelope, "st_envelope", unary(), ScalarType::Binary,
            callback!(|a, c| eval_st_unary(a, c, |g, w| tagged(&envelope(g, w)?)))),
        definition(ScalarId::StBuffer, "st_buffer", Params::fixed([TypePattern::Binary, TypePattern::Numeric]),
            ScalarType::Binary, callback!(eval_st_buffer)),
        definition(ScalarId::StBoundary, "st_boundary", unary(), ScalarType::Binary, callback!(eval_st_boundary)),
        overlay(ScalarId::StIntersection, callback!(|a, c| eval_st_overlay(a, c, Overlay::Intersection))),
        overlay(ScalarId::StUnion, callback!(|a, c| eval_st_overlay(a, c, Overlay::Union))),
        overlay(ScalarId::StDifference, callback!(|a, c| eval_st_overlay(a, c, Overlay::Difference))),
        overlay(ScalarId::StSymDifference, callback!(|a, c| eval_st_overlay(a, c, Overlay::SymmetricDifference))),
        definition(ScalarId::StGeomFromWkb, "st_geomfromwkb", unary(), ScalarType::Binary, callback!(eval_st_geomfromwkb)),
        definition(ScalarId::StAsWkb, "st_aswkb", unary(), ScalarType::Binary,
            callback!(|a, c| eval_st_unary(a, c, |g, _| Ok(Value::Binary(g.wkb()))))),
        definition(ScalarId::StAsText, "st_astext", unary(), ScalarType::Utf8,
            callback!(|a, c| eval_st_unary(a, c, |g, w| wkt::encode_with_work(g, w).map(Value::Utf8).map_err(geometry_error)))),
        definition(ScalarId::StGeomFromText, "st_geomfromtext", Params::fixed([TypePattern::Text]), ScalarType::Binary,
            callback!(|a, c| eval_constructor(ScalarId::StGeomFromText, a, c))),
        definition(ScalarId::StAsGeoJson, "st_asgeojson", unary(), ScalarType::Utf8,
            callback!(|a, c| eval_st_unary(a, c, |g, w| {
                w.charge(g.wkb_len()).map_err(geometry_error)?;
                w.allocate(4 * g.wkb_len()).map_err(geometry_error)?;
                Ok(Value::Utf8(g.js_json()))
            }))),
        definition(ScalarId::StGeomFromGeoJson, "st_geomfromgeojson", Params::fixed([TypePattern::Text]), ScalarType::Binary,
            callback!(|a, c| eval_constructor(ScalarId::StGeomFromGeoJson, a, c))),
        definition(ScalarId::StMakePoint, "st_makepoint", Params::fixed([TypePattern::Numeric, TypePattern::Numeric]),
            ScalarType::Binary, callback!(|a, c| eval_constructor(ScalarId::StMakePoint, a, c))),
        definition(ScalarId::StMakeEnvelope, "st_makeenvelope", Params::Fixed(vec![TypePattern::Numeric; 4]),
            ScalarType::Binary, callback!(|a, c| eval_constructor(ScalarId::StMakeEnvelope, a, c))),
        definition(ScalarId::StX, "st_x", unary(), ScalarType::F64, callback!(|a, c| eval_ordinate(a, c, spatial_step::Axis::X))),
        definition(ScalarId::StY, "st_y", unary(), ScalarType::F64, callback!(|a, c| eval_ordinate(a, c, spatial_step::Axis::Y))),
        definition(ScalarId::StXMin, "st_xmin", unary(), ScalarType::F64, callback!(|a, c| eval_bound(a, c, spatial_step::Bound::West))),
        definition(ScalarId::StYMin, "st_ymin", unary(), ScalarType::F64, callback!(|a, c| eval_bound(a, c, spatial_step::Bound::South))),
        definition(ScalarId::StXMax, "st_xmax", unary(), ScalarType::F64, callback!(|a, c| eval_bound(a, c, spatial_step::Bound::East))),
        definition(ScalarId::StYMax, "st_ymax", unary(), ScalarType::F64, callback!(|a, c| eval_bound(a, c, spatial_step::Bound::North))),
        definition(ScalarId::StNumGeometries, "st_numgeometries", unary(), ScalarType::I64, callback!(eval_num_geometries)),
        definition(ScalarId::StGeometryN, "st_geometryn", Params::fixed([TypePattern::Binary, TypePattern::Int]),
            ScalarType::Binary, callback!(eval_geometry_n)),
        definition(ScalarId::StNPoints, "st_npoints", unary(), ScalarType::I64, callback!(eval_npoints)),
        definition(ScalarId::StIsEmpty, "st_isempty", unary(), ScalarType::Bool,
            callback!(|a, c| eval_st_unary(a, c, |g, _| Ok(Value::Bool(g.is_empty()))))),
        definition(ScalarId::StGeometryType, "st_geometrytype", unary(), ScalarType::Utf8,
            callback!(|a, c| eval_st_unary(a, c, |g, _| Ok(Value::Utf8(format!("ST_{}", g.kind.name())))))),
    ]
}

#[cfg(all(test, feature = "eval"))]
mod construction_tests {
    use super::execution::tests::call;
    use rtdb_geometry::spatial_read::invalid;
    use super::Value;

    fn point(x: f64, y: f64) -> Value {
        call("st_makepoint", &[Value::F64(x), Value::F64(y)]).unwrap()
    }

    fn wkt(text: &str) -> Value {
        call("st_geomfromtext", &[Value::Utf8(text.into())]).unwrap()
    }

    #[test]
    fn buffer_uses_metres_preserves_zero_and_refuses_invalid_radii() {
        let p = point(10., 20.);
        let buffer = |distance| call("st_buffer", &[p.clone(), distance]);
        assert_eq!(buffer(Value::I64(0)).unwrap(), p);
        assert_eq!(buffer(Value::Null).unwrap(), Value::Null);
        assert_eq!(call("st_buffer", &[Value::Null, Value::I64(-1)]).unwrap(), Value::Null);
        for distance in [-1., f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(buffer(Value::F64(distance)).unwrap_err().code, invalid("distance").code);
        }
        let empty = wkt("LINESTRING EMPTY");
        assert_eq!(call("st_buffer", &[empty.clone(), Value::I64(5)]).unwrap(), empty);
        let disk = buffer(Value::I64(1000)).unwrap();
        assert_eq!(call("st_geometrytype", &[disk.clone()]).unwrap(), Value::Utf8("ST_Polygon".into()));
        for (x, covered) in [(10., true), (10.009, true), (10.011, false)] {
            assert_eq!(call("st_covers", &[disk.clone(), point(x, 20.)]).unwrap(), Value::Bool(covered));
        }
        assert!(call("st_buffer", &[Value::Binary(vec![0]), Value::I64(1)]).is_err());
    }

    #[test]
    fn union_dissolves_overlapping_squares() {
        let a = wkt("POLYGON((0 0,2 0,2 2,0 2,0 0))");
        let b = wkt("POLYGON((1 1,3 1,3 3,1 3,1 1))");
        let area = |g| {
            let Value::F64(metres) = call("st_area", &[g]).unwrap() else { panic!() };
            metres
        };
        let pair = [a.clone(), b.clone()];
        let union = call("st_union", &pair).unwrap();
        assert_eq!(call("st_geometrytype", &[union.clone()]).unwrap(), Value::Utf8("ST_Polygon".into()));
        let overlap = area(call("st_intersection", &pair).unwrap());
        assert!(overlap > 0.);
        let expected = area(a) + area(b) - overlap;
        assert!((area(union) - expected).abs() < expected * 1e-8);
    }

    #[test]
    fn overlays_keep_the_correct_members_and_propagate_null_before_decoding() {
        let a = wkt("MULTIPOINT((179 0),(180 0))");
        let b = wkt("MULTIPOINT((180 0),(-179 0))");
        let bad = Value::Binary(vec![0]);
        for (name, expected) in [
            ("st_intersection", [false, true, false]),
            ("st_union", [true, true, true]),
            ("st_difference", [true, false, false]),
            ("st_symdifference", [true, false, true]),
        ] {
            let result = call(name, &[a.clone(), b.clone()]).unwrap();
            for (x, covered) in [179., 180., -179.].into_iter().zip(expected) {
                assert_eq!(call("st_intersects", &[result.clone(), point(x, 0.)]).unwrap(), Value::Bool(covered), "{name}");
            }
            assert_eq!(call(name, &[bad.clone(), Value::Null]).unwrap(), Value::Null);
            assert_eq!(call(name, &[Value::Null, bad.clone()]).unwrap(), Value::Null);
            assert!(call(name, &[a.clone(), bad.clone()]).is_err());
            let empty = call(name, &[wkt("POINT EMPTY"), wkt("POLYGON EMPTY")]).unwrap();
            assert_eq!(call("st_isempty", &[empty]).unwrap(), Value::Bool(true));
        }
        let line = wkt("LINESTRING(179 0,-179 0)");
        let crossing = call("st_intersection", &[line, wkt("LINESTRING(180 -1,180 1)")]).unwrap();
        assert_eq!(call("st_equals", &[crossing, point(180., 0.)]).unwrap(), Value::Bool(true));
        let difference = call("st_symdifference", &[a.clone(), a]).unwrap();
        assert_eq!(call("st_isempty", &[difference]).unwrap(), Value::Bool(true));
    }

    #[test]
    fn geometry_bounds_part_counts_indexing_and_vertex_counts() {
        let p = point(-12.5, 34.25);
        assert_eq!(call("st_xmin", std::slice::from_ref(&p)).unwrap(), Value::F64(-12.5));
        assert_eq!(call("st_ymin", std::slice::from_ref(&p)).unwrap(), Value::F64(34.25));
        assert_eq!(call("st_xmax", std::slice::from_ref(&p)).unwrap(), Value::F64(-12.5));
        assert_eq!(call("st_ymax", std::slice::from_ref(&p)).unwrap(), Value::F64(34.25));
        assert_eq!(call("st_numgeometries", std::slice::from_ref(&p)).unwrap(), Value::I64(1));
        assert_eq!(call("st_npoints", std::slice::from_ref(&p)).unwrap(), Value::I64(1));
        assert_eq!(call("st_geometryn", &[p.clone(), Value::I64(1)]).unwrap(), p);
        assert_eq!(call("st_geometryn", &[p.clone(), Value::I64(0)]).unwrap(), Value::Null);
        assert_eq!(call("st_geometryn", &[p.clone(), Value::I64(2)]).unwrap(), Value::Null);
        assert_eq!(call("st_geometryn", &[p.clone(), Value::I64(-1)]).unwrap(), Value::Null);
        assert_eq!(call("st_geometryn", &[p.clone(), Value::Null]).unwrap(), Value::Null);
        assert_eq!(call("st_geometryn", &[Value::Null, Value::I64(1)]).unwrap(), Value::Null);
        assert_eq!(call("st_geometryn", &[Value::Binary(vec![0]), Value::Null]).unwrap(), Value::Null);
        assert!(call("st_geometryn", &[Value::Binary(vec![0]), Value::I64(0)]).is_err());

        // Antimeridian span preserves directed west and east bounds.
        let seam = wkt("MULTIPOINT((170 10),(-170 20))");
        assert_eq!(call("st_xmin", std::slice::from_ref(&seam)).unwrap(), Value::F64(170.));
        assert_eq!(call("st_ymin", std::slice::from_ref(&seam)).unwrap(), Value::F64(10.));
        assert_eq!(call("st_xmax", std::slice::from_ref(&seam)).unwrap(), Value::F64(-170.));
        assert_eq!(call("st_ymax", std::slice::from_ref(&seam)).unwrap(), Value::F64(20.));
        assert_eq!(call("st_numgeometries", std::slice::from_ref(&seam)).unwrap(), Value::I64(2));
        assert_eq!(call("st_npoints", std::slice::from_ref(&seam)).unwrap(), Value::I64(2));
        assert_eq!(call("st_geometryn", &[seam.clone(), Value::I64(1)]).unwrap(), point(170., 10.));
        assert_eq!(call("st_geometryn", &[seam.clone(), Value::I64(2)]).unwrap(), point(-170., 20.));
        assert_eq!(call("st_geometryn", &[seam, Value::I64(3)]).unwrap(), Value::Null);

        // MultiLineString, MultiPolygon with hole, and nested GeometryCollection.
        let mls = wkt("MULTILINESTRING((0 0,1 0,1 1),(2 0,3 0))");
        assert_eq!(call("st_numgeometries", std::slice::from_ref(&mls)).unwrap(), Value::I64(2));
        assert_eq!(call("st_npoints", std::slice::from_ref(&mls)).unwrap(), Value::I64(5));
        assert_eq!(call("st_geometryn", &[mls, Value::I64(2)]).unwrap(), wkt("LINESTRING(2 0,3 0)"));

        let mp = wkt("MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,2 1,1 1)),((10 0,11 0,11 1,10 1,10 0)))");
        assert_eq!(call("st_numgeometries", std::slice::from_ref(&mp)).unwrap(), Value::I64(2));
        assert_eq!(call("st_npoints", std::slice::from_ref(&mp)).unwrap(), Value::I64(15));
        assert_eq!(call("st_geometryn", &[mp, Value::I64(2)]).unwrap(), wkt("POLYGON((10 0,11 0,11 1,10 1,10 0))"));

        let gc = wkt("GEOMETRYCOLLECTION(POINT(1 2),MULTIPOINT((3 4),(5 6)),POINT EMPTY)");
        assert_eq!(call("st_numgeometries", std::slice::from_ref(&gc)).unwrap(), Value::I64(3));
        assert_eq!(call("st_npoints", std::slice::from_ref(&gc)).unwrap(), Value::I64(3));
        assert_eq!(call("st_geometryn", &[gc.clone(), Value::I64(2)]).unwrap(), wkt("MULTIPOINT((3 4),(5 6))"));
        assert_eq!(call("st_geometryn", &[gc, Value::I64(3)]).unwrap(), wkt("POINT EMPTY"));

        // Empties and NULLs.
        for empty_wkt in ["POINT EMPTY", "LINESTRING EMPTY", "POLYGON EMPTY", "MULTIPOINT EMPTY", "GEOMETRYCOLLECTION EMPTY"] {
            let empty = wkt(empty_wkt);
            for name in ["st_xmin", "st_ymin", "st_xmax", "st_ymax"] {
                assert_eq!(call(name, std::slice::from_ref(&empty)).unwrap(), Value::Null, "{name} {empty_wkt}");
            }
            assert_eq!(call("st_numgeometries", std::slice::from_ref(&empty)).unwrap(), Value::I64(0), "{empty_wkt}");
            assert_eq!(call("st_npoints", std::slice::from_ref(&empty)).unwrap(), Value::I64(0), "{empty_wkt}");
            assert_eq!(call("st_geometryn", &[empty, Value::I64(1)]).unwrap(), Value::Null, "{empty_wkt}");
        }
        let empty_member_gc = wkt("GEOMETRYCOLLECTION(POINT EMPTY)");
        assert_eq!(call("st_xmin", std::slice::from_ref(&empty_member_gc)).unwrap(), Value::Null);
        assert_eq!(call("st_numgeometries", std::slice::from_ref(&empty_member_gc)).unwrap(), Value::I64(1));
        assert_eq!(call("st_npoints", std::slice::from_ref(&empty_member_gc)).unwrap(), Value::I64(0));
        assert_eq!(call("st_geometryn", &[empty_member_gc, Value::I64(1)]).unwrap(), wkt("POINT EMPTY"));
        for name in ["st_xmin", "st_ymin", "st_xmax", "st_ymax", "st_numgeometries", "st_npoints"] {
            assert_eq!(call(name, &[Value::Null]).unwrap(), Value::Null, "{name}");
        }
    }

    #[test]
    fn boundary_extracts_topological_boundaries_and_propagates_null() {
        assert_eq!(call("st_boundary", &[Value::Null]).unwrap(), Value::Null);
        assert!(call("st_boundary", &[Value::Binary(vec![0])]).is_err());

        let poly = wkt("POLYGON((0 0,2 0,2 2,0 2,0 0))");
        let poly_boundary = call("st_boundary", std::slice::from_ref(&poly)).unwrap();
        assert_eq!(call("st_geometrytype", std::slice::from_ref(&poly_boundary)).unwrap(), Value::Utf8("ST_LineString".into()));
        let Value::F64(perim) = call("st_perimeter", &[poly]).unwrap() else { panic!() };
        let Value::F64(len) = call("st_length", &[poly_boundary]).unwrap() else { panic!() };
        assert!((perim - len).abs() < 1e-6);

        let open_line = wkt("LINESTRING(0 0,1 0,1 1)");
        let line_boundary = call("st_boundary", &[open_line]).unwrap();
        assert_eq!(call("st_equals", &[line_boundary, wkt("MULTIPOINT((0 0),(1 1))")]).unwrap(), Value::Bool(true));

        for closed_or_point in ["LINESTRING(0 0,1 0,1 1,0 0)", "POINT(1 2)", "POLYGON EMPTY"] {
            let b = call("st_boundary", &[wkt(closed_or_point)]).unwrap();
            assert_eq!(call("st_isempty", &[b]).unwrap(), Value::Bool(true), "{closed_or_point}");
        }
        assert!(call("st_boundary", &[wkt("GEOMETRYCOLLECTION(POINT(0 0),LINESTRING(0 0,1 0))")]).is_err());
    }
}

#[cfg(all(test, feature = "eval"))]
mod aggregate_tests {
    use super::execution::tests::call;
    use crate::aggregate::SpatialAggregate::{self, Collect, Extent, Union};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_geometry::LARGE;
    use super::Value;
    use rtdb_value::error::Result;

    fn geometry(wkt: &str) -> Value {
        call("st_geomfromtext", &[Value::Utf8(wkt.into())]).unwrap()
    }

    fn reduce(operation: SpatialAggregate, inputs: &[Value]) -> Result<Value> {
        operation.reduce(inputs.iter().map(|value| Ok(std::borrow::Cow::Borrowed(value))), &MemoryBudget::new(32 << 20))
    }

    #[test]
    fn spatial_aggregates_distinguish_absence_and_typed_empty_members() {
        for operation in [Extent, Collect, Union] {
            assert_eq!(reduce(operation, &[]).unwrap(), Value::Null);
            assert_eq!(reduce(operation, &[Value::Null, Value::Undefined]).unwrap(), Value::Null);
            assert!(reduce(operation, &[Value::Binary(vec![0])]).is_err());
            assert!(reduce(operation, &[Value::I64(0)]).is_err());
        }
        let empty = [geometry("POINT EMPTY"), Value::Null, geometry("LINESTRING EMPTY")];
        assert_eq!(reduce(Extent, &empty).unwrap(), geometry("POLYGON EMPTY"));
        assert_eq!(reduce(Collect, &empty).unwrap(), geometry("GEOMETRYCOLLECTION(POINT EMPTY,LINESTRING EMPTY)"));
        assert_eq!(reduce(Union, &empty).unwrap(), geometry("GEOMETRYCOLLECTION EMPTY"));
        let point = geometry("POINT(3 4)");
        let rows = [point.clone(), Value::Null, geometry("GEOMETRYCOLLECTION(POINT EMPTY)"), point];
        assert_eq!(reduce(Collect, &rows).unwrap(),
            geometry("GEOMETRYCOLLECTION(POINT(3 4),GEOMETRYCOLLECTION(POINT EMPTY),POINT(3 4))"));
        assert!(reduce(Collect, &vec![geometry("POINT EMPTY"); LARGE.ring_coordinates + 1]).is_err());
    }

    #[test]
    fn extent_uses_all_original_spans_samples_and_poles() {
        for members in [
            ["POINT(179 30)", "POINT(-179 30)", "POINT(180 30)"],
            ["LINESTRING(-50 60,50 60)", "POINT(0 61)", "POINT EMPTY"],
            ["POLYGON((-180 80,-90 80,0 80,90 80,-180 80))", "POINT(0 70)", "POINT(40 75)"],
            ["POINT(0 0)", "POINT(150 0)", "POINT(-100 0)"],
        ] {
            let inputs = members.map(geometry);
            let expected = call("st_envelope", &[geometry(&format!("GEOMETRYCOLLECTION({})", members.join(",")))]).unwrap();
            assert_eq!(reduce(Extent, &inputs).unwrap(), expected);
            assert_eq!(reduce(Extent, &[inputs[2].clone(), inputs[1].clone(), inputs[0].clone()]).unwrap(), expected);
        }
        let seam = [geometry("POINT(179 0)"), Value::Null, geometry("POINT(-179 0)")];
        assert_eq!(reduce(Extent, &seam).unwrap(), geometry("LINESTRING(179 0,-179 0)"));
    }

    #[test]
    fn extent_preserves_duplicate_envelope_bands_and_streams_large_point_groups() {
        let band = call("st_makeenvelope", &[-180., 10., 180., 20.].map(Value::F64)).unwrap();
        let cap = call("st_makeenvelope", &[-180., 80., 180., 90.].map(Value::F64)).unwrap();
        let empty = geometry("POINT EMPTY");
        for shape in [&band, &cap] {
            assert_eq!(reduce(Extent, &[shape.clone()]).unwrap(), *shape);
            assert_eq!(reduce(Extent, &[shape.clone(), shape.clone()]).unwrap(), *shape);
            assert_eq!(reduce(Extent, &[empty.clone(), shape.clone(), Value::Null, shape.clone()]).unwrap(), *shape);
        }
        // Stream 50,000 points across a group without exceeding the 8 MiB scratch lease.
        let count = 50_000usize;
        let rows = (0..count).map(|i| {
            let x = -50.0 + (i as f64) * 0.002;
            let y = -10.0 + ((i % 200) as f64) * 0.1;
            super::GeometryInput::Point([x, y]).encode(&mut rtdb_geometry::GeometryWork::default()).map(Value::Binary)
        });
        let result = Extent.reduce(rows, &MemoryBudget::new(32 << 20)).unwrap();
        assert_eq!(call("st_geometrytype", std::slice::from_ref(&result)).unwrap(), Value::Utf8("ST_Polygon".into()));
        let first = call("st_makepoint", &[Value::F64(-50.0), Value::F64(-10.0)]).unwrap();
        let last = call("st_makepoint", &[Value::F64(-50.0 + ((count - 1) as f64) * 0.002), Value::F64(9.9)]).unwrap();
        assert_eq!(call("st_covers", &[result.clone(), first]).unwrap(), Value::Bool(true));
        assert_eq!(call("st_covers", &[result, last]).unwrap(), Value::Bool(true));

        // Constant non-equatorial latitude past LARGE.coordinates drops samples cleanly
        // and falls back directly to the padded envelope area under WORK_BYTES.
        let parallel_count = 50_000usize;
        let west = -50.0_f64;
        let step = 0.002_f64;
        let east = west + ((parallel_count - 1) as f64) * step;
        let parallel_rows = (0..parallel_count).map(|i| {
            let x = west + (i as f64) * step;
            super::GeometryInput::Point([x, 30.0])
                .encode(&mut rtdb_geometry::GeometryWork::default())
                .map(Value::Binary)
        });
        let parallel = Extent.reduce(parallel_rows, &MemoryBudget::new(32 << 20)).unwrap();
        let expected_area = call(
            "st_makeenvelope",
            &[west, 30.0 - 1e-12, east, 30.0 + 1e-12].map(Value::F64),
        )
        .unwrap();
        assert_eq!(parallel, expected_area);

        // Exactly LARGE.coordinates unique constant-latitude points followed by 5,000 duplicates
        // amortizes sample compaction and completes well within WORK_STEPS = 10_000_000.
        let unique = LARGE.coordinates;
        let duplicates = 5_000usize;
        let dup_east = west + ((unique - 1) as f64) * step;
        let amortized_rows = (0..unique + duplicates).map(|i| {
            let x = west + ((i % unique) as f64) * step;
            super::GeometryInput::Point([x, 30.0])
                .encode(&mut rtdb_geometry::GeometryWork::default())
                .map(Value::Binary)
        });
        let amortized = Extent.reduce(amortized_rows, &MemoryBudget::new(32 << 20)).unwrap();
        let expected_amortized = call(
            "st_makeenvelope",
            &[west, 30.0 - 1e-12, dup_east, 30.0 + 1e-12].map(Value::F64),
        )
        .unwrap();
        assert_eq!(amortized, expected_amortized);
    }

    #[test]
    fn union_aggregate_dissolves_overlapping_polygons_and_collections() {
        let a = geometry("POLYGON((0 0,2 0,2 2,0 2,0 0))");
        let b = geometry("POLYGON((1 1,3 1,3 3,1 3,1 1))");
        let c = geometry("POLYGON((2 0,4 0,4 2,2 2,2 0))");
        let single = reduce(Union, &[Value::Null, a.clone(), geometry("POINT EMPTY")]).unwrap();
        assert_eq!(single, a);
        let pair = reduce(Union, &[a.clone(), Value::Null, b.clone()]).unwrap();
        let scalar = call("st_union", &[a.clone(), b.clone()]).unwrap();
        assert_eq!(call("st_geometrytype", std::slice::from_ref(&pair)).unwrap(), Value::Utf8("ST_Polygon".into()));
        assert_eq!(call("st_equals", &[pair.clone(), scalar]).unwrap(), Value::Bool(true));
        let triple = reduce(Union, &[a.clone(), b.clone(), c.clone()]).unwrap();
        let expected = call("st_union", &[pair, c]).unwrap();
        assert_eq!(call("st_equals", &[triple, expected]).unwrap(), Value::Bool(true));
        let nested = geometry("GEOMETRYCOLLECTION(POLYGON((0 0,2 0,2 2,0 2,0 0)),POLYGON((1 1,3 1,3 3,1 3,1 1)))");
        let dissolved = reduce(Union, &[nested]).unwrap();
        assert_eq!(call("st_geometrytype", std::slice::from_ref(&dissolved)).unwrap(), Value::Utf8("ST_Polygon".into()));
        assert_eq!(call("st_equals", &[dissolved, call("st_union", &[a, b]).unwrap()]).unwrap(), Value::Bool(true));
        let dup_point = geometry("POINT(5 6)");
        assert_eq!(reduce(Union, &[dup_point.clone(), dup_point.clone()]).unwrap(), dup_point);
        // Single-row ST_Union deduplicates MultiPoint and nodes crossing MultiLineString.
        let dup_multi = geometry("MULTIPOINT((5 6),(5 6))");
        assert_eq!(reduce(Union, &[dup_multi]).unwrap(), dup_point);
        let crossing = geometry("MULTILINESTRING((0 0,2 0),(1 -1,1 1))");
        let noded = reduce(Union, &[crossing]).unwrap();
        let scalar_lines = call("st_union", &[geometry("LINESTRING(0 0,2 0)"), geometry("LINESTRING(1 -1,1 1)")]).unwrap();
        assert_eq!(call("st_equals", &[noded.clone(), scalar_lines.clone()]).unwrap(), Value::Bool(true));
        assert_eq!(noded, scalar_lines);

        let overlapping_mls = geometry("MULTILINESTRING((0 0,2 0),(1 0,3 0))");
        let merged_mls = reduce(Union, &[overlapping_mls.clone()]).unwrap();
        let empty = geometry("GEOMETRYCOLLECTION EMPTY");
        assert_eq!(merged_mls, call("st_union", &[overlapping_mls, empty.clone()]).unwrap());
        assert_eq!(call("st_geometrytype", std::slice::from_ref(&merged_mls)).unwrap(), Value::Utf8("ST_LineString".into()));
        assert_eq!(call("st_npoints", &[merged_mls]).unwrap(), Value::I64(3));

        // Single-row ST_Union also normalizes fold-back/self-crossing LineStrings and 1-member MultiPolygons.
        let fold_back = geometry("LINESTRING(0 0,2 0,1 0)");
        let folded = reduce(Union, &[fold_back.clone()]).unwrap();
        let expected_fold = call("st_union", &[fold_back, empty.clone()]).unwrap();
        assert_eq!(folded, expected_fold);
        assert_eq!(call("st_equals", &[folded.clone(), geometry("LINESTRING(0 0,2 0)")]).unwrap(), Value::Bool(true));
        assert_eq!(call("st_npoints", &[folded]).unwrap(), Value::I64(2));

        let self_crossing = geometry("LINESTRING(0 0,2 2,0 2,2 0)");
        let noded_single = reduce(Union, &[self_crossing.clone()]).unwrap();
        let expected_cross = call("st_union", &[self_crossing, empty.clone()]).unwrap();
        assert_eq!(noded_single, expected_cross);
        assert_eq!(call("st_equals", &[noded_single, expected_cross]).unwrap(), Value::Bool(true));

        let single_mp = geometry("MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)))");
        let canonical_poly = reduce(Union, &[single_mp.clone()]).unwrap();
        let expected_poly = call("st_union", &[single_mp, empty]).unwrap();
        assert_eq!(canonical_poly, expected_poly);
        assert_eq!(call("st_geometrytype", &[canonical_poly]).unwrap(), Value::Utf8("ST_Polygon".into()));
    }
}
