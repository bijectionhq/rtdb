use super::*;

fn work() -> GeometryWork {
    GeometryWork::default()
}

/// A deterministic generator for reproducible random positions.
struct Random(u64);

impl Random {
    fn next(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 11) as f64) / ((1_u64 << 53) as f64)
    }

    fn position(&mut self) -> Pos {
        [self.next() * 360.0 - 180.0, self.next() * 180.0 - 90.0]
    }
}

fn exact_det(a: Vector, b: Vector, c: Vector) -> i8 {
    let [a, b, c]: [Exact; 3] = exact_vectors(&[a, b, c], &mut work())
        .unwrap()
        .try_into()
        .unwrap_or_else(|_| unreachable!());
    signum(&exact_dot(&a, &exact_cross(&b, &c)))
}

#[test]
fn directions_keep_meridians_the_equator_poles_and_the_seam_exact() {
    assert_eq!(direction([0.0, 90.0]), [0.0, 0.0, 1.0]);
    assert_eq!(direction([123.0, -90.0]), [0.0, 0.0, -1.0]);
    assert_eq!(direction([180.0, 0.0]), direction([-180.0, 0.0]));
    assert_eq!(direction([37.0, 0.0])[2], 0.0);
    let meridian = [
        direction([12.5, -40.0]),
        direction([12.5, 3.0]),
        direction([12.5, 71.0]),
    ];
    assert_eq!(&meridian[0][..2], &meridian[1][..2]);
    let mut w = work();
    // Exactly coplanar: three points on one meridian, three on the equator.
    assert_eq!(
        exact_sign(meridian[0], meridian[1], meridian[2], &mut w).unwrap(),
        0
    );
    let equator = [
        direction([-10.0, 0.0]),
        direction([20.0, 0.0]),
        direction([95.0, 0.0]),
    ];
    assert_eq!(
        exact_sign(equator[0], equator[1], equator[2], &mut w).unwrap(),
        0
    );
    // Reduced latitude: tan β = (1 − f) tan φ.
    let v = direction([0.0, 45.0]);
    assert!((v[2] - F1).abs() < 1e-15);
}

#[test]
fn rounding_distinguishes_short_arcs_from_nearly_antipodal_ones() {
    use std::f64::consts::PI;

    assert_eq!(plane_rounding(EAST, EAST), 0.0);
    assert_eq!(plane_rounding(EAST, [-1.0, 0.0, 0.0]), 180.0);
    assert_eq!(plane_rounding(EAST, [-1.0, f64::EPSILON, 0.0]), 180.0);
    assert!(plane_rounding(EAST, [1.0, f64::EPSILON, 0.0]) < f64::EPSILON);
    for omega in [f64::EPSILON, PI.next_down(), PI, PI.next_up()] {
        assert_eq!(nearest_rounding(omega), PI);
    }
    for latitude in [0.0, 10.0] {
        let a = direction([0.0, latitude]);
        let b = direction([179.999_999_999_999_9, -latitude]);
        assert!((40.0..=180.0).contains(&plane_rounding(a, b)));
        assert!((0.5..=PI).contains(&nearest_rounding(angle(a, b))));
        let [west, south, east, north] = arc_box(true, a, b);
        assert!(west <= 0.0 && east >= 179.999_999_999_999_9);
        assert!(south <= -40.0 && north >= 40.0);
    }
    let omega = 150.0_f64.to_radians();
    assert!(nearest_rounding(omega) >= 15.0 * f64::EPSILON);
}

#[test]
fn a_nearly_antipodal_arc_follows_the_plane_of_the_original_directions() {
    for [p, q] in [
        [[0.0, 10.0], [179.999_999_999_999_9, -9.999_999_999_999_9]],
        [[-32.5, 47.0], [147.499_999_999_999_9, -47.000_000_000_000_1]],
    ] {
        let [a, b] = [p, q].map(direction);
        let [x, y]: [Exact; 2] = exact_vectors(&[a, b], &mut work()).unwrap().try_into().unwrap();
        let normal = unit(approx_of_exact(&exact_cross(&x, &y)));
        let bounds = arc_box(true, a, b);
        for t in [0.125, 0.25, 0.5, 0.75, 0.875] {
            let point = interpolate(a, b, t);
            assert!(dot(point, normal).abs() < 1e-14);
            assert!((angle(a, point) - t * angle(a, b)).abs() < 1e-14);
            let (distance, along) = nearest_on_arc(point, a, b);
            assert!(distance < 1e-14 && (along - t).abs() < 1e-14);
            let latitude = position(point)[1];
            assert!(bounds[1] <= latitude && latitude <= bounds[3]);
        }
    }
}

#[test]
fn the_box_of_a_short_arc_holds_its_middle() {
    for micros in 1..2_000 {
        let (a, b) = (
            direction([140.208_270_062_765_8, 61.996_176_330_088_28]),
            direction([140.208_270_062_765_8 + f64::from(micros) * 1e-6, 61.996_176_330_088_28]),
        );
        let middle = position([a[0] + b[0], a[1] + b[1], a[2] + b[2]]);
        assert!(arc_box(true, a, b)[3] >= middle[1], "{micros}");
    }
}

/// The second line starts just under the first one's highest point and leaves it northward.
#[test]
fn lines_that_cross_under_the_highest_point_of_a_short_arc_intersect() {
    use crate::predicates::TopologyPredicate as Predicate;
    let pairs = [
        ([[46.348349540071524, 51.536061632846135], [46.349249474763226, 51.536061633057]],
         [[46.348799507417375, 51.5360616337984], [46.34881054344165, 51.54606163284613]]),
        ([[130.06187800075384, 54.00218430486646], [130.0623962593896, 54.002184304958895]],
         [[130.0621371300717, 54.00218430518332], [130.0621630853149, 54.01218430486646]]),
        ([[-131.15377949727207, 44.81715606938348], [-131.1532430957175, 44.81715606946182]],
         [[-131.1535112964948, 44.817156069729705], [-131.15350167372313, 44.82715606938348]]),
        ([[-115.03663312228022, 33.36662338793465], [-115.03614475068473, 33.366623388002246]],
         [[-115.03638893648248, 33.36662338820381], [-115.03638952132542, 33.37662338793465]]),
    ];
    for (first, second) in pairs {
        let [a, b, c, d] = [first[0], first[1], second[0], second[1]].map(direction);
        assert!(crossing_sign(a, b, c, d, &mut work()).unwrap() > 0, "{first:?}");
        let line = |points: [Pos; 2]| {
            crate::Geometry::new(crate::Kind::LineString, crate::Coords::Points(points.to_vec()), crate::GeometrySpace::wgs84_xy())
        };
        assert!(crate::boxes_meet(&arc_box(true, a, b), &arc_box(true, c, d)), "{first:?}");
        for (predicate, held) in [
            (Predicate::Intersects, true), (Predicate::Crosses, true), (Predicate::Disjoint, false),
            (Predicate::Covers, false), (Predicate::Touches, false),
        ] {
            let answer = crate::predicates::topology(&line(first), &line(second), predicate, &mut work()).unwrap();
            assert_eq!(answer, held, "{first:?} {predicate:?}");
        }
        assert_eq!(crate::predicates::distance(&line(first), &line(second), &mut work()).unwrap(), 0.0, "{first:?}");
    }
}

#[test]
fn arc_bounds_preserve_tiny_westward_longitude_differences() {
    // This difference disappears when added to 540 degrees.
    let (a, b) = ([-90.0, -70.0], [-90.00000000000001, -69.0]);
    for (p, q) in [(a, b), (b, a)] {
        let [west, south, east, north] = arc_bounds(p, q);
        assert_eq!((west, east), (b[0], a[0]));
        assert!(south <= a[1] && north >= b[1]);
    }
    for (p, q) in [([179.0, 0.0], [-179.0, 0.0]), ([-179.0, 0.0], [179.0, 0.0])] {
        assert_eq!(arc_bounds(p, q), [179.0, 0.0, 181.0, 0.0]);
    }
}

#[test]
fn positions_round_trip_through_directions() {
    let mut random = Random(7);
    for _ in 0..1000 {
        let p = random.position();
        let q = position(direction(p));
        assert!((q[1] - p[1]).abs() < 1e-12, "{p:?} {q:?}");
        let turn = (q[0] - p[0] + 540.0).rem_euclid(360.0) - 180.0;
        assert!(turn.abs() < 1e-12 || p[1].abs() > 89.9999, "{p:?} {q:?}");
    }
    assert_eq!(position([0.0, 0.0, 2.0]), [0.0, 90.0]);
}

#[test]
fn orientation_is_counterclockwise_with_the_interior_on_the_left() {
    let mut w = work();
    let a = direction([0.0, 0.0]);
    let b = direction([1.0, 0.0]);
    assert_eq!(sign(a, b, direction([0.5, 1.0]), &mut w).unwrap(), 1);
    assert_eq!(sign(a, b, direction([0.5, -1.0]), &mut w).unwrap(), -1);
    assert_eq!(sign(a, a, b, &mut w).unwrap(), 0);
}

#[test]
fn the_binary64_filter_agrees_with_exact_arithmetic() {
    let mut random = Random(11);
    let mut w = work();
    let mut decided = 0;
    for _ in 0..2000 {
        let a = direction(random.position());
        let b = direction(random.position());
        // Near-degenerate: c lies within rounding of the plane through a, b.
        let c = if random.next() < 0.5 {
            direction(random.position())
        } else {
            let t = random.next();
            let mid = [
                a[0] * t + b[0] * (1.0 - t),
                a[1] * t + b[1] * (1.0 - t),
                a[2] * t + b[2] * (1.0 - t),
            ];
            direction(position(mid))
        };
        let fast = triage(a, b, c, 8.0);
        let exact = exact_det(a, b, c);
        if fast != 0 {
            decided += 1;
            assert_eq!(fast, exact, "{a:?} {b:?} {c:?}");
        }
        assert_eq!(exact_sign(a, b, c, &mut w).unwrap(), exact);
        if exact != 0 {
            assert_eq!(sign(a, b, c, &mut w).unwrap(), exact);
        }
    }
    assert!(decided > 1000, "the filter decides most cases ({decided})");
}

/// Coplanar triples get a non-zero sign that flips with every transposition,
/// and the perturbed orientations satisfy the Grassmann–Plücker relation
/// [abc][ade] − [abd][ace] + [abe][acd] = 0 that real vectors obey.
#[test]
fn symbolic_perturbation_is_antisymmetric_and_realisable() {
    let mut w = work();
    let degenerate_sets: [[Pos; 5]; 4] = [
        [
            [-10.0, 0.0],
            [20.0, 0.0],
            [95.0, 0.0],
            [-120.0, 0.0],
            [170.0, 0.0],
        ],
        [
            [12.5, -40.0],
            [12.5, 3.0],
            [12.5, 71.0],
            [12.5, -89.0],
            [-167.5, 10.0],
        ],
        [
            [0.0, 0.0],
            [0.0, 30.0],
            [90.0, 0.0],
            [0.0, 90.0],
            [45.0, 0.0],
        ],
        [
            [0.0, 0.0],
            [10.0, 0.0],
            [0.0, 10.0],
            [10.0, 10.0],
            [-10.0, 0.0],
        ],
    ];
    for set in degenerate_sets {
        let v = set.map(direction);
        let s =
            |i: usize, j: usize, k: usize, w: &mut GeometryWork| sign(v[i], v[j], v[k], w).unwrap();
        for (i, j, k) in [(0, 1, 2), (0, 1, 3), (1, 2, 3), (0, 3, 4), (2, 3, 4)] {
            let abc = s(i, j, k, &mut w);
            assert_ne!(abc, 0);
            assert_eq!(s(j, i, k, &mut w), -abc);
            assert_eq!(s(i, k, j, &mut w), -abc);
            assert_eq!(s(j, k, i, &mut w), abc);
            assert_eq!(s(k, i, j, &mut w), abc);
        }
        for a in 0..5 {
            let others: Vec<usize> = (0..5).filter(|x| *x != a).collect();
            let [b, c, d, e] = [others[0], others[1], others[2], others[3]];
            let terms = [
                s(a, b, c, &mut w) * s(a, d, e, &mut w),
                -(s(a, b, d, &mut w) * s(a, c, e, &mut w)),
                s(a, b, e, &mut w) * s(a, c, d, &mut w),
            ];
            assert!(
                terms.contains(&1) && terms.contains(&-1),
                "set {set:?} at {a}: {terms:?}"
            );
        }
    }
}

#[test]
fn arcs_cross_only_at_interior_points_of_both() {
    let mut w = work();
    let d = |lon: f64, lat: f64| direction([lon, lat]);
    // Equator and a meridian through its middle.
    assert_eq!(
        crossing_sign(
            d(-10.0, 0.0),
            d(10.0, 0.0),
            d(0.0, -10.0),
            d(0.0, 10.0),
            &mut w
        )
        .unwrap(),
        1
    );
    // The great circles meet at (170, 0) and (-10, 0), neither inside both arcs.
    assert_eq!(
        crossing_sign(
            d(-10.0, 0.0),
            d(10.0, 0.0),
            d(170.0, -10.0),
            d(170.0, 10.0),
            &mut w
        )
        .unwrap(),
        -1
    );
    // Disjoint arcs of one great circle.
    assert_eq!(
        crossing_sign(
            d(0.0, 0.0),
            d(10.0, 0.0),
            d(20.0, 0.0),
            d(30.0, 0.0),
            &mut w
        )
        .unwrap(),
        -1
    );
    // A shared vertex.
    assert_eq!(
        crossing_sign(d(0.0, 0.0), d(10.0, 0.0), d(0.0, 0.0), d(0.0, 10.0), &mut w).unwrap(),
        0
    );
    // Across the antimeridian, with no cut.
    assert_eq!(
        crossing_sign(
            d(175.0, 0.0),
            d(-175.0, 0.0),
            d(180.0, -5.0),
            d(-180.0, 5.0),
            &mut w
        )
        .unwrap(),
        1
    );
    // Arcs are curved: the arc between two points at 60°N passes north of a
    // point on the parallel between them.
    let a = d(-30.0, 60.0);
    let b = d(30.0, 60.0);
    assert_eq!(sign(a, b, d(0.0, 60.0), &mut w).unwrap(), -1);
    assert!(on_arc(d(0.0, 60.0), a, b, &mut w).is_ok_and(|on| !on));
}

#[test]
fn rings_locate_points_inside_outside_and_on_the_boundary() {
    let mut w = work();
    let square = Ring::new(
        &[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]],
        &mut w,
    )
    .unwrap();
    assert_eq!(square.locate([0.5, 0.5], &mut w).unwrap(), Rel::Inside);
    assert_eq!(square.locate([2.0, 2.0], &mut w).unwrap(), Rel::Outside);
    assert_eq!(
        square.locate([-120.0, -45.0], &mut w).unwrap(),
        Rel::Outside
    );
    // The equator and meridian edges are exact.
    assert_eq!(square.locate([0.5, 0.0], &mut w).unwrap(), Rel::Boundary);
    assert_eq!(square.locate([1.0, 0.5], &mut w).unwrap(), Rel::Boundary);
    assert_eq!(square.locate([1.0, 1.0], &mut w).unwrap(), Rel::Boundary);
    // Clockwise, the same vertices bound the rest of the Earth.
    let complement = Ring::new(
        &[[0.0, 0.0], [0.0, 1.0], [1.0, 1.0], [1.0, 0.0], [0.0, 0.0]],
        &mut w,
    )
    .unwrap();
    assert_eq!(complement.locate([0.5, 0.5], &mut w).unwrap(), Rel::Outside);
    assert_eq!(
        complement.locate([50.0, 50.0], &mut w).unwrap(),
        Rel::Inside
    );
    // A ring around the north pole, and one across the antimeridian, uncut.
    let cap = Ring::new(
        &[[0.0, 80.0], [120.0, 80.0], [-120.0, 80.0], [0.0, 80.0]],
        &mut w,
    )
    .unwrap();
    assert_eq!(cap.locate([33.0, 90.0], &mut w).unwrap(), Rel::Inside);
    assert_eq!(cap.locate([33.0, 0.0], &mut w).unwrap(), Rel::Outside);
    let seam = Ring::new(
        &[
            [170.0, -5.0],
            [-170.0, -5.0],
            [-170.0, 5.0],
            [170.0, 5.0],
            [170.0, -5.0],
        ],
        &mut w,
    )
    .unwrap();
    assert_eq!(seam.locate([180.0, 0.0], &mut w).unwrap(), Rel::Inside);
    assert_eq!(seam.locate([-180.0, 0.0], &mut w).unwrap(), Rel::Inside);
    assert_eq!(seam.locate([0.0, 0.0], &mut w).unwrap(), Rel::Outside);
    // Its northern edge bulges poleward of the 5° parallel at the seam.
    assert_eq!(seam.locate([180.0, 5.0], &mut w).unwrap(), Rel::Inside);
}

/// Small convex rings have an independent exact answer: a point is inside
/// when it lies strictly left of every edge, and on the boundary when it lies
/// on an edge.
#[test]
fn containment_agrees_with_an_exact_convex_reference() {
    let mut random = Random(23);
    let mut w = work();
    for _ in 0..200 {
        let centre = [random.next() * 300.0 - 150.0, random.next() * 140.0 - 70.0];
        let size = 0.5 + random.next() * 5.0;
        let ring_positions = [
            [centre[0] - size, centre[1] - size],
            [centre[0] + size, centre[1] - size],
            [centre[0] + size, centre[1] + size],
            [centre[0] - size, centre[1] + size],
            [centre[0] - size, centre[1] - size],
        ];
        let ring = Ring::new(&ring_positions, &mut w).unwrap();
        let v = ring.vertices().to_vec();
        let mut points: Vec<Pos> = (0..20)
            .map(|_| {
                [
                    centre[0] + (random.next() * 3.0 - 1.5) * size,
                    centre[1] + (random.next() * 3.0 - 1.5) * size,
                ]
            })
            .collect();
        // Points on the meridian edges and at the vertices.
        points.push([centre[0] + size, centre[1]]);
        points.push([centre[0] - size, centre[1] + 0.25 * size]);
        points.extend(ring_positions.iter().take(4));
        for p in points {
            let q = direction(p);
            let signs: Vec<i8> = (0..4).map(|i| exact_det(v[i], v[(i + 1) % 4], q)).collect();
            let on_boundary = (0..4).any(|i| on_arc(q, v[i], v[(i + 1) % 4], &mut w).unwrap());
            let expected = if on_boundary {
                Rel::Boundary
            } else if signs.iter().all(|s| *s > 0) {
                Rel::Inside
            } else {
                Rel::Outside
            };
            assert_eq!(
                ring.locate(p, &mut w).unwrap(),
                expected,
                "{ring_positions:?} {p:?}"
            );
        }
    }
}

#[test]
fn ring_admission_refuses_invalid_rings() {
    let mut w = work();
    let refused = |positions: &[Pos], w: &mut GeometryWork| Ring::new(positions, w).is_err();
    assert!(refused(&[[0.0, 0.0], [1.0, 0.0], [0.0, 0.0]], &mut w));
    assert!(refused(&[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0]], &mut w));
    // A bow tie crosses itself.
    assert!(refused(
        &[[0.0, 0.0], [1.0, 1.0], [1.0, 0.0], [0.0, 1.0], [0.0, 0.0]],
        &mut w
    ));
    // A repeated vertex, including one across the seam.
    assert!(refused(
        &[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [1.0, 0.0], [0.0, 0.0]],
        &mut w
    ));
    assert!(refused(
        &[
            [180.0, 0.0],
            [-179.0, 1.0],
            [-180.0, 0.0],
            [179.0, 1.0],
            [180.0, 0.0]
        ],
        &mut w
    ));
    // An antipodal edge fixes no unique arc.
    assert!(refused(
        &[[0.0, 0.0], [180.0, 0.0], [90.0, 45.0], [0.0, 0.0]],
        &mut w
    ));
    // A vertex on another edge.
    assert!(refused(
        &[[0.0, 0.0], [2.0, 0.0], [2.0, 2.0], [1.0, 0.0], [0.0, 0.0]],
        &mut w
    ));
    assert!(refused(
        &[[0.0, 0.0], [1.0, 0.0], [1.0, 91.0], [0.0, 0.0]],
        &mut w
    ));
    assert!(Ring::new(
        &[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 0.0]],
        &mut GeometryWork::with_limits(0, 1 << 20)
    )
    .is_err());
}

#[test]
fn geometry_bounds_reach_held_poles_and_wrap_the_seam() -> anyhow::Result<()> {
    let admit = |value: serde_json::Value| {
        crate::admit_value(
            &crate::Gv::from(&value),
            &crate::GeometryDeclaration {
                space: crate::GeometrySpace::wgs84_xy(),
                size: crate::Size::Large,
            },
        )
    };
    let bounds = |value| -> anyhow::Result<[f64; 4]> {
        Ok(geometries_bounds(&[admit(value)?], &mut work())?.expect("bounds"))
    };
    // Across the antimeridian: one interval east of 180, and the arcs'
    // poleward bulge.
    let seam = bounds(serde_json::json!({"type":"Polygon","coordinates":[
        [[170,-10],[-170,-10],[-170,10],[170,10],[170,-10]]]}))?;
    assert_eq!((seam[0], seam[2]), (170.0, 190.0));
    assert!(seam[1] < -10.0 && seam[3] > 10.0);
    // A cap around the north pole holds it at every longitude.
    let mut cap: Vec<serde_json::Value> =
        (0..12).map(|k| serde_json::json!([-180 + 30 * k, 80])).collect();
    cap.push(cap[0].clone());
    let cap = bounds(serde_json::json!({"type":"Polygon","coordinates":[cap]}))?;
    assert_eq!((cap[0], cap[2], cap[3]), (-180.0, 180.0, 90.0));
    assert!(cap[1] == 80.0);
    // A clockwise ring bounds everything outside it.
    let complement = bounds(serde_json::json!({"type":"Polygon","coordinates":[
        [[0,0],[0,1],[1,1],[1,0],[0,0]]]}))?;
    assert_eq!(complement, [-180.0, -90.0, 180.0, 90.0]);
    Ok(())
}

#[test]
fn grouped_bounds_keep_gaps_until_every_member_has_contributed() -> anyhow::Result<()> {
    let values = [
        serde_json::json!({"type":"MultiPoint","coordinates":[[-170,0],[0,0]]}),
        serde_json::json!({"type":"Point","coordinates":[100,0]}),
        serde_json::json!({"type":"Point","coordinates":[]}),
    ];
    let declaration = crate::GeometryDeclaration {
        space: crate::GeometrySpace::wgs84_xy(),
        size: crate::Size::Large,
    };
    let geometries = values
        .iter()
        .map(|value| crate::admit_value(&crate::Gv::from(value), &declaration))
        .collect::<Result<Vec<_>, _>>()?;
    // Closing the first member's box before adding the second would fill
    // [-170, 0], the largest gap in the combined population.
    assert_eq!(
        geometries_bounds(&geometries, &mut work())?,
        Some([0.0, 0.0, 190.0, 0.0])
    );
    assert_eq!(geometries_bounds(&[], &mut work())?, None);
    let reply = crate::binding::invoke(serde_json::json!({
        "operation": "bounds", "values": values, "declaration": declaration,
    }));
    assert_eq!(reply["value"], serde_json::json!([0.0, 0.0, 190.0, 0.0]));
    Ok(())
}

#[test]
fn a_box_is_tried_at_every_turn_that_can_meet_it() {
    let meet = |a: [f64; 4], b: [f64; 4]| {
        let held = turns(true, b);
        turns(true, a).iter().any(|a| held.iter().any(|b| crate::boxes_meet(a, b)))
    };
    // A whole turn that starts at any longitude holds what lies west of it.
    assert!(meet([-179.0, 0.0, 181.0, 1.0], [-179.8, 0.0, -179.4, 1.0]));
    assert!(meet([179.0, 0.0, 181.0, 1.0], [-179.8, 0.0, -179.4, 1.0]));
    assert!(meet([179.0, 0.0, 180.0, 1.0], [-180.0, 0.0, -179.0, 1.0]));
    assert!(!meet([179.0, 0.0, 181.0, 1.0], [-178.0, 0.0, -177.0, 1.0]));
}

#[test]
fn geographic_bounds_exclude_poles_removed_by_interior_holes() -> anyhow::Result<()> {
    // Band::Between(10, 20) uses a shell enclosing the North Pole and a hole removing it.
    let north_band = crate::predicates::BoxRegion {
        west: -180.0,
        south: 10.0,
        east: 180.0,
        north: 20.0,
    }
    .geometry();
    let north_bounds = geometries_bounds(&[north_band], &mut work())?.expect("north band bounds");
    assert_eq!((north_bounds[0], north_bounds[2]), (-180.0, 180.0));
    assert!(north_bounds[1] >= 9.9 && north_bounds[1] <= 10.0, "{north_bounds:?}");
    assert!(north_bounds[3] >= 20.0 && north_bounds[3] < 21.0, "{north_bounds:?}");

    // Southern-hemisphere Band::Between(-20, -10) does not expand to either pole.
    let south_band = crate::predicates::BoxRegion {
        west: -180.0,
        south: -20.0,
        east: 180.0,
        north: -10.0,
    }
    .geometry();
    let south_bounds = geometries_bounds(&[south_band], &mut work())?.expect("south band bounds");
    assert_eq!((south_bounds[0], south_bounds[2]), (-180.0, 180.0));
    assert!(south_bounds[1] > -21.0 && south_bounds[1] <= -20.0, "{south_bounds:?}");
    assert!(south_bounds[3] >= -10.0 && south_bounds[3] <= -9.9, "{south_bounds:?}");

    // True polar caps (no polar hole) still expand to ±90°.
    let north_cap = crate::predicates::BoxRegion {
        west: -180.0,
        south: 80.0,
        east: 180.0,
        north: 90.0,
    }
    .geometry();
    let north_cap_bounds = geometries_bounds(&[north_cap], &mut work())?.expect("north cap");
    assert_eq!((north_cap_bounds[0], north_cap_bounds[2], north_cap_bounds[3]), (-180.0, 180.0, 90.0));

    let south_cap = crate::predicates::BoxRegion {
        west: -180.0,
        south: -90.0,
        east: 180.0,
        north: -80.0,
    }
    .geometry();
    let south_cap_bounds = geometries_bounds(&[south_cap], &mut work())?.expect("south cap");
    assert_eq!((south_cap_bounds[0], south_cap_bounds[1], south_cap_bounds[2]), (-180.0, -90.0, 180.0));

    // A polar cap with a small non-polar hole still contains the pole.
    let holed_cap = crate::admit_geometry(
        &crate::Gv::from(&serde_json::json!({
            "type": "Polygon",
            "coordinates": [
                [[0.0, 80.0], [120.0, 80.0], [-120.0, 80.0], [0.0, 80.0]],
                [[0.0, 82.0], [0.0, 84.0], [2.0, 84.0], [2.0, 82.0], [0.0, 82.0]]
            ]
        })),
        &crate::GeometrySpace::wgs84_xy(),
        &crate::STANDARD,
    )?;
    let holed_cap_bounds = geometries_bounds(&[holed_cap], &mut work())?.expect("holed cap");
    assert_eq!((holed_cap_bounds[0], holed_cap_bounds[2], holed_cap_bounds[3]), (-180.0, 180.0, 90.0));
    Ok(())
}

#[test]
fn exact_predicates_release_temporary_rational_scratch() -> anyhow::Result<()> {
    let a = [1.0, 0.0, 0.0];
    let c = [1.0, 1.0, 0.0];
    let b = [2.0, 1.0, 0.0];
    let mut w = GeometryWork::with_limits(1_000_000, 64 << 10);
    for _ in 0..500 {
        assert_eq!(exact_sign(a, b, c, &mut w)?, 0);
        let _ = sign(a, b, c, &mut w)?;
        assert!(on_arc(b, a, c, &mut w)?);
        let _ = descent(a, c, b, &mut w)?;
        let _ = summit(a, c, 0.0, &mut w)?;
        assert_eq!(w.allocated_bytes, 0);
    }
    assert!(w.usage().peak_allocated_bytes > 0);
    Ok(())
}

#[test]
fn covering_clamps_near_full_turn_ulp_wraparound() {
    // 3.0e-14 + 360.0 rounds up by 1 ULP (~5.68e-14) past 3.1e-14; covering must
    // return the full circle rather than an over-360° interval whose wrapped end
    // collapses to a sliver.
    assert_eq!(covering([(-180.0, 3.0e-14), (3.1e-14, 180.0)].into_iter()), (-180.0, 180.0));
    // 2.0e-14 + 360.0 would round down to 360.0 without outward ULP rounding,
    // dropping 2.0e-14 from the cover; outward rounding clamps to the full turn.
    assert_eq!(covering([(-180.0, 2.0e-14), (3.0e-14, 180.0)].into_iter()), (-180.0, 180.0));
    assert_eq!(covering([(170.0, 190.0)].into_iter()), (170.0, 190.0));
}

#[test]
fn outward_ulp_rounding_preserves_cover_and_antimeridian_symmetry() -> anyhow::Result<()> {
    let space = crate::GeometrySpace::wgs84_xy();
    let check_mp = |pts: [[f64; 2]; 3]| -> anyhow::Result<()> {
        let geom = crate::Geometry::new(
            crate::Kind::MultiPoint,
            crate::Coords::MultiPoint(pts.iter().copied().map(Some).collect()),
            space.clone(),
        );
        let [west, south, east, north] =
            geometries_bounds(&[geom], &mut work())?.expect("multipoint bounds");
        let box_east = if east > 180.0 { east - 360.0 } else { east };
        let region = crate::predicates::BoxRegion { west, south, east: box_east, north };
        for p in pts {
            assert!(
                region.has(p),
                "bounds [{west}, {south}, {east}, {north}] missed vertex {p:?}",
            );
        }
        Ok(())
    };
    check_mp([[-110.0, 0.0], [2.8e-14, 0.0], [130.0, 0.0]])?;
    check_mp([
        [-100.0, 0.0],
        [10.0 + 11.0 * f64::from_bits(0x3ce0_0000_0000_0000), 0.0],
        [170.0, 0.0],
    ])?;

    let far = -2.0 + 23.0 * f64::from_bits(0x3cc0_0000_0000_0000);
    let [west, south, east, north] = arc_bounds([179.0, 0.0], [far, 0.0]);
    assert!(east > 180.0 && east - 360.0 >= far, "arc_bounds [{west}, {south}, {east}, {north}] missed {far}");
    let region = crate::predicates::BoxRegion { west, south, east: east - 360.0, north };
    assert!(region.has([179.0, 0.0]) && region.has([far, 0.0]));

    let fwd = crate::Geometry::new(
        crate::Kind::LineString,
        crate::Coords::Points(vec![[-180.0, 10.0], [180.0, 20.0]]),
        space.clone(),
    );
    let rev = crate::Geometry::new(
        crate::Kind::LineString,
        crate::Coords::Points(vec![[180.0, 20.0], [-180.0, 10.0]]),
        space,
    );
    let fwd_bounds = geometries_bounds(&[fwd], &mut work())?;
    let rev_bounds = geometries_bounds(&[rev], &mut work())?;
    assert_eq!(fwd_bounds, Some([-180.0, 10.0, -180.0, 20.0]));
    assert_eq!(rev_bounds, fwd_bounds);
    Ok(())
}

#[test]
fn full_globe_box_region_geometry_admits_and_preserves_semantics() -> anyhow::Result<()> {
    let space = crate::GeometrySpace::wgs84_xy();
    let everything = crate::predicates::BoxRegion {
        west: -180.0,
        south: -90.0,
        east: 180.0,
        north: 90.0,
    }
    .geometry();
    let json_val: serde_json::Value = serde_json::from_str(&everything.js_json())?;
    let admitted = crate::admit_geometry(&crate::Gv::from(&json_val), &space, &crate::LARGE)?;
    assert_eq!(
        geometries_bounds(&[admitted.clone()], &mut work())?,
        Some([-180.0, -90.0, 180.0, 90.0])
    );
    let total_area = crate::measure::measure(
        &admitted,
        crate::measure::Measurement::Area,
        &mut work(),
    )?;
    let expected_area = crate::measure::surface_area(&CoordinateFrame::Wgs84);
    assert!((total_area - expected_area).abs() < 1e-9 * expected_area, "{total_area} vs {expected_area}");
    let perimeter = crate::measure::measure(
        &admitted,
        crate::measure::Measurement::Perimeter,
        &mut work(),
    )?;
    assert_eq!(perimeter, 0.0);
    for sample in [[0.0, 0.0], [180.0, 0.0], [12.3, 45.6], [-77.0, -89.0], [0.0, 90.0], [0.0, -90.0]] {
        let pt = crate::Geometry::new(crate::Kind::Point, crate::Coords::Point(sample), space.clone());
        assert!(crate::predicates::intersects(&admitted, &pt, &mut work())?);
        assert!(crate::predicates::covered_by(&pt, &admitted, &mut work())?);
        assert_eq!(
            crate::predicates::classify(sample, Some(1000.0), &admitted, &mut work())?,
            crate::predicates::Classification::Inside
        );
    }
    assert!(crate::centroid::centroid(&admitted, &mut work()).is_err());
    let reduced = crate::union::reduce(vec![admitted.clone()], &space, &mut work())?;
    assert_eq!(
        geometries_bounds(&[reduced], &mut work())?,
        Some([-180.0, -90.0, 180.0, 90.0])
    );
    Ok(())
}

#[test]
fn a_box_without_height_at_a_pole_is_the_pole() {
    use crate::{predicates::BoxRegion, Coords, Kind};
    for (west, east) in [(0.0, 10.0), (-180.0, 180.0), (45.0, 45.0), (170.0, -170.0)] {
        for pole in [90.0, -90.0] {
            let region = BoxRegion { west, south: pole, east, north: pole }.geometry();
            assert_eq!((region.kind, region.coords), (Kind::Point, Coords::Point([0.0, pole])), "{west} {east}");
        }
    }
    let parallel = BoxRegion { west: 0.0, south: 89.0, east: 10.0, north: 89.0 }.geometry();
    assert_eq!(parallel.kind, Kind::MultiLineString);
}

#[test]
fn a_covering_box_moves_only_summits_outward() {
    for side in [1.0, -1.0] {
        for latitude in [1.0, 30.0, 45.0, 80.0] {
            let (p, q) = ([0.0, latitude * side], [120.0, latitude * side]);
            let [_, south, _, north] = covering_arc_bounds(p, q);
            let (near, far) = if side > 0.0 { (south, north) } else { (north, south) };
            assert_eq!(near, latitude * side);
            let turn = exact_sign(direction(p), direction(q), direction([60.0, far]), &mut work()).expect("sign");
            assert_eq!(turn, side as i8, "{latitude} {side}");
        }
    }
    assert_eq!(covering_arc_bounds([179.0, 0.0], [-179.0, 0.0]), arc_bounds([179.0, 0.0], [-179.0, 0.0]));
    assert_eq!(covering_arc_bounds([10.0, 80.0], [-170.0, 80.0]), [-180.0, 80.0, 180.0, 90.0]);
}

#[test]
fn a_bow_below_one_rounding_still_moves_a_summit_outward() {
    for side in [1.0, -1.0] {
        let (p, q) = ([4.995, 89.999999 * side], [5.005, 89.999999 * side]);
        let [west, south, east, north] = covering_arc_bounds(p, q);
        assert_eq!((west, east), (4.995, 5.005));
        let (near, far) = if side > 0.0 { (south, north) } else { (north, south) };
        assert_eq!(near, 89.999999 * side);
        assert!(far.abs() > 89.999999 && far.abs() < 90.0, "{far}");
        let turn = exact_sign(direction(p), direction(q), direction([5.0, far]), &mut work()).expect("sign");
        assert_eq!(turn, side as i8, "{side}");
    }
    // Even when 1-ULP rounding in (cos λ, sin λ) hides the summit from `arc_summits`,
    // a short non-equatorial level arc still pads its poleward latitude bound.
    for side in [1.0, -1.0] {
        let (p, q) = ([20.0, 45.0 * side], [20.00000001, 45.0 * side]);
        let [west, south, east, north] = covering_arc_bounds(p, q);
        assert_eq!((west, east), (20.0, 20.00000001));
        assert!(south < north, "{south} {north}");
    }
}

#[test]
fn the_gnomonic_order_never_contradicts_an_exact_turn() {
    use std::cmp::Ordering;
    let mut w = work();
    let centre = unit(direction([10.0, 0.0]));
    let east = unit(cross([0.0, 0.0, 1.0], centre));
    // One meridian is one line, however its directions round.
    let [low, middle, high] = [-10.0, 0.0, 10.0].map(|latitude| direction([10.0, latitude]));
    let first = gnomonic_order(east, centre, low, middle, &mut w).expect("order");
    assert_eq!(gnomonic_order(east, centre, middle, high, &mut w).expect("order"), first);
    assert_eq!(gnomonic_order(east, centre, middle, low, &mut w).expect("order"), first.reverse());
    assert_eq!(gnomonic_order(east, centre, low, low, &mut w).expect("order"), Ordering::Equal);
    let beside = direction([11.0, 0.0]);
    assert_eq!(gnomonic_order(east, centre, middle, beside, &mut w).expect("order"), Ordering::Less);
    assert_eq!(w.allocated_bytes, 0);
}
