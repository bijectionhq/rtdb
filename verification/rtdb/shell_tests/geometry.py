"""Mutation controls for the spatial index and trajectory adapters."""

from shell_tests.base import ShellCase


class GeometryShellTests(ShellCase):
    def test_arc_and_packed_edge_decisions(self):
        law = "arc frames use the measured normal, dot sign and rounded angle"
        self.check_rejected_replacements(
            "geometry-spatial", law, "zero_normal, along >= 0.0, omega == 0.0", ("zero_normal, along > 0.0, false",),
        )
        self.check_rejected_replacements(
            "geometry-spatial", law, "ArcFrame::Antipodal => return Err", ("ArcFrame::Point => return Err",),
        )
        law = "piece endpoints preserve the original positions"
        self.check_rejected_replacements(
            "geometry-spatial", law, "piece.0 == piece.1, t >= 1.0", ("false, t >= 1.0",),
        )
        self.check_rejected_replacements(
            "geometry-spatial", law, "PieceEnd::Finish => return piece.1", ("PieceEnd::Finish => return piece.0",),
        )
        law = "packed boxes reserve for every edge and use the frame for seam detection"
        self.check_rejected_replacements(
            "geometry-spatial", law, "edge_box_bytes(edges.len())", ("edge_box_bytes(0)",),
        )
        self.check_rejected_replacements(
            "geometry-spatial", law, "edges_past_seam(frame.is_geographic(), &boxes)", ("edges_past_seam(true, &boxes)",),
        )
        law = "edge queries charge each hit before collection and each distinct edge after deduplication"
        self.check_rejected_replacements(
            "geometry-spatial", law, "geographic, self.past_seam, bbox", ("geographic, false, bbox",),
        )
        self.check_rejected_replacements(
            "geometry-spatial", law, "candidate_index_bytes(count)", ("candidate_index_bytes(found.len())",),
        )
        self.check_rejected_replacements(
            "geometry-spatial", law, "edge_result_bytes(found.len())", ("edge_result_bytes(0)",),
        )

    def test_simplification_keeps_its_span_and_global_cutoff(self):
        distance = "a split measures the candidate against the two source endpoints under scoped work"
        cutoff = "the first excess score sets the shared cutoff applied to the original runs"
        for law, original, mutant in (
            (distance, "[point, point],", "[point, a],"),
            (distance, "[a, b],\n            work,", "[a, a],\n            work,"),
            (cutoff, "interior.sort_by(|a, b| b.total_cmp(a))", "interior.sort_by(|a, b| a.total_cmp(b))"),
            (cutoff, "interior.get(rank)", "interior.get(0)"),
            (cutoff, "retained_runs(&values, tolerance_m)", "retained_runs(&values, 0.0)"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_exact_reservations_follow_the_original_operands(self):
        arithmetic = "arithmetic reserves the widest operand before evaluating the calculation"
        convert = "conversion reserves the original coordinate words and rejects any nonfinite rational"
        for law, original, mutant in (
            ("retained rational bytes use both integer bit lengths",
             "step::combined_bits(value.numer().bits(), value.denom().bits())",
             "step::combined_bits(value.numer().bits(), value.numer().bits())"),
            (arithmetic, ".fold(1, step::precision)", ".next().unwrap_or(1)"),
            (arithmetic, "work.charge(step::work_units(words))?;", ""),
            (arithmetic, "work.allocate(step::scratch(words))?;", ""),
            (convert, "work.charge(N)?;", ""),
            (convert, "&raw.map(f64::to_bits)", "&[0; N]"),
            (convert, "|value| Rational::from_float(*value)", "|value| Rational::from_float(0.0)"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_native_spatial_operands_follow_the_selected_operation(self):
        prepare = "native spatial operands use their exact box flags and the declared preparation"
        for law, original, mutant in (
            (prepare, "exact_boxes(operation, first, operands.get(1))", "exact_boxes(operation, first, None)"),
            (prepare, "first, space, left_box", "first, space, right_box"),
            (prepare, "left_box, operation.preparation()", "left_box, predicates::prepared::Preparation::Metric"),
            (prepare, "right_box,\n            operation.preparation(),", "left_box,\n            operation.preparation(),"),
            (prepare, "right_box,\n            operation.preparation(),", "right_box,\n            predicates::prepared::Preparation::Metric,"),
            (prepare, "let right = match operands.get(1)", "let right = match operands.get(0)"),
            ("native spatial arity is checked against the selected operator",
             "step::arity(count, operation.arity())", "step::arity(count, 2)"),
            ("native spatial arity is checked before null propagation",
             "require_arity(operation, operands.len())?;", ""),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_caps_use_the_measured_point_the_projected_count_and_the_declared_scale(self):
        project = "cap projection reserves every position and charges each keyed point before sorting"
        result = "the final cap keeps the frame scale and the widest angle after the extent checks"
        for law, original, mutant in (
            ("cap containment compares the requested point to the current centre and edge",
             "step::holds(crate::vector::dot(*p, cap.0), cap.1)", "step::holds(crate::vector::dot(*p, *p), cap.1)"),
            (project, "step::projection_bytes(value.position_count())", "step::projection_bytes(1)"),
            (project, "work.charge(step::projection_steps(keyed.len()))?;", ""),
            (result, "step::metres_per_radian(sphere,", "step::metres_per_radian(None,"),
            (result, "|| holds_outside(value, centre, work)?", ""),
            (result, "cap_of(centre, scale * angle)", "cap_of(centre, angle)"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_normalization_pays_before_permuting_coordinates_and_heights(self):
        charges = "normalization charges the actual comparison slots and components before allocating occupied positions"
        reserve = "normalization reserves before detaching heights and restores them on the normalized geometry"
        for law, original, mutant in (
            (charges, "step::log_input(slots)", "step::log_input(count)"),
            (charges, "step::scan_steps(slots, factor, components)", "step::scan_steps(count, factor, components)"),
            (charges, "step::workspace_bytes(value.retained_bytes(), count, components)",
             "step::workspace_bytes(value.retained_bytes(), slots, components)"),
            (charges, "work.charge(step::scan_steps(slots, factor, components))?;", ""),
            (reserve, "let count = reserve(&value, work)?;", "let count = value.position_count();"),
            (reserve, "value.heights = output;", ""),
            ("taking vertices consumes heights in position order",
             ".map(|point| vertex(point, heights))", ".rev().map(|point| vertex(point, heights))"),
            ("restoring vertices emits the sorted heights in position order",
             ".map(|point| position(point, heights))", ".rev().map(|point| position(point, heights))"),
            ("each emitted position keeps both axes and its optional height",
             "heights.push(point[2]);", "heights.push(point[0]);"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_measurements_and_operation_constants_keep_the_canonical_word_and_refusal(self):
        for law, original, mutant in (
            ("measurement returns the canonical word or the finite binary64 refusal",
             ".map(f64::from_bits)", ".map(|_| value)"),
            ("boundary and direct sums both pass through finite admission",
             "finite(sum)\n}\n\nfn add_boundary_piece", "Ok(sum)\n}\n\nfn add_boundary_piece"),
            ("boundary and direct sums both pass through finite admission",
             "finite(sum)\n}\n\nfn line_measure", "Ok(sum)\n}\n\nfn line_measure"),
            ("an operation constant wraps only its canonical finite word",
             "Self(f64::from_bits(bits))", "Self(value)"),
            ("deserializing a constant admits the decoded number through the same constructor",
             "Self::try_from(value).map_err", "Self::try_from(value.abs()).map_err"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_encounter_clips_and_leaf_visits_keep_the_same_motion_and_time_anchors(self):
        clip = "refinement validates both motions before pruning and clips both paths to the common span"
        offsets = "each motion takes exact offsets before converting the elapsed and total times"
        build = "every indexed box keeps the owner and both time anchors of the validated motion"
        visit = "candidate visits use the leaf owner and its own marker with the supplied pair limit"
        for law, original, mutant in (
            (clip, "right.validate()?;", ""),
            (clip, "time_step::intersection(a, b)", "time_step::intersection(a, a)"),
            (clip, "!time_step::overlaps(a, b)", "from >= to"),
            (clip, "[right.at(from), right.at(to)]", "[right.at(from), right.at(from)]"),
            (clip, "metric.intervals(left, right, work)?", "metric.intervals(left, left, work)?"),
            (offsets, "time_step::offsets(self.from, self.to, time)", "time_step::offsets(0, self.to, time)"),
            (offsets, "elapsed as f64 / duration as f64", "duration as f64 / elapsed as f64"),
            (build, "times.push([motion.from, motion.to])", "times.push([motion.from, motion.from])"),
            (build, "owners.push(index)", "owners.push(0)"),
            (visit, "padded_boxes(bounds, longitude_padding, latitude_padding)", "padded_boxes(bounds, 0.0, 0.0)"),
            (visit, "time_step::overlaps(hulls[node], left.span)", "false"),
            (visit, "let other = owners[leaf];", "let other = leaf;"),
            (visit, "&mut seen_from[other]", "&mut seen_from[index]"),
            (visit, "&mut selected, maximum)", "&mut selected, usize::MAX)"),
            (visit, "if exceeded {", "if false {"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_both_metrics_admit_the_actual_parameters_before_refining(self):
        for law, original, mutant in (
            ("metric validation dispatches the supplied latitude and radius to the declared model",
             "validate_fixed_metric(*reference_latitude, *within_m)", "validate_fixed_metric(0.0, *within_m)"),
            ("metric validation dispatches the supplied latitude and radius to the declared model",
             "geodesic::validate_radius(*within_m)", "geodesic::validate_radius(0.0)"),
            ("the fixed metric checks both original words and preserves the refusal",
             "admits_metric(reference_latitude.to_bits(), within_m.to_bits())",
             "admits_metric(within_m.to_bits(), reference_latitude.to_bits())"),
            ("fixed metric scales validate their parameters before projection",
             "validate_fixed_metric(reference_latitude, within_m)?;", ""),
            ("fixed metric refinement checks the actual radius before charging and solving",
             "metric_scales(reference_latitude, within_m)?;", "metric_scales(reference_latitude, 0.0)?;"),
            ("geodesic refinement checks its supplied radius before charging", "validate_radius(within_m)?;", ""),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_geodesic_encounters_keep_the_radius_and_the_distance_at_each_cut(self):
        for law, original, mutant in (
            ("only all four latitude words can select the constant polar encounter",
             "right[1][1].to_bits(),", "right[0][1].to_bits(),"),
            ("only all four latitude words can select the constant polar encounter",
             "left[0][1].to_bits(),", "left[0][0].to_bits(),"),
            ("the tangent decision compares the current separation gap and both neighbours",
             "delta.to_bits(), DISTANCE_PRECISION.to_bits()", "delta.to_bits(), FRACTION_PRECISION.to_bits()"),
            ("a lone contact keeps the outside comparison and the instant of the measured cut",
             "value >= self.within_m", "value > self.within_m"),
            ("a lone contact keeps the outside comparison and the instant of the measured cut",
             "pieces.push(instant(at, value))", "pieces.push(instant(at, self.within_m))"),
            ("fixed metric pieces transfer the clipped span and the measured minimum together",
             "pieces::append(&mut answer, Encounter { from: start, to: end, closest, distance_m })",
             "pieces::append(&mut answer, Encounter { from: start, to: end, closest: start, distance_m })"),
            ("the geodesic solver joins every crossing and lone contact in ascending span order",
             "profile.lone_contacts(&mut pieces);", ""),
            ("the geodesic solver joins every crossing and lone contact in ascending span order",
             "a.from.total_cmp(&b.from)", "b.from.total_cmp(&a.from)"),
            ("the geodesic solver joins every crossing and lone contact in ascending span order",
             "append(&mut answer, piece);", "answer.push(piece);"),
            ("the geodesic radius guard uses the received word and preserves the refusal",
             "encounter_step::admits_radius(within_m.to_bits())", "encounter_step::admits_radius(within_m.abs().to_bits())"),
            ("the neighbour comparison uses the current cut and an existing adjacent cut in that order",
             "compare_neighbour(self.distances[index], beside,", "compare_neighbour(beside, self.distances[index],"),
            ("the inside decision pairs the tangent tag with the distance of the same cut",
             "inside_cut(self.tangent[index], self.distances[index]", "inside_cut(false, self.distances[index]"),
            ("the closer endpoint supplies both the recorded instant and its measured distance",
             "closest_cut(from, to, self.distances[index]", "closest_cut(to, from, self.distances[index]"),
            ("the closer endpoint supplies both the recorded instant and its measured distance",
             "distance(self.left, self.right, closest)", "distance(self.left, self.right, start)"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_grid_decisions_keep_the_original_zone_hemisphere_and_binary64_words(self):
        for law, original, mutant in (
            ("a positive parameter checks the original bits and keeps the original value",
             "space_step::is_positive(value.to_bits())", "space_step::is_positive(value.abs().to_bits())"),
            ("grid hemispheres and false northings use the same north tag", "self == Self::North", "self == Self::South"),
            ("the false northing receives the supplied grid hemisphere",
             "utm_step::false_northing(hemisphere.is_north())", "utm_step::false_northing(true)"),
            ("the projected meridian uses the supplied zone in degrees",
             "utm_step::meridian_degrees(zone)", "utm_step::meridian_degrees(31)"),
            ("the polar northing direction follows the original latitude bits",
             "utm_step::is_north(lat.to_bits())", "utm_step::is_north(lon.to_bits())"),
            ("the inverse polar origin assigns zero longitude to either zero radius",
             "utm_step::is_pole(rho.to_bits())", "utm_step::is_pole(dx.to_bits())"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_segment_probes_preserve_positions_and_measured_distances(self):
        for law, original, mutant in (
            ("geodesic fractions preserve the two endpoints and the invalid fraction refusal",
             "Some(Place::End) => Ok(b)", "Some(Place::End) => Ok(a)"),
            ("the inverse line is checked for antipodes before advancing by the chosen fraction",
             "fraction * line.s12", "line.s12"),
            ("the inverse line is checked for antipodes before advancing by the chosen fraction",
             "super::MAX_POINT_DISTANCE_METRES - 1e-3", "super::MAX_POINT_DISTANCE_METRES"),
            ("only an interior arc fraction is interpolated in endpoint order",
             "Place::Start => a,", "Place::Start => b,"),
            ("each distance probe charges before measuring the selected point",
             "work.charge(GEODESIC_WORK)?;\n    Ok(point_distance", "Ok(point_distance"),
            ("the next probe uses the measured width and both cached distances in cut order",
             "(fc, fd), left, RESOLUTION_METRES", "(fd, fc), left, RESOLUTION_METRES"),
            ("a new lower probe reuses the saved upper measurement", "(d, fd) = kept;", "(c, fc) = kept;"),
            ("a new upper probe reuses the saved lower measurement", "(c, fc) = kept;", "(d, fd) = kept;"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_reference_growth_and_nearest_permission(self):
        settlement = "reference preparation reserves both selected bounds before building and settles only the growth"
        nearest = "the nearest path checks the reported center before measuring at the requested radius"
        for law, original, mutant in (
            (settlement, "points.then(|| prepared.reference_points_bound())", "None"),
            (settlement, "segments.then(|| prepared.reference_segments_bound())", "None"),
            (settlement, "account_references(0, reference)", "account_references(reference, 0)"),
            (settlement, "prepared.prepare_reference_segments();", ""),
            (settlement, "step::reference_growth(before,", "step::reference_growth(0,"),
            (settlement, "account_references(reference, growth)", "account_references(reference, reference)"),
            (nearest, "selection::rankable(value.position_accuracy, reported_center)", "true"),
            (nearest, "distance(work, radius_m).map_err", "distance(work, None).map_err"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_cover_refinement_keeps_its_budget_and_all_its_cells(self):
        law = "cell refinement uses the funded cover limit and only sorts the returned cells"
        for original, mutant in (
            ("cover_bytes(max_cells)", "cover_bytes(0)"),
            ("        max_cells,\n        CoverOps", "        6,\n        CoverOps"),
            ("target.relate(&cell, work)", "Ok(CellRelation::Misses)"),
            ("kept.sort_unstable();", "kept.clear();"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_query_accounts_for_the_complete_cover_before_writing_ranges(self):
        law = "the query pays for both range arrays before covering and forwards the reserved room"
        for original, mutant in (
            ("let (max_ranges, bytes) = sought::query_reservation(ACCURACY_BOUNDS.len());",
             "let (max_ranges, bytes) = sought::query_reservation(0);"),
            ("work.allocate(bytes)?;", "work.allocate(0)?;"),
            ("predicate.seeks_empty(region.is_empty())", "predicate.seeks_empty(false)"),
            ("sought::wider_reach(reach, exact_reach)", "sought::wider_reach(exact_reach, reach)"),
            ("cover_for_reach(region, metres, work)", "cover_for_reach(region, exact_reach, work)"),
            ("work.charge(cells::ancestor_work(&exact))?;", "work.charge(0)?;"),
            ("let unknown = predicate.seeks_unknown_accuracy();", "let unknown = false;"),
            ("            max_ranges,", "            0,"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_point_class_uses_one_reading_and_the_actual_leaf(self):
        law = "the point key uses the reading and its own word before keying the original leaf"
        for original, mutant in (
            ("(metres, metres.to_bits())", "(metres, 0)"),
            ("(metres, metres.to_bits())", "(0.0, metres.to_bits())"),
            ("sought::point_class(&ACCURACY_BOUNDS, reading)", "sought::point_class(&ACCURACY_BOUNDS, None)"),
            ("key(class, cells::leaf_of(*point))", "key(UNKNOWN_CLASS, cells::leaf_of(*point))"),
            ("cells::leaf_of(*point)", "cells::leaf_of([0.0, 0.0])"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_shape_storage_is_bound_to_the_cover_of_the_original_shape(self):
        law = "shape storage reserves before covering and passes the complete zero reach cover to the key writer"
        for original, mutant in (
            ("sought::empty_shape_keys(geometry.is_empty())", "sought::empty_shape_keys(true)"),
            ("sought::shape_bytes(geometry.retained_bytes())", "sought::shape_bytes(0)"),
            ("geometry.clone(), Preparation::Topology, work", "geometry.clone(), Preparation::Metric, work"),
            ("reach_m: 0.0,", "reach_m: 1.0,"),
            ("sought::stored_keys(&cover)", "sought::stored_keys(&[])"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))

    def test_spatial_adapters_keep_their_arguments_and_verdicts(self):
        for law, original, mutant in (
            ("query coverage receives the capped reach and the query cell budget",
             "crate::float::least(reach, MAX_POINT_DISTANCE_METRES)", "reach"),
            ("query coverage receives the capped reach and the query cell budget",
             "reach_m }, MAX_QUERY_CELLS, work", "reach_m }, MAX_SHAPE_CELLS, work"),
            ("every input range reaches joined in order of its start",
             "ranges.sort_unstable_by_key(|range| range.start)", "ranges.sort_unstable_by_key(|range| range.end)"),
            ("every input range reaches joined in order of its start",
             "joined(&ranges)", "ranges"),
            ("the empty touches cover pays for the exact singleton before returning it",
             "work.allocate(std::mem::size_of::<KeyRange>())?;", "work.allocate(0)?;"),
            ("the empty touches cover pays for the exact singleton before returning it",
             "return Ok(vec![empty_range()]);", "return Ok(Vec::new());"),
            ("the origin decision receives the nonempty point tag",
             "self.accepts_origin(matches!(region.geometry.coords, Coords::Point(_)))", "self.accepts_origin(true)"),
            ("the origin decision receives the nonempty point tag",
             "if !self.accepts_origin", "if self.accepts_origin"),
            ("invalid spatial input keeps its anomaly code and wording",
             "crate::errors::INVALID_SPATIAL, message", "crate::errors::SPATIAL_WORK_LIMIT, message"),
            ("only finite measurements reach the closed radius decision",
             "measured.is_finite().then_some(measured)", "Some(measured)"),
            ("only finite measurements reach the closed radius decision",
             "then_some(measured), radius_m", "then_some(measured), None"),
            ("the earth test receives longitude before latitude and controls the refusal",
             "crate::boxes::on_earth(point[0], point[1])", "crate::boxes::on_earth(point[1], point[0])"),
            ("the prepared area receives both endpoints in order and the caller's work account",
             "area.trajectory_intervals(a, b, work)", "area.trajectory_intervals(b, a, work)"),
            ("motion validation discards only a successful arc frame",
             "crate::arcs::arc_frame(a, b).map(|_| ())", "Ok(())"),
            ("the shorter arc takes final minus initial longitude",
             "step::shorter_arc(b[0] - a[0])", "step::shorter_arc(a[0] - b[0])"),
            ("linear interpolation names the great elliptic profile",
             'pub const PROFILE: &str = "wgs84-2d-great-elliptic-v1";', 'pub const PROFILE: &str = GEODESIC_PROFILE;'),
            ("geodesic interpolation names the geodesic profile",
             'pub const GEODESIC_PROFILE: &str = "wgs84-2d-geodesic-v1";', 'pub const GEODESIC_PROFILE: &str = PROFILE;'),
            ("each interpolation model returns its own profile",
             "Self::LinearShortest => PROFILE,", "Self::LinearShortest => GEODESIC_PROFILE,"),
            ("each interpolation model returns its own profile",
             "Self::Geodesic => GEODESIC_PROFILE,", "Self::Geodesic => PROFILE,"),
            ("the previous cut uses the checked predecessor of the current index",
             "self.neighbour(index, index.checked_sub(1))", "self.neighbour(index, index.checked_add(1))"),
            ("the next cut uses the checked successor of the current index",
             "self.neighbour(index, index.checked_add(1))", "self.neighbour(index, index.checked_sub(1))"),
            ("distance compares both paths at the same fraction in endpoint order",
             "position_at(left[0], left[1], fraction)", "position_at(left[1], left[0], fraction)"),
            ("distance compares both paths at the same fraction in endpoint order",
             "position_at(right[0], right[1], fraction)", "position_at(right[0], right[1], 0.0)"),
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))
