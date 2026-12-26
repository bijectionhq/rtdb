"""Mutation controls for the spatial index and trajectory adapters."""

from shell_tests.base import ShellCase


class GeometryShellTests(ShellCase):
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
             "crate::measure::arc_frame(a, b).map(|_| ())", "Ok(())"),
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
