"""Mutation controls for the spatial index and trajectory adapters."""

from shell_tests.base import ShellCase


class GeometryShellTests(ShellCase):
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
        ):
            self.check_rejected_replacements("geometry-spatial", law, original, (mutant,))
