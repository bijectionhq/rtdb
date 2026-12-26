"""Mutations at the boundary between the transaction recorder and its bounded footprints."""

from shell_tests.base import ShellCase


class ClaimReadShellTests(ShellCase):
    def test_coarsening_never_discards_observed_tables(self):
        for law, original, mutant in (
            ("only a vacant table consumes another slot and overflow covers the database",
             "limits::may_open_table(count)", "limits::may_open_table(0)"),
            ("table coarsening is sticky and counts distinct regions after insertion",
             "if coarsen_table(parts.len())", "if coarsen_table(parts.len() + 1)"),
            ("precise and coarse claims each have to fit before they can be returned",
             "if fits_footprint(&coarse)", "if true"),
            ("the byte limit sees the actual serialized footprint including failed measurement",
             "encoded_len(regions).ok()", "Some(regions.len())"),
            ("new transactions begin with an empty bounded footprint",
             "Self(Mutex::new(ClaimFootprint::from_regions([])))", "Self(Mutex::new(ClaimFootprint::default()))"),
            ("the merge receives both locked sets with their own cardinalities",
             "claim_step::merge(held, incoming)", "claim_step::merge(incoming, held)"),
            ("every merge plan preserves its chosen regions",
             "old.union(new)", "old.intersection(new)"),
            ("every merge plan preserves its chosen regions",
             "Merge::Database => ClaimFootprint::default()", "Merge::Database => return"),
            ("row recording projects every standing identifier or the same whole table",
             "iids.len(), MAX_REGIONS_PER_TABLE", "0, MAX_REGIONS_PER_TABLE"),
            ("row recording projects every standing identifier or the same whole table",
             "iid, standing: true", "iid, standing: false"),
            ("table reads join one region and database reads replace the whole footprint",
             "*self.0.lock() = ClaimFootprint::default();", "*self.0.lock() = ClaimFootprint::from_regions([]);"),
        ):
            self.check_rejected_replacements("claim-reads", law, original, (mutant,))
