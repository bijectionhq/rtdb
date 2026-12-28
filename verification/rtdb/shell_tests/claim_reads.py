"""Mutations at the boundary between the transaction recorder and its bounded footprints."""

from shell_tests.base import ShellCase


class ClaimReadShellTests(ShellCase):
    def test_coarsening_never_discards_observed_tables(self):
        for law, original, mutant in (
            ("only a vacant table consumes another slot and overflow covers the database",
             "claim_step::table_allowed(candidate, count)", "claim_step::table_allowed(candidate, 0)"),
            ("only a vacant table consumes another slot and overflow covers the database",
             "matches!(&entry, Entry::Occupied(_))", "true"),
            ("table coarsening is sticky and counts distinct regions after insertion",
             "coarsen_table(parts.len())", "coarsen_table(parts.len() + 1)"),
            ("index bounds are charged separately and compared in stored order",
             "lower.as_deref(), upper.as_deref()", "upper.as_deref(), lower.as_deref()"),
            ("index bounds are charged separately and compared in stored order",
             "encoded_len(region).ok()", "Some(0)"),
            ("index bounds are charged separately and compared in stored order",
             "range::Check::Coarsen => true", "range::Check::Coarsen => false"),
            ("precise and coarse claims each have to fit before they can be returned",
             "!precise_fits && fits_footprint(&coarse)", "!precise_fits"),
            ("precise and coarse claims each have to fit before they can be returned",
             "bounded(precise, precise_fits, coarse, coarse_fits)", "bounded(coarse, precise_fits, precise, coarse_fits)"),
            ("the length measures the encoding after a successful write",
             "Ok(length.0)", "Ok(0)"),
            ("the length measures the encoding after a successful write",
             "limits::encoded_after(self.0, bytes.len())", "limits::encoded_after(0, bytes.len())"),
            ("the byte limit sees the actual serialized footprint including failed measurement",
             "encoded_len(regions).ok()", "Some(regions.len())"),
            ("new transactions begin with an empty bounded footprint",
             "Self(Mutex::new(ClaimFootprint::from_regions([])))", "Self(Mutex::new(ClaimFootprint::default()))"),
            ("the merge receives both locked sets with their own cardinalities",
             "reads_step::merge(held, incoming)", "reads_step::merge(incoming, held)"),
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
