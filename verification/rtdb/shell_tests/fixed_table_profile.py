"""Negative controls for the fixed-table benchmark's measurement boundaries."""

from shell_tests.base import ShellCase


class FixedTableProfileTests(ShellCase):
    def test_fixed_table_profile_mutants(self):
        for law, original, mutant in (
            ("sent group size uses submitted writes per sent group",
             'self.ratio("writes_sent", "groups_sent")', 'self.ratio("admitted", "groups_sent")'),
            ("occupancy integrates the depth of each burst",
             "duration * depth", "duration"),
            ("occupancy divides group time by available slot time",
             'self.ratio("flight_us", "slot_us")', 'self.ratio("flight_us", "burst_us")'),
            ("staging utilization uses elapsed burst time",
             'self.ratio("staging_us", "burst_us")', 'self.ratio("staging_us", "flight_us")'),
            ("head of line diagnostics retain the longest individual stage",
             'get("blocked_us").map(|s| s.max)', 'get("blocked_us").map(|s| s.sum)'),
            ("quorum waiting uses elapsed burst time",
             'self.ratio("quorum_wait_us", "burst_us")', 'self.ratio("log_wait_us", "burst_us")'),
            ("the longest stage survives case aggregation",
             "total.max.max(sample.max)", "sample.max"),
            ("landing observations require an ordered outcome",
             'field("send_to_land_us")', 'field("group_size")'),
            ("sealed groups use append-bearing keeper syncs",
             'self.ratio("wal_groups", "wal_append_syncs")', 'self.ratio("wal_groups", "wal_syncs")'),
            ("the round merges completed case snapshots",
             "round.merge(&case);", "round = case;"),
            ("the concurrency snapshot closes after all workers return",
             'phases("end-case")', 'phases("begin-case")'),
        ):
            self.check_rejected_replacements("fixed-table-profile", law, original, (mutant,))
