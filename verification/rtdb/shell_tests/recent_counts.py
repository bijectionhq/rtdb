"""Bindings from rolling demand to the slot, key and count decisions."""

from shell_tests.base import ShellCase


class RecentCountShellTests(ShellCase):
    def test_record_and_observe_use_the_same_window(self):
        for law, original, mutant in (
            ("every slot begins with zero demand and an empty key map",
             "second: 0, total: 0,", "second: 0, total: 1,"),
            ("a reused slot discards the old keys before counting the full demand",
             "*bucket = Bucket { second, ..Bucket::default() };", "bucket.second = second;"),
            ("a reused slot discards the old keys before counting the full demand",
             "window::slot(second)", "window::slot(0)"),
            ("a reused slot discards the old keys before counting the full demand",
             "window::advance(bucket.second, second, bucket.total, count)", "window::advance(second, second, bucket.total, count)"),
            ("a reused slot discards the old keys before counting the full demand",
             "bucket.total = total;", "bucket.total = count;"),
            ("only a missing key in a full bucket displaces a lightest entry",
             "bucket.keys.contains_key(&key)", "false"),
            ("only a missing key in a full bucket displaces a lightest entry",
             "bucket.keys.iter()", "bucket.keys.iter().rev()"),
            ("only a missing key in a full bucket displaces a lightest entry",
             "bucket.keys.remove(&lightest)", "bucket.keys.remove(&key)"),
            ("only a missing key in a full bucket displaces a lightest entry",
             "window::add(*entry, count);\n    }", "window::add(0, count);\n    }"),
            ("live totals include evicted demand and retained keys accumulate separately",
             "window::live(bucket.second, second)", "window::live(second, bucket.second)"),
            ("live totals include evicted demand and retained keys accumulate separately",
             "window::add(total, bucket.total)", "window::add(total, bucket.keys.len() as u64)"),
            ("ties use ascending keys after descending count and the output stays bounded",
             "window::demand_order(*a, *b)", "window::demand_order(*b, *a)"),
            ("ties use ascending keys after descending count and the output stays bounded",
             "heaviest.truncate(KEYS);", "heaviest.truncate(KEYS + 1);"),
            ("ties use ascending keys after descending count and the output stays bounded",
             "left.cmp(right)", "right.cmp(left)"),
        ):
            self.check_rejected_replacements("recent-counts", law, original, (mutant,))
