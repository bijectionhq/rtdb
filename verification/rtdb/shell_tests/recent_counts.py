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
             "window::contribute(bucket.second, second, total, bucket.total)", "window::contribute(second, bucket.second, total, bucket.total)"),
            ("live totals include evicted demand and retained keys accumulate separately",
             "total, bucket.total) else", "total, bucket.keys.len() as u64) else"),
            ("live totals include evicted demand and retained keys accumulate separately",
             "total = sum;", "total = bucket.total;"),
            ("live totals include evicted demand and retained keys accumulate separately",
             "keys.entry(key).or_default();\n                *entry = window::add(*entry, count);",
             "keys.entry(key).or_default();\n                *entry = count;"),
            ("ties use ascending keys after descending count and the output stays bounded",
             "window::demand_order(*a, *b)", "window::demand_order(*b, *a)"),
            ("ties use ascending keys after descending count and the output stays bounded",
             "window::retain_ranked(&mut heaviest);", "heaviest.clear();"),
            ("ties use ascending keys after descending count and the output stays bounded",
             "left.cmp(right)", "right.cmp(left)"),
        ):
            self.check_rejected_replacements("recent-counts", law, original, (mutant,))
