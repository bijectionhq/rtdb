import copy
import json
import unittest
from pathlib import Path

from matrix_plan import expand, summarize, validate_bindings


class ReleaseSelections(unittest.TestCase):
    def setUp(self):
        self.matrix = json.loads((Path(__file__).parent / "matrix.json").read_text())

    def test_multi_and_jvm_packages_cover_both_platforms_and_keep_scheduled_sql(self):
        lanes = expand(self.matrix)
        packages = [lane for lane in lanes if lane["runner"] == "package"]
        self.assertEqual(10, len(packages))
        self.assertEqual({"multi"}, {lane["selection"]["variant"] for lane in packages if lane["selection"]["engine"] == "rust"})
        self.assertEqual({"linux/amd64", "linux/arm64"}, {lane["platform"] for lane in lanes})
        directories = [lane for lane in lanes if lane["runner"] == "sql-logic" and "directory" in lane["selection"]]
        self.assertEqual(2 * 9, len(directories))
        self.assertFalse(any(lane["selection"].get("directory") == "random/expr/" for lane in directories))
        properties = [lane for lane in lanes if lane["runner"] == "gradle" and lane["selection"]["task"] == "property-test"]
        self.assertTrue(all(lane["selection"]["iterations"] == 500 and lane["selection"]["simulation_iterations"] == 1000 for lane in properties))

    def test_classic_package_lanes_are_removed_but_source_recovery_remains(self):
        lanes = expand(self.matrix)
        self.assertFalse(any(lane["runner"] in {"clients", "embedded", "performance", "packaged-recovery"} for lane in lanes))
        for lane in (lane for lane in lanes if lane["runner"] == "recovery"):
            native = lane["platform"].replace("/", "-") + "/rust/multi"
            self.assertEqual({native + "/history", native + "/production"}, set(lane["dependencies"]))

    def test_release_requires_full_ledger_comparison_for_every_platform_and_native_variant(self):
        lanes = expand(self.matrix)
        comparisons = [lane for lane in lanes if lane["runner"] == "assertion-comparison"]
        self.assertEqual(len(self.matrix["platforms"]) * len(self.matrix["variants"]), len(comparisons))
        for lane in comparisons:
            prefix = lane["platform"].replace("/", "-")
            native = prefix + "/rust/" + lane["selection"]["variant"]
            self.assertEqual(lane["id"], native + "/assertion-comparison")
            self.assertEqual(set(lane["dependencies"]), {native + "/inventory", native + "/production"})
        receipts = [{**lane, "verified": True, "process_joined": True, "artifacts": [{"path": "result.json"}]}
                    for lane in lanes if lane["runner"] != "assertion-comparison"]
        summary = summarize(lanes, receipts)
        self.assertFalse(summary["release_matrix_verified"])
        self.assertEqual([item["id"] for item in summary["unmet_lanes"]], [lane["id"] for lane in comparisons])

    def test_features_and_missing_lanes_cannot_be_inferred_from_supplied_receipts(self):
        lanes = expand(self.matrix)
        bindings = [{"id": lane["id"], "runner": lane["runner"], "selection": lane["selection"], "inputs": {}} for lane in lanes]
        self.assertEqual(len(lanes), len(validate_bindings(lanes, bindings)))
        with self.assertRaises(ValueError):
            validate_bindings(lanes, bindings[:-1])
        changed = copy.deepcopy(bindings)
        changed[0]["selection"]["task"] = "different-task"
        with self.assertRaises(ValueError):
            validate_bindings(lanes, changed)
        self.assertFalse(summarize(lanes, [])["release_matrix_verified"])

    def test_success_requires_joined_process_and_retained_artifacts(self):
        lanes = expand(self.matrix)[:1]
        receipt = {**lanes[0], "verified": True, "process_joined": True, "artifacts": [{"path": "result.json", "sha256": "a" * 64}]}
        self.assertTrue(summarize(lanes, [receipt])["release_matrix_verified"])
        for field, value in (("verified", False), ("process_joined", False), ("artifacts", [])):
            self.assertFalse(summarize(lanes, [{**receipt, field: value}])["release_matrix_verified"])


if __name__ == "__main__":
    unittest.main()
