"""Fixture tests for the production feature guard."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import production_features


def dep(name, features=(), optional=False, kind=None, default=True):
    return {"name": name, "rename": None, "kind": kind, "optional": optional, "target": None,
            "features": list(features), "uses_default_features": default}


def meta(**packages):
    listed = [{"id": name, "name": name, "dependencies": deps, "features": features}
              for name, (deps, features) in packages.items()]
    return {"workspace_members": [package["id"] for package in listed], "packages": listed}


def clean(**extra):
    return dict(
        {"rtdb-cli": ([dep("rtdb-host")], {"cloudwatch": ["rtdb-host/cloudwatch"]}),
         "rtdb-ffi": ([dep("rtdb-engine", ["memory"])], {}),
         "rtdb-engine": ([dep("rtdb-log", optional=True)], {"memory": ["dep:rtdb-log", "rtdb-log/memory"]}),
         "rtdb-embedded": ([dep("rtdb-typed-memory"), dep("logkeeper-local")],
                           {"sim": ["logkeeper-local/sim"], "test-support": []}),
         "rtdb-identity-issuer": ([dep("rtdb-identity")], {}),
         "rtdb-host": ([dep("rtdb-log"), dep("rtdb-log", ["test-fixtures", "sim"], kind="dev"),
                        dep("logkeeper-testkit", kind="dev")],
                       {"cloudwatch": [], "memory": ["rtdb-log/memory"], "sim": ["memory", "rtdb-log/sim"]}),
         "rtdb-log": ([dep("logkeeper-keeper"), dep("tempfile", optional=True)],
                      {"memory": ["dep:tempfile"], "sim": ["memory", "logkeeper-keeper/sim"],
                       "test-fixtures": ["memory"]})},
        **extra)


class ProductionFeatures(unittest.TestCase):
    def test_the_split_media_features_pass(self):
        self.assertEqual(production_features.problems(meta(**clean())), [])

    def test_the_binary_enabling_memory_media_is_refused(self):
        packages = clean()
        packages["rtdb-host"][0][0] = dep("rtdb-log", ["memory"])
        self.assertEqual(production_features.problems(meta(**packages)), [
            "rtdb-cli reaches memory media feature rtdb-log/memory",
        ])

    def test_the_binary_enabling_the_database_in_memory_is_refused(self):
        packages = clean()
        packages["rtdb-host"][0].append(dep("rtdb-engine", ["memory"]))
        self.assertEqual(production_features.problems(meta(**packages)), [
            "rtdb-cli reaches memory media feature rtdb-engine/memory",
            "rtdb-cli reaches memory media feature rtdb-log/memory",
        ])

    def test_a_feature_chain_into_logkeeper_sim_is_refused_for_every_root(self):
        packages = clean()
        packages["rtdb-engine"][1]["memory"] = ["rtdb-log/sim"]
        found = production_features.problems(meta(**packages))
        self.assertIn("rtdb-ffi reaches simulation or test feature logkeeper-keeper/sim", found)
        self.assertIn("rtdb-ffi reaches simulation or test feature rtdb-log/sim", found)
        self.assertFalse(any(problem.startswith("rtdb-cli") for problem in found))

    def test_a_root_feature_counts_as_production(self):
        packages = clean()
        packages["rtdb-cli"][1]["cloudwatch"] = ["rtdb-host/sim"]
        self.assertIn("rtdb-cli reaches simulation or test feature rtdb-host/sim",
                      production_features.problems(meta(**packages)))

    def test_a_default_feature_of_the_embedded_library_that_reaches_simulation_is_refused(self):
        packages = clean()
        packages["rtdb-embedded"][1]["default"] = ["sim"]
        found = production_features.problems(meta(**packages))
        self.assertIn("rtdb-embedded reaches simulation or test feature logkeeper-local/sim", found)

    def test_a_normal_edge_of_the_embedded_library_to_a_test_feature_is_refused(self):
        packages = clean()
        packages["rtdb-embedded"][0].append(dep("rtdb-effects", ["deterministic"]))
        self.assertEqual(production_features.problems(meta(**packages)), [
            "rtdb-embedded reaches simulation or test feature rtdb-effects/deterministic",
        ])

    def test_each_shipped_artifact_must_exist(self):
        packages = clean()
        del packages["rtdb-identity-issuer"]
        self.assertEqual(production_features.problems(meta(**packages)), [
            "production root rtdb-identity-issuer is not a workspace package",
        ])

    def test_a_normal_edge_to_a_test_package_is_refused(self):
        packages = clean()
        packages["rtdb-log"][0].append(dep("logkeeper-testkit"))
        found = production_features.problems(meta(**packages))
        self.assertIn("rtdb-cli links test package logkeeper-testkit", found)
        self.assertIn("rtdb-ffi links test package logkeeper-testkit", found)

    def test_only_the_embedding_library_ships_the_embedded_engine(self):
        packages = clean(**{"rtdb-embedded": ([dep("rtdb-typed-memory")], {}), "rtdb-typed-memory": ([], {})})
        packages["rtdb-ffi"][0].append(dep("rtdb-embedded"))
        self.assertEqual(production_features.problems(meta(**packages)), [])
        packages["rtdb-host"][0].append(dep("rtdb-typed-memory"))
        self.assertEqual(production_features.problems(meta(**packages)), [
            "rtdb-cli links the embedded engine package rtdb-typed-memory",
        ])


if __name__ == "__main__":
    unittest.main()
