"""Manifest feature rules, before any graph is emitted."""

from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from meta_from_manifests import metadata


class ManifestFeatures(unittest.TestCase):
    def read(self, declarations):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "Cargo.toml").write_text(
                '[workspace]\n[workspace.dependencies]\ncodec = { package = "wire-codec", version = "1" }\n'
                '[package]\nname = "reader"\n' + declarations
            )
            return metadata(root)["packages"][0]

    def test_optional_build_and_dev_links_are_refused_even_without_a_feature(self):
        for table in ("build-dependencies", "dev-dependencies", "target.'cfg(unix)'.build-dependencies"):
            with self.subTest(table=table), self.assertRaisesRegex(ValueError, "codec cannot be optional"):
                self.read(f'[{table}]\ncodec = {{ workspace = true, optional = true }}')

    def test_activation_requires_an_optional_normal_link(self):
        for table in ("dependencies", "dev-dependencies", "build-dependencies", None):
            declarations = f'[{table}]\ncodec = "1"\n' if table else ""
            with self.subTest(table=table), self.assertRaisesRegex(ValueError, "feature read names dep:codec"):
                self.read(declarations + '[features]\nread = ["dep:codec"]')

    def test_feature_uses_the_local_name_of_an_optional_target_dependency(self):
        declarations = (
            '[build-dependencies]\ncodec.workspace = true\n'
            '[target."cfg(unix)".dependencies]\ncodec = { workspace = true, optional = true }\n'
            '[features]\nread = ["dep:codec"]\n'
        )
        self.assertEqual(self.read(declarations)["features"], {"read": ["dep:codec"]})
        with self.assertRaisesRegex(ValueError, "dep:wire-codec"):
            self.read(declarations.replace("dep:codec", "dep:wire-codec"))


if __name__ == "__main__":
    unittest.main()
