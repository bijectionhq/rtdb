"""Exercise the runner in a disposable, non-Logkeeper repository."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


TOOL = Path(__file__).resolve().parent


def write_fixture(root):
    link = root / "verification" / "vendor" / "link"
    area = link / "areas" / "scalar"
    area.mkdir(parents=True)
    for name in ("run.py", "translate.py", "mappings.py", "Bridge.lean"):
        shutil.copyfile(TOOL / name, link / name)

    package = root / "proofs" / "model"
    model = package / "Fixture"
    model.mkdir(parents=True)
    (package / "lean-toolchain").write_text("leanprover/lean4:v4.35.0\n")
    (package / "lakefile.toml").write_text('''name = "link_fixture"

[[require]]
name = "fixture_support"
path = "../support"

[[lean_lib]]
name = "Fixture"
''')
    support = package.parent / "support"
    support.mkdir()
    (support / "lakefile.toml").write_text('''name = "fixture_support"

[[lean_lib]]
name = "FixtureSupport"
''')
    (support / "lake-manifest.json").write_text(json.dumps({
        "version": "1.3.0", "packagesDir": ".lake/packages", "packages": [],
        "name": "fixture_support", "lakeDir": ".lake", "fixedToolchain": False,
    }))
    (support / "FixtureSupport.lean").write_text("def FixtureSupport.base : Nat := 7\n")
    (model / "Base.lean").write_text("import FixtureSupport\n\ndef Fixture.base := FixtureSupport.base\n")
    (model / "Extra.lean").write_text("def Fixture.delta : Nat := 2\n")
    (model / "Reference.lean").write_text('''def Fixture.atLeast (n m : Nat) : Prop := n ≥ m

def Fixture.summary : Nat := 12
''')
    (root / "spec.rs").write_text('''pub type Threshold = u128;

#[verus_spec(out => ensures out == (left >= right))]
pub fn at_least(left: Threshold, right: Threshold) -> bool {
    left >= right
}
''')
    (root / "projection.txt").write_text("3\n")
    (link / "adapter.py").write_text('''IMPORTS = ("Fixture.Extra",)
LINKS = (("scalar.link_summary", "scalar.summary", "Fixture.summary"),)
AREA_SHAPES = {"scalar": {"Threshold": ("Nat", (), {})}}


def generate(read):
    extra = int(read("projection.txt"))
    return f"namespace scalar\\ndef summary : Nat := Fixture.base + Fixture.delta + {extra}\\nend scalar\\n"
''')
    (area / "specs.json").write_text(json.dumps({"spec.rs": {"at_least": "Fixture.atLeast"}}))
    (area / "inventory.md").write_text("| `spec.rs` | `at_least` | `Fixture.atLeast` | Equivalence |\n")
    (area / "Equivalences.lean").write_text('''import Fixture.Portable.Verus
import Fixture.Reference

namespace Fixture.Portable.scalar

theorem link_at_least (n m : Nat) : at_least n m ↔ Fixture.atLeast n m := by
  rfl

theorem link_summary : summary = Fixture.summary := by
  rfl

end Fixture.Portable.scalar
''')
    (area / "controls.json").write_text(json.dumps([
        {"name": "fixture-verus", "file": "spec.rs", "theorem": "link_at_least",
         "find": "out == (left >= right)", "replace": "out == (left > right)"},
        {"name": "fixture-lean", "file": "proofs/model/Fixture/Reference.lean", "theorem": "link_at_least",
         "find": "n ≥ m", "replace": "n > m"},
        {"name": "fixture-generator", "file": "projection.txt", "theorem": "link_summary",
         "find": "3", "replace": "4"},
    ]))
    return link, package


def run_selftest(lake):
    with tempfile.TemporaryDirectory(prefix="verification-link-selftest-") as tmp:
        root = Path(tmp)
        link, package = write_fixture(root)
        command = [sys.executable, str(link / "run.py"), "--lake", lake,
                   "--package", str(package.relative_to(root)), "--namespace", "Fixture.Portable",
                   "--root-import", "Fixture.Base", "--generators", str(link / "adapter.py")]
        result = subprocess.run(command, cwd=root, text=True, capture_output=True, check=False)
        if result.returncode or "2 equivalences and 3 controls passed" not in result.stdout:
            raise ValueError(result.stdout + result.stderr)
        print(result.stdout, end="")
    print("Portable link self-test passed")
