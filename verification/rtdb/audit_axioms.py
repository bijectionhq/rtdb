#!/usr/bin/env python3
"""Check RTDB's Lean declarations and module fences after a Lake build."""

import argparse
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

PACKAGE = Path(__file__).resolve().parent
BUILD = PACKAGE / ".lake/build/lib/lean"
CLOCK_TYPES = {"Micros", "Instant", "Rate", "RealTime"}
CLOCK_MODULES = {"RTDB.Serve.Lease", "RTDB.Serve.ScopedDelivery", "RTDB.Writer.Policy"}
TEMPORAL = "RTDB.Core.Temporal"
SYSTEM = "RTDB.System"
# Only the root collects both bridges. Log refinement builds on production, which builds on the contract.
CONTRACT = "RTDB.Contract"
PRODUCTION = "RTDB.Contract.Production"
LOG_REFINEMENT = "RTDB.Contract.LogRefinement"
# What the contract may not name: the log service below RTDB, how it stores and places data, and the internal model of
# the whole system. A word counts inside a longer name too, so `keeperQuorum` and `segment_end` are refused.
CONTRACT_WORDS = {"logkeeper", "keeper", "segment", "pool"}
CONTRACT_NAMES = {"Place", "PlaceClosure", "CellImage", "defaultMode"}
CONTRACT_GUARANTEE = re.compile(r"[gG](?:[1-9]|1[0-9]|20)")
# What leaves a statement of it without a proof that the kernel checks.
UNPROVED = {"sorry", "admit", "axiom", "native_decide", "sorryAx", "ofReduceBool", "opaque", "unsafe"}
NAME_WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+")
TEMPORAL_TERMS = re.compile(r"owned(?:write|tx|transaction|publication)|archiv|clockslot|fund(?:ed|ing)")
INSTALL = "RTDB.Reclaim.Concurrency"
MODULE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*")
TOKEN = re.compile(r"«[^»]+»|[\w][\w']*|\.|\S")
STEP_MODULES = {
    "RTDB.Erase.Exec", "RTDB.Reclaim.Exec",
    "RTDB.Recovery.Trace", "RTDB.Repr.Exec", "RTDB.Trace.Temporal",
}

AUDIT = """
open Lean in
run_cmd do
  let env ← getEnv
  let mut checked : Nat := 0
  let mut errors : Array String := #[]
  for (decl, info) in env.constants.toList do
    let some index := env.getModuleIdxFor? decl | continue
    let mod := env.header.moduleNames[index.toNat]!
    unless (`RTDB).isPrefixOf mod do continue
    checked := checked + 1
    let uses ← Lean.collectAxioms decl
    let extra := uses.filter fun n => n != `propext && n != `Classical.choice && n != `Quot.sound
    unless extra.isEmpty do
      errors := errors.push s!"{mod}: {decl} depends on forbidden axioms {extra}"
    let hasClock := #[`RTDB.Serve.Lease, `RTDB.Serve.ScopedDelivery, `RTDB.Writer.Policy].contains mod ||
      (mod != `RTDB.Liveness && (`RTDB.Liveness).isPrefixOf mod)
    for dependency in info.getUsedConstantsAsSet do
      let parts := dependency.toString.splitOn "."
      if !hasClock && parts.any (fun part => ["Micros", "Instant", "Rate", "RealTime"].contains part) then
        errors := errors.push s!"{mod}: {decl} uses forbidden clock type {dependency}"
      if mod == `RTDB.Writer.Session then
        let some source := env.getModuleIdxFor? dependency | continue
        let owner := env.header.moduleNames[source.toNat]!
        if (`RTDB.Reclaim).isPrefixOf owner then
          let install := parts.any fun part =>
            ["Install", "Installed", "install", "installEpoch", "install_epoch", "LedgerInstall"].contains part
          unless owner == `RTDB.Reclaim.Concurrency && install do
            errors := errors.push s!"{mod}: {decl} uses {dependency} outside the install interface"
  if checked == 0 then throwError "audited zero RTDB declarations"
  if !errors.isEmpty then throwError "{String.intercalate "\\n" errors.toList}"
  logInfo m!"Audited {checked} RTDB declarations"
"""

STEP_AUDIT = """
open Lean Elab Command in
run_cmd liftTermElabM do
  let env ← getEnv
  let mut checked : Nat := 0
  let mut errors : Array String := #[]
  for (decl, constant) in env.constants.toList do
    let .defnInfo info := constant | continue
    let some index := env.getModuleIdxFor? decl | continue
    let mod := env.header.moduleNames[index.toNat]!
    unless modules.contains mod do continue
    let name := privateToUserName decl
    if name.isInternalDetail || env.isProjectionFn decl || isNoncomputable env decl ||
        (← Meta.isInstance decl) then continue
    -- Generated eliminators and deriving helpers are definitions in the
    -- environment too. Identify their owner, never exempt a name alone.
    if isAuxRecursor env decl || isNoConfusion env decl then continue
    if let .str parent suffix := decl then
      if env.isConstructor parent && ["elim", "noConfusion"].contains suffix then continue
      if let some (.inductInfo _) := env.find? parent then
        if ["ctorIdx", "ctorElim"].contains suffix then continue
        if suffix == "ofNat" && (← isEnumType parent) then continue
      if suffix == "splitter" &&
          (Meta.isMatcherCore env parent || Meta.isMatcherCore env (privateToUserName parent)) then continue
      if ["repr", "beq", "decEq", "fromJson", "toJson"].contains suffix &&
          (← Meta.isInstance parent) then continue
    let executable ← Meta.forallTelescope info.type fun _ result => do
      return !result.isSort && !(← Meta.isProp result) &&
        !#[`IO, `BaseIO, `EIO].any result.getAppFn.isConstOf
    unless executable do continue
    checked := checked + 1
    let aliases := #[decl.appendAfter "_sound", decl.appendAfter "_fn_sound",
                     name.appendAfter "_sound", name.appendAfter "_fn_sound"]
    let sound := aliases.any fun theoremName =>
      match env.find? theoremName with
      | some (.thmInfo proof) => proof.type.getUsedConstantsAsSet.contains decl
      | _ => false
    unless sound do
      errors := errors.push s!"{mod}: {name} has no _sound or _fn_sound theorem that states a law about it"
  if checked == 0 then throwError "audited zero executable definitions"
  if !errors.isEmpty then throwError "{String.intercalate "\\n" (errors.toList.mergeSort (· ≤ ·))}"
  logInfo m!"Audited soundness theorem coverage for {checked} executable definitions"
"""


def within(module, root):
    return module == root or module.startswith(root + ".")


def lean_tokens(source):
    """Keep code identifiers, including quoted names, outside comments and string literals."""
    i = 0
    nesting = 0
    while i < len(source):
        if source.startswith("/-", i):
            nesting += 1
            i += 2
        elif nesting:
            if source.startswith("-/", i):
                nesting -= 1
                i += 2
            else:
                i += 1
        elif source.startswith("--", i):
            newline = source.find("\n", i)
            if newline == -1:
                return
            i = newline + 1
        elif source[i] == '"':
            i += 1
            while i < len(source) and source[i] != '"':
                i += 2 if source[i] == "\\" else 1
            i += 1
        elif source[i].isspace():
            i += 1
        else:
            match = TOKEN.match(source, i)
            yield match.group()
            i = match.end()


def imports(tokens):
    i = 0
    while i < len(tokens):
        if tokens[i] in {"module", "prelude", "public", "meta", "private"}:
            i += 1
            continue
        if tokens[i] != "import":
            return
        i += 1
        if i < len(tokens) and tokens[i] == "all":
            i += 1
        parts = [tokens[i].removeprefix("«").removesuffix("»")]
        i += 1
        while i + 1 < len(tokens) and tokens[i] == ".":
            parts.append(tokens[i + 1].removeprefix("«").removesuffix("»"))
            i += 2
        yield ".".join(parts)


def reachable(module, graph):
    pending = list(graph[module])
    seen = set()
    while pending:
        item = pending.pop()
        if item not in seen:
            seen.add(item)
            pending.extend(graph.get(item, ()))
    return seen


def hidden_from_the_contract(name):
    words = {word.lower().removesuffix("s") for word in NAME_WORD.findall(name)}
    return bool(words & CONTRACT_WORDS or name in CONTRACT_NAMES or CONTRACT_GUARANTEE.fullmatch(name))


def fence_errors(sources):
    tokens = {module: list(lean_tokens(source)) for module, source in sources.items()}
    graph = {module: list(imports(words)) for module, words in tokens.items()}
    violations = []
    for module, words in sorted(tokens.items()):
        closure = reachable(module, graph)
        forbidden = set()
        if module in {"RTDB.Writer.Safety", "RTDB.Multi.Activation"}:
            forbidden |= closure & {"RTDB.Writer.Policy"}
        if within(module, "RTDB.Erase"):
            forbidden |= {dep for dep in closure if within(dep, "RTDB.Multi")}
        if module == CONTRACT:
            forbidden |= closure - {"RTDB.System.Observations"}
        elif module == PRODUCTION:
            forbidden |= closure & {LOG_REFINEMENT}
        elif module not in {"RTDB", LOG_REFINEMENT}:
            forbidden |= closure & {CONTRACT, PRODUCTION, LOG_REFINEMENT}
            if not within(module, SYSTEM):
                forbidden |= {dep for dep in closure if within(dep, SYSTEM)}
        if module == "RTDB.Writer.Session":
            forbidden |= {dep for dep in graph[module] if within(dep, "RTDB.Reclaim") and dep != INSTALL}
            forbidden |= {dep for dep in closure if within(dep, "RTDB.Reclaim.Collector")}
        if within(module, TEMPORAL):
            forbidden |= {dep for dep in closure if TEMPORAL_TERMS.search(dep.lower().replace("_", ""))}
        violations.extend(f"{module}: forbidden import {dep}" for dep in sorted(forbidden))
        names = {word.removeprefix("«").removesuffix("»") for word in words}
        if module not in CLOCK_MODULES and not module.startswith("RTDB.Liveness."):
            violations.extend(f"{module}: forbidden clock type {name}" for name in sorted(names & CLOCK_TYPES))
        if within(module, TEMPORAL):
            terms = sorted(name for name in names if TEMPORAL_TERMS.search(name.lower().replace("_", "")))
            violations.extend(f"{module}: forbidden temporal dependency {name}" for name in terms)
        if module == CONTRACT:
            hidden = sorted(filter(hidden_from_the_contract, names))
            violations.extend(f"{module}: the contract may not name {name}" for name in hidden)
            violations.extend(f"{module}: the contract may not rest on {name}" for name in sorted(names & UNPROVED))
    return violations


def run_lean(*args, extra_path=None, capture_output=False):
    lake = os.environ.get("RTDB_LAKE") or str(Path.home() / ".elan/bin/lake")
    command = [lake, "env"]
    if extra_path is not None:
        command.extend([
            "/bin/sh", "-c", 'export LEAN_PATH="$1${LEAN_PATH:+:$LEAN_PATH}"; shift; exec lean "$@"',
            "lean-with-fixture", str(extra_path),
        ])
    else:
        command.append("lean")
    return subprocess.run(
        [*command, *map(str, args)], cwd=PACKAGE,
        check=False, capture_output=capture_output, text=True,
    )


def audit_declarations(modules, *, steps=False, extra_path=None, capture_output=False):
    if not modules:
        raise ValueError("no built RTDB modules to audit; run lake build first")
    with tempfile.TemporaryDirectory(prefix="rtdb-axioms-") as temp:
        program = Path(temp) / "Audit.lean"
        header = "import Lean\n" + "".join(f"import {module}\n" for module in modules)
        if steps:
            names = ", ".join(f"`{module}" for module in modules)
            program.write_text(header + f"private def modules : Array Lean.Name := #[{names}]\n" + STEP_AUDIT,
                               encoding="utf-8")
        else:
            program.write_text(header + AUDIT, encoding="utf-8")
        return run_lean(program, extra_path=extra_path, capture_output=capture_output)


class FenceTests(unittest.TestCase):
    def test_planted_sorry_fails_the_axiom_audit(self):
        with tempfile.TemporaryDirectory(prefix="rtdb-planted-sorry-") as temp:
            path = Path(temp) / "RTDB" / "PlantedSorry.lean"
            path.parent.mkdir()
            path.write_text("theorem plantedSorry : False := by sorry\n", encoding="utf-8")
            fixture = run_lean(
                f"--root={temp}", "-DwarningAsError=false", "-o", path.with_suffix(".olean"), path,
                capture_output=True,
            )
            self.assertEqual(fixture.returncode, 0, fixture.stdout + fixture.stderr)
            result = audit_declarations(["RTDB.PlantedSorry"], extra_path=temp, capture_output=True)
            diagnostic = result.stdout + result.stderr
            self.assertNotEqual(result.returncode, 0, diagnostic)
            self.assertIn("RTDB.PlantedSorry: plantedSorry depends on forbidden axioms", diagnostic)
            self.assertIn("sorryAx", diagnostic)

    def test_fold_rejects_micros(self):
        sources = {"RTDB.Core.Fold": "def sample (reading : Micros) := reading"}
        self.assertEqual(fence_errors(sources), ["RTDB.Core.Fold: forbidden clock type Micros"])

    def test_step_audit_requires_a_theorem_about_each_executable_definition(self):
        with tempfile.TemporaryDirectory(prefix="rtdb-step-soundness-") as temp:
            path = Path(temp) / "RTDB" / "StepSoundness.lean"
            path.parent.mkdir()
            path.write_text("""
namespace StepSoundness
inductive Example where
  | left | right
  deriving DecidableEq, Repr, BEq
def Handwritten.splitter (a : Nat) := a
def Handwritten.repr (a : Nat) := a
def relation (a b : Nat) : Prop := b = a + 1
def step (a : Nat) : Nat := a + 1
theorem step_fn_sound (a : Nat) : relation a (step a) := rfl
def launcher : IO Unit := pure ()
private def missing (a : Nat) : Nat := a * 2
def vacuous (a : Nat) : Nat := a
theorem vacuous_sound : True := trivial
end StepSoundness
""", encoding="utf-8")
            fixture = run_lean(f"--root={temp}", "-o", path.with_suffix(".olean"), path, capture_output=True)
            self.assertEqual(fixture.returncode, 0, fixture.stdout + fixture.stderr)
            result = audit_declarations(["RTDB.StepSoundness"], steps=True, extra_path=temp, capture_output=True)
            diagnostic = result.stdout + result.stderr
            self.assertNotEqual(result.returncode, 0, diagnostic)
            self.assertIn("StepSoundness.missing has no _sound or _fn_sound theorem", diagnostic)
            self.assertIn("StepSoundness.Handwritten.splitter has no", diagnostic)
            self.assertIn("StepSoundness.Handwritten.repr has no", diagnostic)
            self.assertNotIn("StepSoundness.Example.", diagnostic)
            self.assertNotIn("StepSoundness.inst", diagnostic)
            self.assertIn("StepSoundness.vacuous has no _sound or _fn_sound theorem", diagnostic)
            self.assertNotIn("StepSoundness.step has no", diagnostic)
            self.assertNotIn("StepSoundness.relation has no", diagnostic)
            self.assertNotIn("StepSoundness.launcher has no", diagnostic)

    def test_clock_types_ignore_docs_but_check_quoted_code_identifiers(self):
        sources = {
            "RTDB.Core.Time": '/- Micros /- Instant -/ -/def t := "Rate"\n#check «RealTime»',
            "RTDB.Writer.Policy": "def policy (sample : RealTime) := sample",
        }
        self.assertEqual(fence_errors(sources), ["RTDB.Core.Time: forbidden clock type RealTime"])

    def test_import_fences_follow_transitive_and_split_imports(self):
        sources = {
            "RTDB.Writer.Safety": "module\npublic import\n RTDB.Writer.Shared",
            "RTDB.Writer.Shared": "import RTDB.Writer.Policy",
            "RTDB.Erase.Ledger": "import RTDB.Erase.Wrapper",
            "RTDB.Erase.Wrapper": "meta import all RTDB.Multi.Activation",
            "RTDB.Writer.Session": "import RTDB.Reclaim.Concurrency\nimport RTDB.Reclaim.Policy",
        }
        self.assertEqual(fence_errors(sources), [
            "RTDB.Erase.Ledger: forbidden import RTDB.Multi.Activation",
            "RTDB.Erase.Wrapper: forbidden import RTDB.Multi.Activation",
            "RTDB.Writer.Safety: forbidden import RTDB.Writer.Policy",
            "RTDB.Writer.Session: forbidden import RTDB.Reclaim.Policy",
        ])

    def test_temporal_fence_checks_identifiers(self):
        sources = {"RTDB.Core.Temporal.Basis": "def archiveHistory := 0\n-- funding"}
        self.assertEqual(fence_errors(sources), [
            "RTDB.Core.Temporal.Basis: forbidden temporal dependency archiveHistory",
        ])

    def test_system_is_a_composition_boundary_without_clock_types(self):
        sources = {
            "RTDB": "import RTDB.System.Execution",
            "RTDB.System.Execution": "import RTDB.System.Units",
            "RTDB.System.Units": "import RTDB.Serve.Lease\ndef bridge (m : Micros) := m",
            "RTDB.Serve.Lease": "abbrev Micros := Nat",
            "RTDB.Liveness": "def bridge (t : Instant) := t",
            "RTDB.Liveness.Default": "def sample (t : Instant) := t",
            "RTDB.System.Params": "def sample (t : RealTime) := t",
            "RTDB.Core.Example": "import RTDB",
        }
        self.assertEqual(fence_errors(sources), [
            "RTDB.Core.Example: forbidden import RTDB.System.Execution",
            "RTDB.Core.Example: forbidden import RTDB.System.Units",
            "RTDB.Liveness: forbidden clock type Instant",
            "RTDB.System.Params: forbidden clock type RealTime",
            "RTDB.System.Units: forbidden clock type Micros",
        ])

    def test_the_contract_stands_above_every_layer(self):
        sources = {
            "RTDB": "import RTDB.Contract.Production",
            "RTDB.Contract.Production": "import RTDB.Contract\nimport RTDB.System.CommittedRead",
            "RTDB.Contract": "import RTDB.System.Observations",
            "RTDB.System.Run": "import RTDB.Contract",
            "RTDB.System.Adapter": "import RTDB.Contract.Production",
            "RTDB.Core.Example": "import RTDB.Contract",
        }
        self.assertEqual(fence_errors(sources), [
            "RTDB.Core.Example: forbidden import RTDB.Contract",
            "RTDB.Core.Example: forbidden import RTDB.System.Observations",
            "RTDB.System.Adapter: forbidden import RTDB.Contract",
            "RTDB.System.Adapter: forbidden import RTDB.Contract.Production",
            "RTDB.System.Run: forbidden import RTDB.Contract",
        ])

    def test_only_the_root_collects_log_refinement(self):
        sources = {
            "RTDB": "import RTDB.Contract.Production\nimport RTDB.Contract.LogRefinement",
            "RTDB.Contract.LogRefinement": "import RTDB.Contract.Production\nimport Logkeeper.WitnessedTime.Rounds",
            "RTDB.Contract.Production": "import RTDB.Contract\nimport RTDB.System.CommittedRead",
            "RTDB.Contract": "import RTDB.System.Observations",
            "RTDB.System.CommittedRead": "import Datum.Fold",
            "RTDB.System.Adapter": "import RTDB.Contract.LogRefinement",
        }
        self.assertEqual(fence_errors(sources), [
            "RTDB.System.Adapter: forbidden import RTDB.Contract",
            "RTDB.System.Adapter: forbidden import RTDB.Contract.LogRefinement",
            "RTDB.System.Adapter: forbidden import RTDB.Contract.Production",
        ])
        self.assertEqual(fence_errors({PRODUCTION: "import RTDB.Contract.LogRefinement"}), [
            "RTDB.Contract.Production: forbidden import RTDB.Contract.LogRefinement",
        ])

    def test_the_contract_cannot_import_datum(self):
        self.assertEqual(fence_errors({CONTRACT: "import Datum.Fold"}), [
            "RTDB.Contract: forbidden import Datum.Fold",
        ])

    def test_the_contract_cannot_reach_production_through_observations(self):
        sources = {
            "RTDB.Contract": "import RTDB.System.Observations",
            "RTDB.System.Observations": "import RTDB.Core.History",
        }
        self.assertEqual(fence_errors(sources), ["RTDB.Contract: forbidden import RTDB.Core.History"])

    def test_the_contract_names_nothing_internal(self):
        source = """
import Logkeeper.Contract
/-- No keeper, Segment or Pool, and no sorry. -/
def keeperQuorum (writer : Segments) (pool : Nat) := "PlaceClosure"
theorem G20 (place : Place) : segment_end = CellImage.defaultMode := by sorry
axiom g1 : PlaceClosure
theorem G21 (spool replaced : Nat) : True := trivial
"""
        self.assertEqual(fence_errors({"RTDB.Contract": source}), [
            "RTDB.Contract: forbidden import Logkeeper.Contract",
            *(f"RTDB.Contract: the contract may not name {name}" for name in (
                "CellImage", "G20", "Logkeeper", "Place", "PlaceClosure", "Segments", "defaultMode", "g1",
                "keeperQuorum", "pool", "segment_end")),
            "RTDB.Contract: the contract may not rest on axiom",
            "RTDB.Contract: the contract may not rest on sorry",
        ])
        self.assertEqual(fence_errors({"RTDB.Core.Example": source}), [])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selftest", action="store_true")
    parser.add_argument("--module", action="append", default=[], help="require a built module (repeatable)")
    parser.add_argument("--check-steps", nargs="*", metavar="MODULE",
                        help="require soundness theorems for the C.2 executable modules or a selected subset")
    args = parser.parse_args()
    if args.selftest:
        return not unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(FenceTests)).wasSuccessful()
    paths = sorted([PACKAGE / "RTDB.lean", *(PACKAGE / "RTDB").rglob("*.lean")])
    sources = {".".join(path.relative_to(PACKAGE).with_suffix("").parts): path for path in paths}
    if invalid := [module for module in sources if not MODULE_NAME.fullmatch(module)]:
        parser.error(f"unsupported module paths: {invalid}")
    failures = fence_errors({module: path.read_text(encoding="utf-8") for module, path in sources.items()})
    if failures:
        print("\n".join(failures))
        return 1
    modules = []
    for module, path in sources.items():
        compiled = BUILD / path.relative_to(PACKAGE).with_suffix(".olean")
        if compiled.is_file():
            modules.append(module)
    if missing := sorted(set(args.module) - set(modules)):
        parser.error(f"required modules missing oleans: {', '.join(missing)}")
    if args.check_steps is not None:
        selected = args.check_steps or sorted(STEP_MODULES | {module for module in sources if within(module, TEMPORAL)})
        if missing := sorted(set(selected) - set(modules)):
            parser.error(f"executable modules missing oleans: {', '.join(missing)}")
        return audit_declarations(selected, steps=True).returncode
    if skipped := sorted(set(sources) - set(modules)):
        print(f"Source fences only for unbuilt modules: {', '.join(skipped)}", flush=True)
    try:
        return audit_declarations(modules).returncode
    except (OSError, ValueError) as err:
        parser.error(str(err))


if __name__ == "__main__":
    raise SystemExit(main())
