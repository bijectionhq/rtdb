#!/usr/bin/env python3
"""Fixtures for `heal_controls.py`: what it repairs, what it refuses, and what it leaves alone in a register.

Each case commits a source with a control that matches, commits a change of the source and asks for the repair. This
file is the same in RTDB and Logkeeper. It runs git in temporary directories, and no compiler or prover.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import heal_controls as heal

SOURCE = "/".join(("crate", "src", "step.rs"))
REGISTER = "/".join(("verification", "verus", "sample", "area.json"))
QUIET = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
BASE = """/// Whether a write is due.
pub fn due(sent: u64, limit: u64) -> bool {
    let left = limit - sent;
    left > 1 && sent < limit
}

pub fn other(sent: u64) -> bool {
    sent == 0
}
"""


class Checkout:
    def __init__(self, directory):
        self.root = Path(directory).resolve()
        self.root.mkdir(exist_ok=True)
        self.git("init", "-q", "-b", "main")

    def git(self, *args):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", *args],
                       cwd=self.root, check=True, capture_output=True, env=QUIET)

    def write(self, path, text):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", "change")

    def register(self, *edits, path=REGISTER, **more):
        self.write(path, json.dumps({"controls": {"flip": {"mutate": list(edits), **more}}}, indent=2) + "\n")


class HealTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.checkout = Checkout(directory.name)

    def after(self, versions, find, replace, source=SOURCE, commit_last=True):
        """The one finding for an edit that matched `versions[0]`, or None when nothing drifted."""
        self.checkout.register({"file": source, "find": find, "replace": replace})
        for index, text in enumerate(versions):
            self.checkout.write(source, text)
            if commit_last or index < len(versions) - 1:
                self.checkout.commit()
        findings, self.texts, _ = heal.survey(self.checkout.root)
        self.assertLessEqual(len(findings), 1)
        return findings[0] if findings else None

    def healed(self, finding, find, replace, *kinds):
        self.assertEqual(finding["state"], heal.HEALED, finding.get("reason"))
        edit = {"find": finding["find"], "replace": finding["replace"], **finding["repair"]}
        self.assertEqual((edit["find"], edit["replace"]), (find, replace))
        self.assertEqual(set(finding["kinds"]), set(kinds))

    def refused(self, finding, reason):
        self.assertIsNotNone(finding)
        self.assertEqual(finding["state"], heal.MANUAL, finding.get("repair"))
        self.assertIn(reason, finding["reason"])
        self.assertEqual(self.texts, {})

    # ---- Repairs

    def test_a_control_that_matches_is_left_alone(self):
        self.assertIsNone(self.after([BASE, BASE.replace("sent == 0", "sent == 1")], "left > 1", "left > 0"))

    def test_a_reformatted_expression(self):
        finding = self.after([BASE, BASE.replace("left > 1 && sent", "left > 1\n        && sent")],
                             "left > 1 && sent < limit", "left > 1 && sent <= limit")
        self.healed(finding, "left > 1\n        && sent < limit", "left > 1\n        && sent <= limit", "layout")

    def test_a_renamed_local(self):
        finding = self.after([BASE, BASE.replace("left", "rest")], "left > 1", "left > 0")
        self.healed(finding, "rest > 1", "rest > 0", "rename")
        self.assertEqual(finding["renames"], {"left": "rest"})

    def test_a_rename_reaches_the_replacement(self):
        finding = self.after([BASE, BASE.replace("sent", "used")], "sent < limit", "limit < sent")
        self.healed(finding, "used < limit", "limit < used", "rename")

    def test_a_field_renamed_in_another_file(self):
        types = "crate/src/types.rs"
        self.checkout.write(types, "pub struct Row {\n    pub at: u64,\n    pub end: u64,\n}\n")
        body = "pub fn live(row: &Row) -> bool {\n    row.at < row.end\n}\n"
        self.checkout.register({"file": SOURCE, "find": "row.at < row.end", "replace": "row.at <= row.end"})
        self.checkout.write(SOURCE, body)
        self.checkout.commit()
        self.checkout.write(types, "pub struct Row {\n    pub at: u64,\n    pub until: u64,\n}\n")
        self.checkout.write(SOURCE, body.replace("row.end", "row.until"))
        self.checkout.commit()
        (finding,), _, _ = heal.survey(self.checkout.root)
        self.healed(finding, "row.at < row.until", "row.at <= row.until", "rename")

    def test_a_changed_neighbour_statement(self):
        finding = self.after([BASE, BASE.replace("limit - sent;", "limit.saturating_sub(sent);")],
                             "limit - sent;\n    left > 1 && sent < limit", "limit - sent;\n    left > 0 && sent < limit")
        self.healed(finding, "left > 1 && sent < limit", "left > 0 && sent < limit", "context")

    def test_a_text_that_another_function_now_repeats(self):
        finding = self.after([BASE, BASE.replace("sent == 0", "left > 1")], "left > 1", "left > 0")
        self.assertEqual(finding["state"], heal.HEALED, finding.get("reason"))
        edit = finding["repair"]
        text = (self.checkout.root / SOURCE).read_text()
        self.assertEqual(text.count(edit["find"]), 1)
        self.assertIn("left > 0 && sent < limit", text.replace(edit["find"], edit["replace"]))

    def test_a_deletion(self):
        finding = self.after([BASE, BASE.replace("left", "rest")], "left > 1 && ", "")
        self.assertEqual(finding["state"], heal.HEALED, finding.get("reason"))
        text = (self.checkout.root / SOURCE).read_text()
        self.assertIn("\n    sent < limit\n", text.replace(finding["repair"]["find"], finding["repair"].get("replace", "")))

    def test_several_changes_in_a_row(self):
        second = BASE.replace("left", "rest")
        third = second.replace("rest > 1 && sent", "rest > 1\n        && sent")
        finding = self.after([BASE, second, third], "left > 1 && sent < limit", "left > 0 && sent < limit")
        self.healed(finding, "rest > 1\n        && sent < limit", "rest > 0\n        && sent < limit", "rename", "layout")

    def test_a_change_that_is_not_committed(self):
        finding = self.after([BASE, BASE.replace("left", "rest")], "left > 1", "left > 0", commit_last=False)
        self.healed(finding, "rest > 1", "rest > 0", "rename")

    def test_an_insertion_at_the_end_of_a_line(self):
        # The core of an insertion once had no width, and so belonged to the declaration below it.
        source = "verification/lean/Place.lean"
        before = ("def gives (own : Nat) (given : List Nat) (offered : Nat) : List Nat :=\n"
                  "  if offered = own then given ++ [offered] else given\n\ninductive Given : Prop where\n  | opened : Given\n")
        finding = self.after([before, before.replace("given", "held")], "if offered = own then given ++ [offered] else given",
                             "if offered = own then given ++ [offered] else given ++ [offered]", source)
        self.healed(finding, "if offered = own then held ++ [offered] else held",
                    "if offered = own then held ++ [offered] else held ++ [offered]", "rename")

    # ---- Refusals

    def test_a_changed_operator(self):
        self.refused(self.after([BASE, BASE.replace("left > 1", "left >= 1")], "left > 1", "left > 0"), "was itself changed")

    def test_a_changed_number(self):
        self.refused(self.after([BASE, BASE.replace("left > 1", "left > 2")], "left > 1", "left > 0"), "was itself changed")

    def test_an_added_condition(self):
        self.refused(self.after([BASE, BASE.replace("left > 1 && sent < limit", "left > 1 && sent  < limit && limit > 0")],
                                "sent < limit", "sent <= limit"), "extended")

    def test_another_value_in_the_same_place(self):
        # `limit` still stands in the function, so this is not a rename.
        self.refused(self.after([BASE, BASE.replace("sent < limit", "sent < left")], "sent < limit", "sent <= limit"),
                     "so it is another value")

    def test_a_new_name_without_a_declaration(self):
        before = "pub fn live(row: &Row) -> bool {\n    row.at < row.end\n}\n"
        self.refused(self.after([before, before.replace("row.end", "row.start")], "row.at < row.end", "row.at <= row.end"),
                     "no declaration was renamed")

    def test_a_field_of_a_literal_is_no_declaration(self):
        before = "pub fn make(x: u64) -> Row {\n    Row { first: x, last: 0 }\n}\n"
        self.refused(self.after([before, before.replace("first", "middle")], "first: x", "first: 0"), "no declaration was renamed")

    def test_a_statement_that_was_doubled_in_its_function(self):
        self.refused(self.after([BASE.replace("    left > 1", "    note(sent);\n    left > 1"),
                                 BASE.replace("    left > 1", "    note(sent);\n    note(sent);\n    left > 1")],
                                "note(sent)", "note(0)"), "occurs 2 times")

    def test_a_removed_function(self):
        self.refused(self.after([BASE, BASE[BASE.index("pub fn other"):]], "left > 1", "left > 0"), "`due` was removed")

    def test_a_source_that_became_the_defect(self):
        self.refused(self.after([BASE, BASE.replace("left > 1", "left > 0")], "left > 1", "left > 0"), "HOLDS THE DEFECT ITSELF")

    def test_a_find_that_never_matched(self):
        self.refused(self.after([BASE, BASE], "left > 7", "left > 0"), "no version of the file")

    def test_a_moved_file(self):
        self.after([BASE], "left > 1", "left > 0")
        self.checkout.git("mv", SOURCE, "crate/src/moved.rs")
        self.checkout.commit()
        (finding,), self.texts, _ = heal.survey(self.checkout.root)
        self.refused(finding, "renamed to crate/src/moved.rs")

    def test_an_edit_of_a_comment(self):
        self.refused(self.after([BASE, BASE.replace("a write is due", "the write is due")], "a write is due", "no write is due"),
                     "quotes no code")

    def test_one_refused_edit_holds_the_whole_control(self):
        self.checkout.register({"file": SOURCE, "find": "left > 1", "replace": "left > 0"},
                               {"file": SOURCE, "find": "sent == 0", "replace": "true"})
        self.checkout.write(SOURCE, BASE)
        self.checkout.commit()
        self.checkout.write(SOURCE, BASE.replace("left", "rest").replace("sent == 0", "sent != 0"))
        self.checkout.commit()
        findings, texts, _ = heal.survey(self.checkout.root)
        self.assertEqual([finding["state"] for finding in findings], [heal.MANUAL] * 2)
        self.assertEqual(texts, {})

    # ---- Upstream sources

    def test_a_pinned_upstream_source(self):
        for name in heal.UPSTREAMS:
            with self.subTest(name), tempfile.TemporaryDirectory() as home:
                checkout, clone = Checkout(Path(home, "rtdb")), Checkout(Path(home, name))
                clone.write("geometry/src/step.rs", BASE)
                clone.commit()
                pin = subprocess.run(["git", "rev-parse", "HEAD"], cwd=clone.root, check=True, capture_output=True,
                                     text=True, env=QUIET).stdout.strip()
                clone.write("geometry/src/step.rs", "")
                clone.commit()

                def survey(file, find, revision=pin):
                    checkout.write("Cargo.lock", f'source = "git+https://example.invalid/{name}.git?rev={revision}#{revision}"\n')
                    checkout.register({"file": f"{name}/{file}", "find": find, "replace": "true"})
                    findings, _, counts = heal.survey(checkout.root, repair=False)
                    return [finding["drift"] for finding in findings], counts["upstream edits not read"]

                self.assertEqual(survey("geometry/src/step.rs", "left > 1"), ([], 0))
                self.assertEqual(survey("geometry/src/step.rs", "left > 7"), (["find matches 0 times"], 0))
                self.assertEqual(survey("geometry/src/gone.rs", "left > 1"), (["geometry/src/gone.rs is missing"], 0))
                self.assertEqual(survey("geometry/src/step.rs", "left > 1", "0" * 40), ([], 1))

    # ---- Registers

    def test_a_rewrite_changes_one_string_only(self):
        for ascii_only in (True, False):
            text = json.dumps({"a": [{"find": "x ≤ 1", "replace": "y"}, {"find": "x ≤ 1"}], "n": [1, None, {}], "≤": "≤"},
                              ensure_ascii=ascii_only, indent=1)
            changed = heal.rewrite(text, {("a", 1, "find"): 'z ≤ "2"\n'})
            document = json.loads(text)
            document["a"][1]["find"] = 'z ≤ "2"\n'
            self.assertEqual(changed, json.dumps(document, ensure_ascii=ascii_only, indent=1))

    def test_each_form_of_a_register(self):
        edit = {"file": "a.rs", "find": "x", "replace": "y"}
        bare = {"find": "x", "replace": "y"}
        forms = {
            "list of controls": ([{**edit, "name": "one"}, {**edit, "name": "two"}], [("one", 1), ("two", 1)]),
            "area": ({"controls": {"one": {"mutate": [edit, edit]}}}, [("one", 2)]),
            "in place": ({"crates": {"crates/a": {"one": edit}}}, [("one", 1)]),
            "planted": ({"units": {"u": {"compile_fail": {"one": {"plant": [edit]}}}}}, [("plant", 1)]),
            "one file": ([{"name": "one", "file": "a.rs", "edits": [bare, bare]}], [("one", 2)]),
            "fixture": ([{"name": "one", "fixture": edit, "mutate": [edit]}], [("one", 2)]),
        }
        for form, (document, expected) in forms.items():
            with self.subTest(form):
                controls = list(heal.controls_in("verification/x/controls.json", document))
                self.assertEqual([(control.name, len(control.edits)) for control in controls], expected)
                self.assertTrue(all(edit["file"] == "a.rs" for control in controls for _, edit in control.edits))
        (control,) = heal.controls_in("verification/x/controls.json", [{**bare, "name": "one"}])
        self.assertEqual(control.edits[0][1]["file"], "verification/x/Equivalences.lean")

    def test_the_modes(self):
        self.after([BASE, BASE.replace("left", "rest")], "left > 1", "left > 0")
        root = ["--root", str(self.checkout.root)]
        register = self.checkout.root / REGISTER
        before = register.read_text()

        def run(*args):
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                return heal.main([*args, *root]), output.getvalue()

        self.assertEqual(run("--check")[0], 1)
        status, output = run("--dry-run", "--json")
        self.assertEqual((status, json.loads(output)["findings"][0]["state"]), (1, heal.HEALED))
        self.assertEqual(register.read_text(), before)
        self.assertEqual(run("--apply")[0], 0)
        self.assertEqual(register.read_text(), before.replace("left", "rest"))
        self.assertEqual(run("--check")[0], 0)


if __name__ == "__main__":
    unittest.main()
