#!/usr/bin/env python3
"""What `stand_ins.py` calls a stand-in, on a small repository of its own."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import stand_ins  # noqa: E402

SHIPPED = "src/rule.rs"
OWN = "/".join(('verification', 'verus', 'a', 'proof.rs'))


def named(shipped: str, own: str) -> dict:
    """The items of the area that the shipped file `rule` names, as (item) -> text."""
    texts = {OWN: f'#[path = "../../../{SHIPPED}"]\nmod rule;\n{own}', SHIPPED: shipped}
    read = stand_ins.Texts(texts, True)
    index = stand_ins.area_index(OWN, read)
    out = {}
    for module in index.modules:
        if module.file != SHIPPED:
            continue
        for path in stand_ins.written(read.reader(SHIPPED)):
            for item in stand_ins.meant(index, path, module):
                if isinstance(item, stand_ins.ITEMS) and item.module.file == OWN:
                    out["::".join((*item.module.path, item.name))] = read.spelled(item)
    return out


def text(source: str, name: str) -> str:
    read = stand_ins.Texts({"x.rs": source}, False)
    tree = read.tree("x.rs")
    tree.module.file = "x.rs"
    return read.spelled(tree.module.items[name][0])


class Finding(unittest.TestCase):
    def test_an_import_that_the_area_defines_itself(self):
        found = named("use crate::hashing::Hashing;\npub fn f(h: Hashing) {}", "mod hashing { pub struct Hashing(Vec<u8>); }")
        self.assertEqual(found, {"hashing::Hashing": "struct Hashing ( Vec < u8 > ) ;"})

    def test_an_alias_of_a_path_is_what_it_names(self):
        found = named("use crate::Hashing;\npub fn f(h: Hashing) {}", "mod inner { pub struct Own; }\npub type Hashing = inner::Own;")
        self.assertEqual(set(found), {"inner::Own"})

    def test_an_alias_of_a_blank_stays(self):
        self.assertEqual(named("use crate::Seal;\npub fn f(s: Seal) {}", "pub type Seal = ();"), {"Seal": "type Seal = ( ) ;"})

    def test_what_the_shipped_file_defines_is_no_stand_in(self):
        self.assertEqual(named("pub struct Own;\npub fn f(h: Own) {}", "pub struct Other;"), {})


class Comparing(unittest.TestCase):
    def test_attributes_visibility_and_paths_say_nothing(self):
        self.assertEqual(text("#[derive(Clone)]\npub struct A { pub(crate) at: time::Stamp, }", "A"),
                         text("struct A { at: Stamp }", "A"))

    def test_a_semicolon_inside_a_type_ends_nothing(self):
        self.assertNotEqual(text("struct A([u8; 32]);", "A"), text("struct A([u8; 16]);", "A"))

    def test_another_body_is_another_text(self):
        self.assertNotEqual(text("fn f(a: u8) -> u8 { a }", "f"), text("fn f(a: u8) -> u8 { a + 1 }", "f"))


class Register(unittest.TestCase):
    KEY = ("/".join(('verification', 'verus', 'a', 'proof.rs')), "Seal")

    def judge(self, shown: str, row: dict | None, same=False) -> list[str]:
        entry = {"same": same, "text": shown, "real": {("src/seal.rs", "Seal", "struct Seal ( u8 ) ;")}}
        return stand_ins.refusals({self.KEY: entry}, {self.KEY: row} if row else {})

    def test_a_new_one_without_a_row_is_refused(self):
        self.assertEqual(len(self.judge("type Seal = ( ) ;", None)), 1)

    def test_a_row_is_enough(self):
        self.assertEqual(self.judge("type Seal = ( ) ;", {"class": "blank"}), [])

    def test_a_type_with_one_value_is_blank_and_nothing_else_is(self):
        for blank in ("type Seal = ( ) ;", "struct Seal ;", "struct Seal { } ", "struct Seal ( ( ) ) ;"):
            self.assertEqual(len(self.judge(blank.strip(), {"class": "carrier"})), 1, blank)
        self.assertEqual(len(self.judge("struct Seal ( u64 ) ;", {"class": "blank"})), 1)

    def test_a_copy_needs_no_row_and_keeps_none(self):
        self.assertEqual(self.judge("struct Seal ( u8 ) ;", None, same=True), [])
        self.assertEqual(len(self.judge("struct Seal ( u8 ) ;", {"class": "carrier"}, same=True)), 1)


class Counting(unittest.TestCase):
    ROW = {"path": SHIPPED, "line": 3, "name": "f", "status": "verified", "basis": "a,b"}
    FOUND = {("p", "X"): {"same": False}, ("p", "Y"): {"same": True}}

    def on(self, areas: dict, **row) -> int:
        return len(stand_ins.resting(self.FOUND, {(SHIPPED, 3): areas}, [{**self.ROW, **row}]))

    def test_one_area_with_the_real_item_is_enough(self):
        self.assertEqual(self.on({"a": {("p", "X")}}), 0)
        self.assertEqual(self.on({"a": {("p", "X")}, "b": {("p", "X")}}), 1)

    def test_a_copy_of_the_same_text_is_the_real_item(self):
        self.assertEqual(self.on({"a": {("p", "Y")}, "b": {("p", "Y")}}), 0)

    def test_an_open_function_does_not_count(self):
        self.assertEqual(self.on({"a": {("p", "X")}, "b": {("p", "X")}}, status="open"), 0)


if __name__ == "__main__":
    unittest.main()
