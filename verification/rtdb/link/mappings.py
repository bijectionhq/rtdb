"""Representation mappings used by the translator.

Types and fields refer to Lean carriers. Equivalences.lean proves how those
carriers relate to the independently stated reference.
"""

SHAPES = {}


ENUMS = {
    "Comparison": ("Ordering", (), {
        "Less": (".lt", ()), "Equal": (".eq", ()), "Greater": (".gt", ()),
    }),
}
