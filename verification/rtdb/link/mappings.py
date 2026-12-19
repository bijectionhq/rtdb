"""Representation mappings used by the translator.

Types and fields refer to Lean carriers. Equivalences.lean proves how those
carriers relate to the independently stated reference.
"""

from translate import ty

IMPORTS = ("Logkeeper.Fold",)

SHAPES = {}


ENUMS = {
    "Comparison": ("Ordering", (), {
        "Less": (".lt", ()), "Equal": (".eq", ()), "Greater": (".gt", ()),
    }),
    "PageProgress": ("Logkeeper.Fold.Fold.PageProgress", (), {
        "Complete": (".complete", ()), "Fetch": (".fetch", (ty("u64"),)),
        "Unavailable": (".unavailable", ()),
    }),
    "TrimProgress": ("Logkeeper.Fold.Fold.TrimProgress", (), {
        "RetainPrefix": (".retainPrefix", ()), "Restart": (".restart", ()),
        "Unavailable": (".unavailable", ()),
    }),
}
