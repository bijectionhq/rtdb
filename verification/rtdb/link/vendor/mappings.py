"""Representation mappings used by the translator.

Types and fields refer to Lean carriers. Area equivalences prove how those
carriers relate to the independently stated reference.
"""

# Explicit overrides for carriers that are already available in Lean.
SHAPES = {}


ENUMS = {
    "Comparison": ("Ordering", (), {
        "Less": (".lt", ()), "Equal": (".eq", ()), "Greater": (".gt", ()),
    }),
}
