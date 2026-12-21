"""Representation mappings used by the translator.

Types and fields refer to Lean carriers. Equivalences.lean proves how those
carriers relate to the independently stated reference.
"""

from translate import ty

IMPORTS = ("Logkeeper.Fold", "Logkeeper.WitnessedTime", "RTDB.Log.Port", "RTDB.Read.CutView", "RTDB.Read.SectionStatus")

SHAPES = {}


ENUMS = {
    "CutSelection": ("RTDB.Read.CutView.Selection", (), {
        "Admitted": (".admitted", ()), "Retired": (".retired", ()), "Ahead": (".ahead", ()),
    }),
    "SectionStatus": ("RTDB.Read.SectionStatus.Status", (), {
        "Advertised": (".advertised", ()), "Predates": (".predates", ()), "Missing": (".missing", ()),
    }),
    "Comparison": ("Ordering", (), {
        "Less": (".lt", ()), "Equal": (".eq", ()), "Greater": (".gt", ()),
    }),
    "PageProgress": ("Logkeeper.Fold.Fold.PageProgress", (), {
        "Complete": (".complete", ()), "Fetch": (".fetch", (ty("u64"),)),
        "Unavailable": (".unavailable", ()),
    }),
    "PageStart": ("RTDB.Log.Page.Start", (), {
        "Read": (".read", ()), "ProbeEnd": (".probeEnd", ()), "Trimmed": (".trimmed", ()),
        "Gap": (".gap", ()), "Corrupted": (".corrupted", ()),
    }),
    "TrimProgress": ("Logkeeper.Fold.Fold.TrimProgress", (), {
        "RetainPrefix": (".retainPrefix", ()), "Restart": (".restart", ()),
        "Unavailable": (".unavailable", ()),
    }),
}
