"""Representation mappings used by the translator.

Types and fields refer to Lean carriers. Equivalences.lean proves how those
carriers relate to the independently stated reference.
"""

from translate import ty

IMPORTS = ("Logkeeper.Fold", "Logkeeper.WitnessedTime", "RTDB.Log.Port", "RTDB.Read.CutView",
           "RTDB.Read.SectionStatus", "RTDB.Recovery.Cover", "RTDB.Recovery.Tail",
           "RTDB.Query.Relational", "RTDB.Query.Scoping", "RTDB.Query.Operators",
           "RTDB.Query.OuterJoin", "RTDB.Query.Binary64",
           "RTDB.Query.Aggregates", "RTDB.Query.Precedence")

SHAPES = {}


ENUMS = {
    "Pass": ("RTDB.Log.Retained.Pass", (), {
        "Target": (".target", (ty("u64"),)), "Probe": (".probe", ()), "Head": (".head", (ty("u64"),)),
    }),
    "Span": ("RTDB.Log.Retained.Span", (), {
        "Through": (".through", (ty("u64"),)), "Probe": (".probe", ()),
    }),
    "Continuation": ("RTDB.Log.Retained.Continuation", (), {
        "Next": (".next", (ty("Pass"),)), "Complete": (".complete", ()), "Gap": (".gap", ()),
    }),
    "CutSelection": ("RTDB.Read.CutView.Selection", (), {
        "Admitted": (".admitted", ()), "Retired": (".retired", ()), "Ahead": (".ahead", ()),
    }),
    "SectionStatus": ("RTDB.Read.SectionStatus.Status", (), {
        "Advertised": (".advertised", ()), "Predates": (".predates", ()), "Missing": (".missing", ()),
    }),
    "Comparison": ("RTDB.Query.Relational.RangeComparison", (), {
        "Eq": (".eq", ()), "Lt": (".lt", ()), "LtEq": (".le", ()), "Gt": (".gt", ()), "GtEq": (".ge", ()),
    }),
    "RangeCut": ("RTDB.Query.Relational.RangeCut", (), {
        "Nowhere": (".nowhere", ()), "Before": (".before", ()), "After": (".after", ()),
    }),
    "Order": ("Ordering", (), {
        "Less": (".lt", ()), "Equal": (".eq", ()), "Greater": (".gt", ()),
    }),
    "Lookup": ("RTDB.Query.Scoping.Lookup", (), {
        "Found": (".found", ()), "Missing": (".missing", ()), "Ambiguous": (".ambiguous", ()),
        "Ungrouped": (".ungrouped", ()),
    }),
    "Scoping": ("RTDB.Query.Scoping.Scoping", (), {
        "Next": (".next", ()), "Resolve": (".resolve", ()), "Refuse": (".refuse", ()),
    }),
    "NullEquality": ("RTDB.Query.Operators.NullEquality", (), {
        "Unknown": (".unknown", ()), "Grouped": (".grouped", ()),
    }),
    "Level": ("RTDB.Query.Precedence.Level", (), {
        "Or": (".or", ()), "And": (".and", ()), "Not": (".not", ()), "Comparison": (".comparison", ()),
        "Pattern": (".pattern", ()), "Bitwise": (".bitwise", ()), "Additive": (".additive", ()),
        "Multiplicative": (".multiplicative", ()), "Sign": (".sign", ()), "Json": (".json", ()),
        "Zone": (".zone", ()),
    }),
    "Kept": ("RTDB.Query.OuterJoin.Kept", (), {
        "Neither": (".neither", ()), "Left": (".left", ()), "Right": (".right", ()), "Both": (".both", ()),
        "Probe": (".probe", ()),
    }),
    "KeyFamily": ("RTDB.Query.OuterJoin.KeyFamily", (), {
        "Null": (".null", ()), "Bool": (".bool", ()), "Signed": (".signed", ()), "Float": (".float", ()),
        "Bytes": (".bytes", ()),
    }),
    "JoinKind": ("RTDB.Query.OuterJoin.JoinKind", (), {
        "Inner": (".inner", ()), "Left": (".left", ()), "Right": (".right", ()), "Full": (".full", ()),
        "Semi": (".semi", ()), "Anti": (".anti", ()), "Cross": (".cross", ()), "Single": (".single", ()),
    }),
    "Needed": ("RTDB.Query.OuterJoin.Needed", (), {
        "Existence": (".existence", ()), "RowSet": (".rowSet", ()), "Rows": (".rows", ()),
    }),
    "ApplyKind": ("RTDB.Query.OuterJoin.ApplyKind", (), {
        "Inner": (".inner", ()), "Left": (".left", ()), "Single": (".single", ()), "Semi": (".semi", ()),
        "Anti": (".anti", ()), "Mark": (".mark", ()), "Scalar": (".scalar", ()), "Exists": (".present", ()),
        "Pull": (".pull", ()), "PullMany": (".pullMany", ()), "LeftUnnest": (".leftUnnest", ()),
    }),
    "Tie": ("RTDB.Query.Arithmetic.Tie", (), {"Even": (".even", ()), "Away": (".away", ())}),
    "Preserved": ("RTDB.Query.OuterJoin.Preserved", (), {
        "Neither": (".neither", ()), "Left": (".left", ()), "Right": (".right", ()), "Both": (".both", ()),
    }),
    "Relation": ("RTDB.Query.Relational.Comparison", (), {
        "Eq": (".eq", ()), "NotEq": (".ne", ()), "Lt": (".lt", ()), "LtEq": (".le", ()),
        "Gt": (".gt", ()), "GtEq": (".ge", ()),
    }),
    "PageProgress": ("Logkeeper.Fold.Fold.PageProgress", (), {
        "Complete": (".complete", ()), "Fetch": (".fetch", (ty("u64"),)),
        "Unavailable": (".unavailable", ()),
    }),
    "PageStart": ("RTDB.Log.Page.Start", (), {
        "Read": (".read", ()), "ProbeEnd": (".probeEnd", ()), "Trimmed": (".trimmed", ()),
        "Gap": (".gap", ()), "Corrupted": (".corrupted", ()),
    }),
    "Delivery": ("RTDB.Recovery.Tail.RecordDelivery", ("T",), {
        "Record": (".record", (ty("T"), ty("Option", ty("u64")))),
        "Regressed": (".regressed", ()), "Gap": (".gap", ()), "Corrupted": (".torn", ()),
    }),
    "Resume": ("RTDB.Recovery.Tail.Resume", (), {
        "Regressed": (".regressed", ()), "Current": (".current", ()),
        "Verify": (".verify", ()), "Advance": (".advance", (ty("u64"),)),
    }),
    "TrimProgress": ("Logkeeper.Fold.Fold.TrimProgress", (), {
        "RetainPrefix": (".retainPrefix", ()), "Restart": (".restart", ()),
        "Unavailable": (".unavailable", ()),
    }),
    "Placement": ("RTDB.Recovery.Cover.Opening.Placement", (), {
        "Skip": (".skip", ()), "Gap": (".gap", ()),
        "Exact": (".exact", (ty("u64"), ty("bool"))), "Later": (".later", (ty("u64"), ty("bool"))),
    }),
    "Extent": ("RTDB.Recovery.Tail.Extent", (), {
        "Complete": (".complete", (ty("u64"),)), "Interrupted": (".interrupted", ()), "Gap": (".gap", ()),
    }),
}
