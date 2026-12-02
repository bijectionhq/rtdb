import RTDB.Reclaim.Native

namespace RTDB.Reclaim.Native.Controls

open Lean (Json toJson)

private def repeated (digit : Char) : String := String.ofList (List.replicate 64 digit)
private def database := repeated 'a'
private def producer := repeated 'b'
private def content := repeated 'c'

private def object (digest : String := content) : Json :=
  Json.mkObj [("name", Json.mkObj [("object", Json.mkObj
      [("producer", toJson producer), ("sequence", toJson (7 : Nat))])]),
    ("digest", toJson digest)]

private def key : Json :=
  Json.mkObj [("name", Json.mkObj [("key", Json.mkObj
      [("domain", toJson database), ("generation", toJson (3 : Nat))])]),
    ("digest", Json.null)]

private def event (sequence : Nat) (kind : String) (payload : List (String × Json)) : String :=
  "RTDB_DST " ++ (Json.mkObj
    ([("seq", toJson sequence), ("event", toJson kind), ("schema_version", toJson (1 : Nat)),
      ("database", toJson database)] ++ payload)).compress

private def cas (sequence expected epoch head : Nat) (change : String)
    (grants : List Json := []) (outcome : String := "committed") : String :=
  event sequence "reclamation_cas"
    [("expected_revision", toJson expected), ("replacement_revision", toJson (expected + 1)),
      ("epoch", toJson epoch), ("head", toJson head),
      ("change", toJson change), ("outcome", toJson outcome), ("grants", toJson grants)]

private def reportGrant (sequence revision : Nat) : String :=
  event sequence "reclamation_grant_readback"
    [("revision", toJson revision), ("grant", object)]

private def confirm (sequence : Nat) (identity : Json) : String :=
  event sequence "reclamation_delete_confirmed" [("grant", identity), ("outcome", toJson "absent")]

private def checkRows (rows : List String) : Except String Nat :=
  check (String.intercalate "\n" rows)

private def rejects (rows : List String) (reason : String) : Bool :=
  match checkRows rows with
  | .error problem => problem.endsWith reason
  | .ok _ => false

#guard (checkRows [cas 1 0 2 0 "install", cas 2 2 2 1 "grant" [object, key],
  cas 3 1 2 1 "advance_head", reportGrant 4 3, confirm 5 object,
  cas 6 3 2 1 "settle" [object], confirm 7 key, cas 8 4 2 1 "settle" [key]]).isOk

#guard (checkRows [cas 1 0 2 0 "install", reportGrant 2 2, confirm 3 object,
  cas 4 1 2 0 "grant" [object], cas 5 2 2 0 "settle" [object]]).isOk

#guard rejects [cas 1 0 2 0 "install", confirm 2 object, cas 3 1 2 0 "grant" [object]]
  "provider effect precedes its exact grant observation"

#guard rejects [cas 1 0 2 0 "install", cas 2 1 2 0 "grant" [object] "conflict", confirm 3 object]
  "provider effect precedes its exact grant observation"

#guard rejects [cas 1 0 2 0 "install", cas 2 1 2 0 "grant" [object], confirm 3 (object (repeated 'd'))]
  "provider effect precedes its exact grant observation"

#guard rejects [cas 1 0 2 0 "install", cas 2 1 2 0 "grant" [object], reportGrant 3 1]
  "readback has no exact committed grant at its revision"

#guard rejects [cas 1 0 2 0 "install", cas 2 1 2 0 "grant" [object],
  cas 3 2 2 0 "settle" [object], confirm 4 object]
  "settlement precedes its exact provider confirmation"

#guard rejects [cas 1 0 2 0 "install", cas 2 1 2 1 "advance_head" [] "unknown",
  cas 3 2 2 1 "grant" [object]]
  "committed revisions do not form a consecutive ledger history"

private def half (digit : Char) : String := String.ofList (List.replicate 32 digit)

private def legacyIds (row : String) : String :=
  (row.replace database (half 'a')).replace producer (half 'b')

private def liftedIds (row : String) : String :=
  (row.replace database (half '0' ++ half 'a')).replace producer (half '0' ++ half 'b')

#guard (checkRows [legacyIds (cas 1 0 2 0 "install"),
  legacyIds (cas 2 1 2 0 "grant" [object, key]), liftedIds (reportGrant 3 2),
  liftedIds (confirm 4 object), liftedIds (confirm 5 key),
  liftedIds (cas 6 2 2 0 "settle" [object]), liftedIds (cas 7 3 2 0 "settle" [key])]).isOk

#guard rejects [legacyIds (cas 1 0 2 0 "install"), legacyIds (cas 2 1 2 0 "grant" [object]),
  (liftedIds (confirm 3 object)).replace (half '0' ++ half 'b') (half 'b' ++ half '0')]
  "provider effect precedes its exact grant observation"

#guard !(checkRows [cas 1 0 2 0 "install", "RTDB_DST malformed"]).isOk

#guard rejects [cas 1 0 2 0 "install", event 2 "reclamation_settled" []]
  "unknown reclamation observation"

#guard (checkRows [cas 1 0 2 0 "install", event 2 "publish-checkpoint" []]).isOk

end RTDB.Reclaim.Native.Controls
