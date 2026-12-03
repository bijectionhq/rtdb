import RTDB.Reclaim.Native

namespace RTDB.Reclaim.Native.Controls

open Lean (Json toJson)

private def repeated (digit : Char) : String := String.ofList (List.replicate 64 digit)
private def database := repeated 'a'
private def producer := repeated 'b'
private def content := repeated 'c'

private def object (digest : String := content) (sequence : Nat := 7) : Json :=
  Json.mkObj [("name", Json.mkObj [("object", Json.mkObj
      [("producer", toJson producer), ("sequence", toJson sequence)])]),
    ("digest", toJson digest)]

private def key (generation : Nat := 3) : Json :=
  Json.mkObj [("name", Json.mkObj [("key", Json.mkObj
      [("domain", toJson database), ("generation", toJson generation)])]),
    ("digest", Json.null)]

private def event (sequence : Nat) (kind : String) (payload : List (String × Json)) : String :=
  "RTDB_DST " ++ (Json.mkObj
    ([("seq", toJson sequence), ("event", toJson kind), ("schema_version", toJson (1 : Nat)),
      ("database", toJson database)] ++ payload)).compress

private def cas (sequence expected epoch head : Nat) (change : String)
    (grants : List Json := []) (outcome : String := "committed")
    (fields : List (String × Json) := []) : String :=
  event sequence "reclamation_cas"
    ([("expected_revision", toJson expected), ("replacement_revision", toJson (expected + 1)),
      ("epoch", toJson epoch), ("head", toJson head),
      ("change", toJson change), ("outcome", toJson outcome), ("grants", toJson grants)] ++ fields)

private def trimReplica (sequence expected head through : Nat) : String :=
  cas sequence expected 2 head "trim_replica" (fields :=
    [("trim", Json.mkObj [("replica", Json.mkObj [("through", toJson through)])])])

private def trimSource (sequence expected head : Nat) (kind : String) (time : Int)
    (ordinal : Nat) : String :=
  let name := if kind == "external" then [("id", toJson "source")] else []
  let identity := Json.mkObj ([("kind", toJson kind)] ++ name)
  let point := Json.mkObj [("time", toJson time), ("ordinal", toJson ordinal)]
  cas sequence expected 2 head "trim_source" (fields :=
    [("trim", Json.mkObj [("source", Json.mkObj [("identity", identity), ("through", point)])])])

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

private def headAt10 := [cas 1 0 2 0 "install", cas 2 1 2 10 "advance_head"]

#guard (checkRows (headAt10 ++ [trimReplica 3 2 10 10, trimReplica 4 3 10 10,
  trimSource 5 4 10 "source" 12 3, trimSource 6 5 10 "external" (-1) 7,
  trimSource 7 6 10 "source" 13 0])).isOk

#guard rejects (headAt10 ++ [trimReplica 3 2 10 11])
  "replica trim regresses or exceeds the applied head"

#guard rejects (headAt10 ++ [trimReplica 3 2 10 8, trimReplica 4 3 10 7])
  "replica trim regresses or exceeds the applied head"

#guard rejects (headAt10 ++ [trimSource 3 2 10 "external" (-1) 6,
  trimSource 4 3 10 "external" (-1) 5]) "source trim regresses for that source"

#guard rejects (headAt10 ++ [trimSource 3 2 10 "source" 0 (2 ^ 64)])
  "source trim coordinate is out of range"

#guard rejects (headAt10 ++ [trimReplica 3 2 11 8])
  "mutation disagrees with the applied head"

private def counterLimit : Nat := 2 ^ 64

#guard (let max := counterLimit - 1
  let obj := object (sequence := max)
  let gen := key max
  checkRows [cas 1 0 max 0 "install", cas 2 1 max max "advance_head",
    cas 3 2 max max "grant" [obj, gen], confirm (max - 3) obj, confirm (max - 2) gen,
    cas (max - 1) 3 max max "settle" [obj], cas max 4 max max "settle" [gen]]).isOk

#guard rejects [cas counterLimit 0 2 0 "install"] "seq is out of range"

#guard rejects [cas 1 counterLimit 2 0 "install"] "expected_revision is out of range"

#guard rejects [cas 1 (counterLimit - 1) 2 0 "install"] "replacement_revision is out of range"

#guard rejects [cas 1 0 counterLimit 0 "install"] "epoch is out of range"

#guard rejects [cas 1 0 2 0 "install", cas 2 1 2 counterLimit "advance_head"] "head is out of range"

#guard rejects (headAt10 ++ [trimReplica 3 2 10 counterLimit]) "through is out of range"

#guard rejects [cas 1 0 2 0 "install",
  cas 2 1 2 0 "grant" [object (sequence := counterLimit)]] "sequence is out of range"

#guard rejects [cas 1 0 2 0 "install", cas 2 1 2 0 "grant" [key counterLimit]]
  "generation is out of range"

#guard rejects [cas 1 0 2 0 "install", cas 2 1 2 0 "grant" [object],
  reportGrant 3 counterLimit] "revision is out of range"

private def sessionCAS (sequence expected : Nat) (change : String) (renewal observed : Option Nat)
    (cuts : List Cuts) (identity : String := producer) (outcome : String := "committed") : String :=
  let intervals := cuts.map fun cut =>
    Json.mkObj [("first", toJson cut.first), ("last", toJson cut.last)]
  let fields := [("identity", toJson identity), ("renewal_revision", toJson renewal),
    ("observed_renewal_revision", toJson observed), ("cuts", toJson intervals)]
  cas sequence expected 2 10 change (outcome := outcome) (fields := [("session", Json.mkObj fields)])

private def suffixAt4 : List Cuts := [⟨4, none⟩]
private def replacementCuts : List Cuts := [⟨4, some 4⟩, ⟨7, none⟩]
private def registered := headAt10 ++ [sessionCAS 3 2 "register_session" (some 3) none suffixAt4]

#guard (checkRows (registered ++ [
  sessionCAS 4 3 "register_session" (some 4) none suffixAt4 (repeated 'f'),
  sessionCAS 5 4 "replace_session" (some 5) none replacementCuts,
  sessionCAS 6 5 "fence_session" (some 5) none replacementCuts,
  sessionCAS 7 6 "renew_session" (some 7) none replacementCuts,
  sessionCAS 8 7 "expire_session" none (some 7) [],
  sessionCAS 9 8 "fence_session" none none [],
  sessionCAS 10 9 "renew_session" (some 10) none suffixAt4 (repeated 'f')])).isOk

#guard (checkRows (registered ++ [
  sessionCAS 4 3 "replace_session" (some 4) none replacementCuts (outcome := "conflict"),
  sessionCAS 5 3 "expire_session" none (some 3) []])).isOk

#guard rejects (registered ++ [sessionCAS 4 3 "replace_session" (some 4) none replacementCuts,
  sessionCAS 5 4 "expire_session" none (some 3) []]) "session expiry compares an old renewal"

#guard rejects (registered ++ [sessionCAS 4 3 "fence_session" (some 3) none replacementCuts])
  "session fence changes the committed session"

#guard rejects (registered ++ [sessionCAS 4 3 "renew_session" (some 4) none replacementCuts])
  "session renewal changes coverage"

#guard rejects (registered ++ [sessionCAS 4 3 "renew_session" (some 3) none suffixAt4])
  "session renewal is not the committed revision"

#guard rejects (registered ++ [sessionCAS 4 3 "expire_session" none (some 3) [],
  sessionCAS 5 4 "register_session" (some 5) none suffixAt4]) "session incarnation was already registered"

#guard rejects (headAt10 ++ [sessionCAS 3 2 "replace_session" (some 3) none replacementCuts])
  "session replacement lacks an active registration"

#guard rejects (registered ++ [sessionCAS 4 3 "replace_session" (some 4) none [⟨11, none⟩]])
  "session coverage exceeds the committed head"

#guard rejects (registered ++ [sessionCAS 4 3 "replace_session" (some 4) none [⟨2, none⟩]])
  "session replacement regresses the suffix"

#guard rejects (registered ++ [sessionCAS 4 3 "replace_session" (some 4) none
  [⟨5, some 5⟩, ⟨4, some 4⟩, ⟨7, none⟩]])
  "session coverage is not a suffix with ordered exact cuts"

#guard rejects (registered ++ [sessionCAS 4 3 "replace_session" (some 4) none [⟨4, some 6⟩, ⟨7, none⟩]])
  "session coverage is not a suffix with ordered exact cuts"

#guard rejects (headAt10 ++ [sessionCAS 3 2 "register_session" (some 3) none replacementCuts])
  "session registration requires one suffix"

#guard rejects (headAt10 ++ [sessionCAS 3 2 "register_session" (some 3) none [⟨6, some 5⟩]])
  "session cut interval is out of range"

private def half (digit : Char) : String := String.ofList (List.replicate 32 digit)

#guard rejects (headAt10 ++ [sessionCAS 3 2 "register_session" (some 3) none suffixAt4 (half '0' ++ half 'e'),
  sessionCAS 4 3 "expire_session" none (some 3) [] (half 'e')]) "wrong identity width"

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

private def slot (sequence : Nat) (kind : String) (session : String := repeated 'e')
    (coordinate : Nat := 0) : String :=
  event sequence kind [("session", toJson session), ("slot_sequence", toJson coordinate)]

private def slotAdmitted := [cas 1 0 2 0 "install", slot 2 "reclamation_local_admit"]

#guard (checkRows (slotAdmitted ++ [slot 3 "reclamation_local_admit" (repeated 'f'),
  slot 4 "reclamation_io_begin", slot 5 "reclamation_local_close" (repeated 'f'),
  slot 6 "reclamation_local_drop" (repeated 'f'), slot 7 "reclamation_local_close",
  slot 8 "reclamation_io_drain", slot 9 "reclamation_local_drop"])).isOk

#guard rejects (slotAdmitted ++ [slot 3 "reclamation_io_begin", slot 4 "reclamation_local_close",
  slot 5 "reclamation_local_drop"]) "invalid local slot transition at observation 5"

#guard rejects (slotAdmitted ++ [slot 3 "reclamation_local_close", slot 4 "reclamation_io_begin"])
  "invalid local slot transition at observation 4"

#guard rejects (slotAdmitted ++ [slot 3 "reclamation_io_begin",
  slot 4 "reclamation_local_admit" (repeated 'f'), slot 5 "reclamation_io_drain" (repeated 'f')])
  "invalid local slot transition at observation 5"

#guard rejects (slotAdmitted ++ [slot 3 "reclamation_local_close", slot 4 "reclamation_local_drop",
  slot 5 "reclamation_local_admit"]) "invalid local slot transition at observation 5"

#guard !(checkRows [cas 1 0 2 0 "install", "RTDB_DST malformed"]).isOk

#guard rejects [cas 1 0 2 0 "install", event 2 "reclamation_settled" []]
  "unknown reclamation observation"

#guard (checkRows [cas 1 0 2 0 "install", event 2 "publish-checkpoint" []]).isOk

private def terminalFields (position : Nat) (terminalDigest : String) : List (String × Json) :=
  [("incarnation", toJson database), ("final_position", toJson position),
    ("last_record_digest", toJson content), ("terminal_digest", toJson terminalDigest)]

private def disposalArm (sequence expected : Nat) (deadline : Int) (acknowledged : Bool)
    (identity : String := producer) (position : Nat := 10) (attempt : Nat := 0) : String :=
  let terminal := Json.mkObj (terminalFields position identity ++
    [("attempt", toJson attempt), ("deadline_micros", toJson deadline), ("acknowledged", toJson acknowledged)])
  cas sequence expected 2 10 "erasure_disposal_arm" (fields := [("terminal", terminal)])

private def disposal (sequence expected epoch readback : Nat) (deadline appliedAt : Int)
    (identity : String := producer) (position : Nat := 10) : String :=
  let terminal := Json.mkObj (terminalFields position identity ++
    [("acknowledged_deadline_micros", toJson deadline), ("applied_at_micros", toJson appliedAt),
      ("arm_readback_revision", toJson readback)])
  cas sequence expected epoch 10 "erasure_dispose" (fields := [("terminal", terminal)])

private def armedTerminal := headAt10 ++ [disposalArm 3 2 20 false, disposalArm 4 3 20 true]

#guard (checkRows (armedTerminal ++ [cas 5 4 3 10 "install", disposal 6 5 3 5 20 20,
  cas 7 6 4 10 "install", cas 8 7 4 10 "release_fork", cas 9 8 4 10 "grant" [object],
  confirm 10 object, cas 11 9 4 10 "settle" [object]])).isOk

#guard rejects (headAt10 ++ [disposal 3 2 2 2 20 20]) "terminal disposal lacks a committed arm"

#guard rejects (headAt10 ++ [disposalArm 3 2 20 false, disposal 4 3 2 3 20 20])
  "terminal disposal lacks an acknowledged deadline"

#guard rejects (headAt10 ++ [disposalArm 3 2 20 false (position := 9),
  disposalArm 4 3 20 true (position := 9), disposal 5 4 2 4 20 20 (position := 9)])
  "terminal disposal disagrees with the applied head"

#guard rejects (armedTerminal ++ [cas 5 4 3 10 "install", disposal 6 5 3 4 20 20])
  "terminal disposal uses a stale arm readback"

#guard rejects (armedTerminal ++ [disposal 5 4 2 4 20 20 (repeated 'e')])
  "terminal disposal changes the acknowledged arm"

#guard rejects (headAt10 ++ [(disposalArm 3 2 20 false).replace
  ("\"incarnation\":\"" ++ database) ("\"incarnation\":\"" ++ half 'a')]) "wrong identity width"

#guard rejects (armedTerminal ++ [disposal 5 4 2 4 19 20])
  "terminal disposal changes the acknowledged arm"

#guard rejects (armedTerminal ++ [disposal 5 4 2 4 20 19])
  "terminal disposal precedes the deadline"

#guard rejects (headAt10 ++ [disposalArm 3 2 20 true])
  "terminal acknowledgement lacks a committed proposal"

#guard rejects (headAt10 ++ [disposalArm 3 2 20 false, disposalArm 4 3 21 true])
  "terminal acknowledgement differs from the current proposal"

#guard rejects (headAt10 ++ [disposalArm 3 2 20 false, disposalArm 4 3 20 false (attempt := 1),
  disposalArm 5 4 20 true]) "terminal acknowledgement differs from the current proposal"

#guard rejects (armedTerminal ++ [disposalArm 5 4 21 false])
  "terminal arm replaces an acknowledged deadline"

#guard (checkRows (headAt10 ++ [disposalArm 3 2 20 false, disposalArm 4 3 21 false (attempt := 1),
  disposalArm 5 4 21 true (attempt := 1), disposal 6 5 2 5 21 21])).isOk

#guard rejects (armedTerminal ++ [cas 5 4 2 10 "release_fork"])
  "terminal fork release lacks a disposed ledger"

#guard rejects (armedTerminal ++ [disposal 5 4 2 4 20 20, cas 6 5 2 11 "advance_head"])
  "active mutation follows terminal disposal"

private def coveredSlot (sequence revision cut : Nat) (session : String := producer) : String :=
  event sequence "reclamation_local_admit"
    [("session", toJson session), ("slot_sequence", toJson (0 : Nat)),
      ("coverage_revision", toJson revision), ("cut", toJson cut)]

#guard (checkRows (registered ++ [coveredSlot 4 3 4])).isOk

#guard (checkRows (registered ++ [coveredSlot 4 3 5, slot 5 "reclamation_local_close" producer,
  slot 6 "reclamation_local_drop" producer, sessionCAS 7 3 "replace_session" (some 4) none replacementCuts])).isOk

private def annotatedSlot (sequence : Nat) (kind : String) (fields : List (String × Json)) : String :=
  event sequence kind ([("session", toJson producer), ("slot_sequence", toJson (0 : Nat))] ++ fields)

#guard (checkRows (registered ++ [annotatedSlot 4 "reclamation_local_admit" [("cut", toJson (4 : Nat))]])).isOk
#guard rejects (registered ++ [annotatedSlot 4 "reclamation_local_admit" [("cut", toJson counterLimit)]])
  "cut is out of range"
#guard rejects (registered ++ [annotatedSlot 4 "reclamation_local_admit" [("coverage_revision", toJson (3 : Nat))]])
  "local coverage revision requires its cut"
#guard rejects (registered ++ [coveredSlot 4 3 4, annotatedSlot 5 "reclamation_io_begin"
  [("cut", toJson (4 : Nat)), ("coverage_revision", toJson (3 : Nat))]])
  "coverage fields are only valid on local admission"
#guard rejects (registered ++ [coveredSlot 4 3 4, annotatedSlot 5 "reclamation_io_begin" [("cut", toJson (4 : Nat))]])
  "coverage fields are only valid on local admission"

#guard (checkRows (registered ++ [sessionCAS 4 3 "replace_session" (some 4) none replacementCuts,
  coveredSlot 5 4 4])).isOk

#guard rejects (registered ++ [sessionCAS 4 3 "replace_session" (some 4) none replacementCuts,
  coveredSlot 5 4 5]) "local admission lies outside its committed coverage"

#guard (checkRows (registered ++ [cas 4 3 2 11 "advance_head", coveredSlot 5 4 11])).isOk
#guard rejects (registered ++ [cas 4 3 2 11 "advance_head", coveredSlot 5 3 11])
  "local admission lies outside its committed coverage"

#guard rejects (registered ++ [coveredSlot 4 3 4 (repeated 'e')])
  "local admission lacks an active session at its revision"

#guard rejects (registered ++ [sessionCAS 4 3 "expire_session" none (some 3) [], coveredSlot 5 4 4])
  "local admission lacks an active session at its revision"

#guard rejects (registered ++ [coveredSlot 4 4 4]) "local admission cites an absent ledger revision"

#guard rejects (registered ++ [coveredSlot 4 counterLimit 4]) "coverage_revision is out of range"

end RTDB.Reclaim.Native.Controls
