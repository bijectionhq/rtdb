import RTDB.Reclaim.NativeCertificate

namespace RTDB.Reclaim.NativeCertificate.Controls

open Lean (Json toJson)

private def body : ByteArray := ⟨#[21, 22]⟩

private def checkedHash (observed : ByteArray) : IO Digest :=
  pure (if observed == ("rtdb.logkeeper/decision/v1".toUTF8.push 0 ++ body) then
    Vector.replicate 32 17 else Vector.replicate 32 0)

private def octets (length value : Nat) : Json := toJson (Array.replicate length value)
private def authority (through : Nat := 7) (epoch : Nat := 2) : List (String × Json) :=
  [("stream", toJson "owner/journal"), ("epoch", toJson epoch), ("ensemble", octets 32 19),
    ("through", toJson through), ("decision", octets 32 17)]

private def event (name : String) (fields : List (String × Json)) : String :=
  (Json.mkObj (("event", toJson name) :: fields)).compress

private def install (statement : List Nat := [21, 22]) (installers := ["one", "two"])
    (roster := ["one", "three", "two"]) : String :=
  event "certified-decision" (authority 7 2 ++ [("predecessor", toJson (4 : Int)),
    ("prefix_digest", octets 32 20), ("predecessor_digest", octets 32 1), ("statement", toJson statement),
    ("roster", toJson roster), ("quorum", toJson (2 : Nat)), ("voters", toJson (["one", "three"] : List String)),
    ("installers", toJson installers)])

private def readEvent (name : String) (through : Nat := 7) (attempt : Nat := 3) : String :=
  event name (("invocation", octets 16 attempt) :: authority through 2)

private def published := event "quorum-publication"
  (authority 7 2 ++ [("quorum", toJson (2 : Nat)), ("installed", toJson ([0, 1] : List Nat))])

private def receipt (through : Nat) : String := event "quorum-receipt" (authority through 2 ++
  [("decision_through", toJson (7 : Nat))])

private def checkpoint (cut writer : Nat) : String := event "publish-checkpoint"
  (authority cut 2 ++ [("writer_epoch", toJson writer)])

private def probe := readEvent "certified-read-index"
private def capture := readEvent "certified-catalog-capture"
private def answer := readEvent "certified-answer"

private def result (captures : List (List String)) : IO (Except String Nat) :=
  match decodeCaptures (captures.map (String.intercalate "\n")) with
  | .error problem => pure (.error problem)
  | .ok observations => verify observations checkedHash

private def accepts (captures : List (List String)) : IO Unit := do
  match ← result captures with
  | .ok 1 => pure ()
  | .ok count => throw (IO.userError s!"expected one certified answer, checked {count}")
  | .error problem => throw (IO.userError problem)

private def refuses (captures : List (List String)) (message : String) : IO Unit := do
  match ← result captures with
  | .error problem => unless problem.endsWith message do throw (IO.userError s!"{message}: {problem}")
  | .ok _ => throw (IO.userError s!"accepted a capture that should refuse: {message}")

#eval accepts [[install, published, receipt 3, probe, capture, answer, checkpoint 5 2]]
#eval accepts [[capture, answer], [checkpoint 5 2, probe, receipt 3], [install, published]]
#eval refuses [[published, install, probe, capture, answer]] "publication precedes its observed installation certificate"
#eval refuses [[published, install], [install]] "publication precedes its observed installation certificate"
#eval refuses [[install, receipt 3, published]] "append receipt precedes its observed quorum publication"
#eval refuses [[receipt 3, install], [published]] "append receipt precedes its observed installation certificate"
#eval refuses [[install, published, receipt 8]] "append receipt exceeds its observed quorum publication"
#eval refuses [[install [21, 23], probe, capture, answer]] "the portable statement belongs to another prefix"
#eval refuses [[install []]] "empty portable decision statement"
#eval refuses [[install [21, 22] ["one", "two"] ["", "one", "two"]]] "the decision has no intersecting authority roster"
#eval refuses [[install [21, 22] ["one", "one"], probe, capture, answer]] "the decision lacks its distinct physical-journal quorum"
#eval refuses [[install [21, 22] ["one", "two"] ["two", "one", "three"]]] "the decision has no intersecting authority roster"
#eval refuses [[install, checkpoint 8 2]] "checkpoint lacks its covering certified decision"
#eval refuses [[checkpoint 5 2, install]] "checkpoint lacks its covering certified decision"
#eval refuses [[install, checkpoint 5 3]] "checkpoint lacks its covering certified decision"
#eval refuses [[install, capture, probe, answer]] "catalog capture lacks its exact certified read probe"
#eval refuses [[capture, install], [probe]] "catalog capture precedes its observed installation certificate"
#eval refuses [[install, probe, answer]] "answer lacks its exact certified catalog capture"
#eval refuses [[install, answer, probe], [capture]] "answer precedes its observed certified read probe"
#eval refuses [[answer, install], [probe, capture]] "answer precedes its observed installation certificate"
#eval refuses [[install, probe, capture, readEvent "certified-answer" 6 3]] "a read probe changed its certified decision"
#eval refuses [[install, probe, readEvent "certified-catalog-capture" 7 0]] "certified read lacks its probe invocation"

end RTDB.Reclaim.NativeCertificate.Controls
