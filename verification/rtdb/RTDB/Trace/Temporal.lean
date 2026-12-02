import RTDB.Core.History.Time
import RTDB.Core.Temporal.Fold

namespace RTDB.Trace.Temporal

open RTDB.Core.Temporal
open RTDB.Core (Span tMin tMax)
open RTDB.Core.History.Time (TimeReq TimeRefusal select)

private abbrev TraceEvent := Event Nat Int

private structure Scenario where
  events : List TraceEvent
  basis : Basis
  window : Window
  iid : Nat

private def nextSeed (seed : Nat) : Nat :=
  (seed * 6364136223846793005 + 1442695040888963407) % (2 ^ 64)

private def scenario (seed : Nat) (test : Nat) (range : Bool) : Scenario :=
  let first := (seed / 2 ^ 33 : Nat) % 17
  let second := (nextSeed seed / 2 ^ 33) % 13
  let v := Int.ofNat first
  let w := Int.ofNat second
  let target := test / 4 % 2
  let eraseTarget := test / 8 % 2
  let erasure : List TraceEvent := if test % 7 == 0 then
    [⟨eraseTarget, ⟨32, 0⟩, .put 79 ⟨w, w + 12⟩⟩, ⟨eraseTarget, ⟨32, 1⟩, .erase⟩]
    else [⟨eraseTarget, ⟨32, 0⟩, .erase⟩, ⟨eraseTarget, ⟨32, 1⟩, .put 79 ⟨w, w + 12⟩⟩]
  let events : List TraceEvent :=
    [⟨0, ⟨10, 0⟩, .put 42 ⟨0, 24⟩⟩, ⟨1, ⟨10, 1⟩, .put 31 ⟨tMin, tMax⟩⟩,
      ⟨0, ⟨20, 0⟩, .put 56 ⟨v, v + 3⟩⟩, ⟨0, ⟨20, 1⟩, .put 71 ⟨v + 3, v + 6⟩⟩,
      ⟨1, ⟨20, 2⟩, .delete ⟨w, w + 4⟩⟩] ++ erasure ++ [⟨0, ⟨41, 0⟩, .put 93 ⟨v - 3, v + 10⟩⟩]
  let cut := if range then #[10, 20, 32, 41][test % 4]! else 41
  let seen := if range then 41 else cut
  let system : Span :=
    if range then ⟨0, if test % 8 < 4 then cut + 1 else min 25 (cut + 1)⟩
    else point (if test % 4 < 2 then 12 else 30)
  let valid := if range then ⟨w - 2, v + w + 10⟩ else point (v + w)
  ⟨events, ⟨cut, seen, system.hi⟩, ⟨valid, system, test % 3 == 0⟩, target⟩

private def fields (tag : String) (values : List String) : String :=
  String.intercalate "\t" (tag :: values)

private def eventFields (event : TraceEvent) : String :=
  let coordinate := [toString event.ordinal, toString event.iid]
  match event.op with
  | .put payload span =>
    fields "put" (coordinate ++ [toString span.lo, toString span.hi, toString payload])
  | .delete span => fields "delete" (coordinate ++ [toString span.lo, toString span.hi])
  | .erase => fields "erase" coordinate
  | .eraseBefore bound => fields "erase-before" (coordinate ++ [toString bound])

private def historyFields : Option Int → List TraceEvent → List String
  | _, [] => []
  | previous, event :: remaining =>
    let marker := if previous == some event.time then []
      else [fields "batch" [toString event.time]]
    marker ++ eventFields event :: historyFields (some event.time) remaining

private def rowFields (row : Row Nat Int) : String :=
  fields "expect-row" [toString row.iid, toString row.time, toString row.ordinal, toString row.value,
    toString row.valid.lo, toString row.valid.hi, toString row.system.lo, toString row.system.hi]

private def render (test : Nat) (range : Bool) (input : Scenario) : Except String String := do
  let window := input.window
  let meets := (· == input.iid)
  let relevant := input.events.filter (fun event => meets event.iid)
  let expected := answer relevant input.basis meets window
  let computed := fold (relevant.mergeSort newestFirst) input.basis meets window
  let equal := match expected, computed with
    | .error left, .error right => left == right
    | .ok left, .ok right => left == right
    | _, _ => false
  if !equal then
    throw s!"temporal reference and fold disagree at case {test}"
  let header := fields (if range then "range" else "point")
    [toString input.basis.cut, toString input.basis.seen, toString input.basis.cap,
      toString input.iid, toString window.valid.lo, toString window.valid.hi,
      toString window.system.lo, toString window.system.hi, if window.clampValid then "1" else "0"]
  let expectedFields := match expected with
    | .error .erasedUnderView => ["expect-refuse"]
    | .error .unsorted => ["expect-unsorted"]
    | .ok rows => rows.map rowFields
  return String.intercalate "\n" (fields "case" [toString test] ::
    historyFields none input.events ++ header :: expectedFields ++ ["end"])

private def refusalName : TimeRefusal → String
  | .notAfterPredecessor _ => "predecessor"
  | .leadsTooFar => "lead"
  | .exhausted => "exhausted"

private def timeFields (previous : Option Int) (lead : Option Nat) (request : TimeReq) : String :=
  let (kind, supplied) := match request with
    | .observed _ => ("observed", "-")
    | .hint hint _ => ("hint", toString hint)
    | .explicit requested _ => ("explicit", toString requested)
  let outcome := match select lead previous request with
    | .ok (time, .committed) => ["committed", toString time]
    | .ok (time, .aborted refusal) => ["aborted", toString time, refusalName refusal]
    | .error refusal => ["refused", refusalName refusal]
  fields "time" ([previous.elim "-" toString, kind, supplied, toString request.observation,
    lead.elim "-" toString] ++ outcome)

private def timeFixtures : List String :=
  [timeFields none (some 0) (.observed tMin),
    timeFields none none (.observed tMax),
    timeFields (some 10) (some 0) (.observed 9),
    timeFields (some 10) (some 2) (.hint 30 18),
    timeFields (some 22) (some 2) (.hint 30 18),
    timeFields (some 10) none (.hint 30 18),
    timeFields (some 10) (some 2) (.explicit 20 18),
    timeFields (some 10) (some 2) (.explicit 21 18),
    timeFields (some 20) (some 2) (.explicit 20 18),
    timeFields (some 20) (some 0) (.explicit 2000 18),
    timeFields none (some (2 ^ 64 - 1)) (.explicit (tMax - 1) tMin),
    timeFields (some (tMax - 2)) (some 0) (.observed 0),
    timeFields (some (tMax - 1)) (some 0) (.observed 0),
    timeFields (some (tMax - 2)) none (.hint tMax 0),
    timeFields (some (tMax - 2)) none (.explicit tMax 0),
    timeFields (some (tMax - 1)) none (.explicit tMax 0)]

def fixture (pointTraces : Nat := 4096) (rangeTraces : Nat := 1024) : Except String String := do
  let total := pointTraces + rangeTraces
  let mut seed := 0x52544442
  let mut output := ["temporal-v2"]
  for test in [:total] do
    seed := nextSeed seed
    let range := test >= pointTraces
    let input := scenario seed test range
    output := (← render test range input) :: output
  return String.intercalate "\n" (output.reverse ++ timeFixtures) ++ "\n"

end RTDB.Trace.Temporal
