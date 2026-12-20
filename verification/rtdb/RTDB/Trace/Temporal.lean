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
  let expected := capturedAnswer relevant input.basis window
  let computed := fold (relevant.mergeSort newestFirst) input.basis meets window
  match computed with
  | .error _ => throw s!"temporal fold refused the captured history at case {test}"
  | .ok actual =>
    if expected != actual then throw s!"temporal reference and fold disagree at case {test}"
  let header := fields (if range then "range" else "point")
    [toString input.basis.cut, toString input.basis.seen, toString input.basis.cap,
      toString input.iid, toString window.valid.lo, toString window.valid.hi,
      toString window.system.lo, toString window.system.hi, if window.clampValid then "1" else "0"]
  let expectedFields := expected.map rowFields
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

/-- The time cases. The seven `explicit` cases are retired with e8fb8ba837 (`TimeReq::Explicit` deleted). -/
private def timeFixtures : List String :=
  [timeFields none (some 0) (.observed tMin),
    timeFields none none (.observed tMax),
    timeFields (some 10) (some 0) (.observed 9),
    timeFields (some 10) (some 2) (.hint 30 18),
    timeFields (some 22) (some 2) (.hint 30 18),
    timeFields (some 10) none (.hint 30 18),
    timeFields (some (tMax - 2)) (some 0) (.observed 0),
    timeFields (some (tMax - 1)) (some 0) (.observed 0),
    timeFields (some (tMax - 2)) none (.hint tMax 0)]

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

private theorem nextSeed_sound (seed : Nat) : nextSeed seed < 2 ^ 64 :=
  Nat.mod_lt _ (by decide)

private theorem scenario_sound (seed test : Nat) (range : Bool) :
    (scenario seed test range).iid < 2 ∧ (scenario seed test range).events.length = 8 ∧
    (scenario seed test range).basis.seen = 41 := by
  refine ⟨Nat.mod_lt _ (by decide), ?_, ?_⟩
  · simp only [scenario, List.length_append, List.length_cons, List.length_nil]
    split <;> rfl
  · cases range <;> rfl

private theorem fields_sound (tag field : String) (rest : List String) :
    fields tag (field :: rest) = tag ++ "\t" ++ String.intercalate "\t" (field :: rest) :=
  String.intercalate_cons_cons

private theorem eventFields_sound (e : TraceEvent) :
    ∃ tag rest, eventFields e = fields tag (toString e.ordinal :: toString e.iid :: rest) ∧
      (tag = "erase" ∨ tag = "erase-before" ↔ e.op.isErase = true) := by
  cases h : e.op with
  | put v s =>
    exact ⟨"put", [toString s.lo, toString s.hi, toString v], by simp [eventFields, h], by simp [Operation.isErase]⟩
  | delete s =>
    exact ⟨"delete", [toString s.lo, toString s.hi], by simp [eventFields, h], by simp [Operation.isErase]⟩
  | erase => exact ⟨"erase", [], by simp [eventFields, h], by simp [Operation.isErase]⟩
  | eraseBefore t =>
    exact ⟨"erase-before", [toString t], by simp [eventFields, h], by simp [Operation.isErase]⟩

private theorem historyFields_sound (es : List TraceEvent) (previous : Option Int) :
    es.length ≤ (historyFields previous es).length ∧
      (historyFields previous es).length ≤ 2 * es.length := by
  induction es generalizing previous with
  | nil => simp [historyFields]
  | cons e tail ih =>
    specialize ih (some e.time)
    simp only [historyFields, List.length_append, List.length_cons]
    split <;> simp only [List.length_cons, List.length_nil] <;> omega

private theorem rowFields_sound (r : Row Nat Int) :
    ∃ suffix, rowFields r = "expect-row\t" ++ (toString r.iid ++ "\t" ++ (toString r.time ++ "\t" ++
      (toString r.ordinal ++ "\t" ++ suffix))) := by
  unfold rowFields fields
  rw [String.intercalate_cons_cons, String.intercalate_cons_cons,
    String.intercalate_cons_cons, String.intercalate_cons_cons]
  exact ⟨_, rfl⟩

/-- A successful trace cannot print expected rows when the executable
    fold refused, or when it computed a different projected list. -/
private theorem render_sound {test : Nat} {range : Bool} {input : Scenario} {text : String}
    (printed : render test range input = .ok text) :
    let relevant := input.events.filter (fun e => e.iid == input.iid)
    fold (relevant.mergeSort newestFirst) input.basis (· == input.iid) input.window =
      .ok (capturedAnswer relevant input.basis input.window) := by
  dsimp only [render] at printed
  dsimp only
  cases computed : fold ((input.events.filter (fun e => e.iid == input.iid)).mergeSort newestFirst)
      input.basis (· == input.iid) input.window with
  | error failure => rw [computed] at printed; contradiction
  | ok actual =>
    rw [computed] at printed
    by_cases same : capturedAnswer (input.events.filter (fun e => e.iid == input.iid))
        input.basis input.window = actual
    · rw [same]
    · simp [same] at printed
      contradiction

private theorem refusalName_sound (reason : TimeRefusal) :
    refusalName reason = "exhausted" ↔ reason = .exhausted := by
  cases reason <;> simp [refusalName]

private theorem timeFields_sound {previous : Option Int} {lead : Option Nat} {req : TimeReq}
    {reason : TimeRefusal} (refused : select lead previous req = .error reason) :
    ∃ context : List String, context.length = 5 ∧
      timeFields previous lead req = fields "time" (context ++ ["refused", refusalName reason]) := by
  cases req <;> simp only [timeFields, refused] <;> exact ⟨_, rfl, rfl⟩

private theorem timeFixtures_sound :
    timeFixtures.length = 9 ∧
    timeFields (some (tMax - 1)) (some 0) (.observed 0) ∈ timeFixtures := by
  exact ⟨rfl, by simp [timeFixtures]⟩

private theorem finish_fixture {result : Except String (Nat × List String)} {output : String}
    (ok : (do
      let state ← result
      pure (String.intercalate "\n" (state.2.reverse ++ timeFixtures) ++ "\n")) =
        (Except.ok output : Except String String)) :
    ∃ cases : List String, output = String.intercalate "\n" (cases ++ timeFixtures) ++ "\n" := by
  cases result with
  | error => contradiction
  | ok pair => cases ok; exact ⟨pair.2.reverse, rfl⟩

theorem fixture_sound {points ranges : Nat} {output : String} (ok : fixture points ranges = .ok output) :
    ∃ cases : List String, output = String.intercalate "\n" (cases ++ timeFixtures) ++ "\n" := by
  unfold fixture at ok
  dsimp only at ok
  exact finish_fixture ok

end RTDB.Trace.Temporal
