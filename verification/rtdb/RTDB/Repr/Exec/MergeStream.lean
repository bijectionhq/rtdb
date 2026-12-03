import RTDB.Repr.Events

namespace RTDB.Repr.Exec.MergeStream

inductive Operation where
  | put
  | delete
  | redacted
  | erase
  | inherited (exclusiveBound : Nat)
  deriving DecidableEq

structure Input where
  iid : Nat
  position : Nat
  system : Int
  ordinal : Nat
  lower : Int
  upper : Int
  operation : Operation

structure Output where
  disposition : String
  coverage : Nat
  recency : Option Int

def highestTime : Int := 9_223_372_036_854_775_807

def older (before after : Input) : Bool :=
  before.system < after.system || (before.system == after.system && before.ordinal < after.ordinal)

def erase (input : Input) : Bool :=
  match input.operation with
  | .erase | .inherited _ => true
  | _ => false

abbrev belowErasePosition (position bound : Nat) : Prop := position < bound

def masked (inputs : List Input) (input : Input) : Bool :=
  inputs.any fun marker =>
    marker.iid == input.iid && older input marker &&
      match marker.operation with
      | .erase => true
      | .inherited bound => decide (belowErasePosition input.position bound)
      | _ => false

def cellBoundaries (input : Input) (newer : List Input) : List Int :=
  [input.lower, input.upper] ++ newer.flatMap fun event =>
    let lower := max input.lower event.lower
    let upper := min input.upper event.upper
    if lower < upper then [lower, upper] else []

def adjacent : List Int → List (Int × Int)
  | lower :: upper :: rest =>
    if lower < upper then (lower, upper) :: adjacent (upper :: rest) else adjacent (upper :: rest)
  | _ => []

def visibleCells (input : Input) (newer : List Input) (floor : Int) : List (Int × Int × Int) :=
  (adjacent (cellBoundaries input newer).mergeSort).filterMap fun (lower, upper) =>
    let systemTo := newer.foldl (fun stop event =>
      if event.lower ≤ lower ∧ lower < event.upper then min stop event.system else stop) highestTime
    if max floor input.system < systemTo then some (lower, upper, systemTo) else none

def coverage (cells : List (Int × Int × Int)) : Nat :=
  (List.range 6).foldl (fun bits (point : Nat) =>
    if cells.any (fun (lower, upper, _) => lower ≤ (point : Int) && (point : Int) < upper)
    then bits + 2 ^ point else bits) 0

def emit (inputs : List Input) (input : Input) (floor : Int) (dropMarkers : Option Nat) : Output :=
  if erase input then
    if dropMarkers.any (input.position ≤ ·) then ⟨"elided", 0, none⟩
    else ⟨"current", 63, some highestTime⟩
  else if masked inputs input then ⟨"masked", 0, none⟩
  else
    let later := inputs.filter fun event =>
      event.iid == input.iid && older input event && !erase event && !masked inputs event
    let cells := visibleCells input later floor
    match (cells.map fun (_, upper, systemTo) => min upper systemTo).max? with
    | none => ⟨"invisible", 0, none⟩
    | some bound =>
      let bound := max input.system bound
      ⟨if bound == highestTime then "current" else "historical", coverage cells, some bound⟩

def generate (seed : Nat) : List Input :=
  (List.range 4).flatMap fun iid =>
    (List.range 6).reverse.flatMap fun index =>
      [1, 0].map fun operation =>
        let position := index + 1
        let code := (seed * 7 + position * 11 + iid * 13 + operation * 5) % 17
        let lower := (seed * 3 + position + iid + operation) % 5
        let upper := lower + 1 + (seed + position * 2 + iid + operation) % (6 - lower)
        let kind :=
          if code == 0 then Operation.erase
          else if code == 1 && 1 < position then .inherited (position - 1)
          else if code == 2 then .redacted
          else if code < 8 then .delete
          else .put
        ⟨iid, position, (2 * position : Int) - 7, iid * 2 + operation,
          if code == 0 || code == 1 && 1 < position then -9_223_372_036_854_775_808 else lower,
          if code == 0 || code == 1 && 1 < position then highestTime else upper, kind⟩

def operationFields : Operation → List String
  | .put => ["put", "-"]
  | .delete => ["delete", "-"]
  | .redacted => ["redacted", "-"]
  | .erase => ["erase", "-"]
  | .inherited bound => ["inherited", toString bound]

def formatInput (input : Input) : List String :=
  [toString input.iid, toString input.position, toString input.system, toString input.ordinal,
    toString input.lower, toString input.upper] ++ operationFields input.operation

def render (seed : Nat) : List String :=
  let inputs := generate seed
  let floor := ((seed % 5 : Nat) : Int) - 3
  let dropMarkers := if seed % 2 == 0 then some (seed % 4) else none
  inputs.map fun input =>
    let output := emit inputs input floor dropMarkers
    String.intercalate "\t" ([toString seed, toString floor, dropMarkers.elim "-" toString] ++
      formatInput input ++ [output.disposition, toString output.coverage, output.recency.elim "-" toString])

def fixture (seeds : Nat := 16) : String := String.intercalate "\n" ((List.range seeds).flatMap render) ++ "\n"

end RTDB.Repr.Exec.MergeStream
