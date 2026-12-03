import Lean.Data.Json
import RTDB.Reclaim.Name

namespace RTDB.Reclaim.NativeRepair

open Lean (Json FromJson)

structure Anchor where
  residence : String
  block : Nat
  boundary : Nat
  root : Digest
  inventory : Digest
  deriving DecidableEq, Repr

structure Target where
  invocation : String
  block : Nat
  boundary : Nat
  root : Digest
  deriving DecidableEq, Repr

inductive Event where
  | enrolled (anchor : Anchor)
  | verified (anchor : Anchor) (target : Target)
  | replayed (anchor : Anchor) (target : Target)
  deriving Repr

structure Observation where
  capture : Nat
  offset : Nat
  event : Event
  deriving Repr

private def observedBefore (observations : List Observation) (effect : Observation)
    (matchesEvent : Event → Bool) : Bool :=
  let witnesses := observations.filter (fun witness => matchesEvent witness.event)
  let sameCapture := witnesses.filter (fun witness => witness.capture == effect.capture)
  if sameCapture.isEmpty then !witnesses.isEmpty
  else sameCapture.any (fun witness => witness.offset < effect.offset)

private def matchesEnrollment (anchor : Anchor) : Event → Bool
  | .enrolled observed => decide (observed = anchor)
  | _ => false

private def matchesVerification (anchor : Anchor) (target : Target) : Event → Bool
  | .verified observed compared => decide (observed = anchor ∧ compared = target)
  | _ => false

private def contradictsVerification (anchor : Anchor) (target : Target) : Event → Bool
  | .verified otherAnchor otherTarget =>
      otherTarget.invocation == target.invocation &&
        decide (otherAnchor ≠ anchor ∨ otherTarget ≠ target)
  | _ => false

def verify (observations : List Observation) : Except String Nat := do
  let mut joined := 0
  for effect in observations do
    match effect.event with
    | .enrolled _ => pure ()
    | .verified anchor target =>
        unless observedBefore observations effect (matchesEnrollment anchor) do
          throw "repair verification lacks its durable enrollment"
        if observations.any (fun witness => contradictsVerification anchor target witness.event) then
          throw "the repair invocation changed its verified inventory or replay target"
        joined := joined + 1
    | .replayed anchor target =>
        unless observedBefore observations effect (matchesVerification anchor target) do
          throw "repair replay lacks its verified staged inventory"
        unless observedBefore observations effect (matchesEnrollment anchor) do
          throw "repair replay precedes its observed durable enrollment"
        joined := joined + 1
  pure joined

private def field [FromJson α] (row : Json) (name : String) : Except String α :=
  (row.getObjValAs? α name).mapError (fun error => s!"{name}: {error}")

private def decodePosition (row : Json) (name : String) : Except String Nat := do
  let value : Nat ← field row name
  unless value < 2 ^ 63 do throw s!"{name} exceeds the signed position range"
  pure value

private def decodeDigest (row : Json) (name : String) : Except String Digest := do
  let bytes : Array Nat ← field row name
  unless bytes.all (· < 256) do throw s!"{name} contains a value outside one byte"
  if size : bytes.size = 32 then
    pure ⟨bytes.map UInt8.ofNat, by simpa using size⟩
  else
    throw s!"{name} must contain 32 bytes"

private def decodeAnchor (row : Json) : Except String Anchor := do
  let residence : String ← field row "residence"
  unless !residence.isEmpty do throw "repair inventory has no residence"
  let inventory ← decodeDigest row "inventory"
  let observedInventory ← decodeDigest row "observed_inventory"
  unless inventory == observedInventory do
    throw "repair inventory differs from its enrolled primary"
  pure ⟨residence, ← decodePosition row "anchor_block", ← decodePosition row "anchor_boundary",
    ← decodeDigest row "anchor_root", inventory⟩

private def isHex (character : Char) : Bool :=
  character.isDigit || ('a' ≤ character && character ≤ 'f')

private def decodeTarget (anchor : Anchor) (row : Json) : Except String Target := do
  let invocation : String ← field row "invocation"
  let groups := invocation.splitOn "-"
  unless groups.map String.length == [8, 4, 4, 4, 12] &&
      groups.all (fun group => group.toList.all isHex) do
    throw "repair invocation is not a canonical UUID"
  let block ← decodePosition row "block"
  let boundary ← decodePosition row "boundary"
  unless block > anchor.block && boundary > anchor.boundary do
    throw "repair replay lacks its exact advancing target"
  pure ⟨invocation, block, boundary, ← decodeDigest row "root"⟩

private def decode (row : Json) : Except String (Option Event) := do
  match ← field row "event" with
  | "repair-inventory-enrolled" =>
      let .null ← row.getObjVal? "target"
        | throw "repair enrollment names a replay target"
      pure (some (.enrolled (← decodeAnchor row)))
  | "repair-inventory-verified" =>
      let anchor ← decodeAnchor row
      pure (some (.verified anchor (← decodeTarget anchor (← row.getObjVal? "target"))))
  | "repair-replayed" =>
      let anchor ← decodeAnchor row
      pure (some (.replayed anchor (← decodeTarget anchor (← row.getObjVal? "target"))))
  | _ => pure none

def check (captures : List String) : Except String Nat := do
  let mut observations := []
  for (input, capture) in captures.zipIdx do
    for (line, offset) in (input.splitOn "\n").zipIdx do
      unless line.trimAscii.isEmpty do
        let event ← ((Json.parse line).bind decode).mapError (fun problem =>
          s!"capture {capture + 1}, observation {offset + 1}: {problem}")
        if let some event := event then
          observations := ⟨capture, offset, event⟩ :: observations
  verify observations.reverse

end RTDB.Reclaim.NativeRepair
