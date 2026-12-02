import Lean.Data.Json
import RTDB.Read.Ack
import RTDB.Recovery.Readiness
import RTDB.Recovery.Select

namespace RTDB.Recovery.Trace

open Lean
open RTDB.Recovery.Readiness (Verdict readiness)
open RTDB.Recovery.Select (AnnouncePosition bases)
open RTDB.Read.Ack (mayAcknowledge)

inductive Event where
  | append (atPosition : Nat)
  | announce (atPosition through : Nat)
  | install (announceAt target : Nat)
  | apply (atPosition : Nat)
  | duplicate (atPosition : Nat)
  | ack (atPosition durable : Nat) (readbackMatches : Bool)
  | ready (reported : String) (head target : Nat) (linearizable writer : Bool) (sealedMine : Option Nat)
  | trim (newFloor : Nat)
  deriving FromJson, ToJson

inductive Refusal
  | badAppend
  | invalidAnnouncement
  | unknownBase
  | lostAcknowledgement
  | invalidApply
  | invalidDuplicate
  | earlyAck
  | dishonestReadiness
  | uncoveredFloor
  deriving DecidableEq, Repr

structure State where
  head : Nat := 0
  cut : Nat := 0
  floor : Nat := 1
  acked : Nat := 0
  announces : List AnnouncePosition := []
  deriving Repr

def verdictName : Verdict → String
  | .regressed => "regressed"
  | .writable _ => "writable"
  | .fresh _ => "fresh"
  | .replaying _ _ => "replaying"
  | .atCut _ => "at-cut"

def step (state : State) (event : Event) : Except Refusal State :=
  match event with
  | .append atPosition =>
    if atPosition = state.head + 1 then .ok { state with head := atPosition }
    else .error .badAppend
  | .announce atPosition through =>
    if atPosition = state.head + 1 ∧ through ≤ state.cut then
      .ok { state with head := atPosition, announces := ⟨atPosition, through⟩ :: state.announces }
    else .error .invalidAnnouncement
  | .install announceAt target =>
    if target < state.acked then .error .lostAcknowledgement
    else if target ≤ state.head ∧ (bases state.floor state.head state.announces).any
      (fun ann => ann.atPosition == announceAt && ann.through ≤ target) then
      .ok { state with cut := target }
    else .error .unknownBase
  | .apply atPosition =>
    if atPosition = state.cut + 1 ∧ state.floor ≤ atPosition ∧ atPosition ≤ state.head then
      .ok { state with cut := atPosition }
    else .error .invalidApply
  | .duplicate atPosition =>
    if 0 < atPosition ∧ atPosition ≤ state.cut then .ok state else .error .invalidDuplicate
  | .ack atPosition durable readbackMatches =>
    if durable ≤ state.head ∧ mayAcknowledge atPosition durable state.cut readbackMatches then
      .ok { state with acked := max atPosition state.acked }
    else .error .earlyAck
  | .ready reported head target linearizable writer sealedMine =>
    if reported = verdictName (readiness state.cut head linearizable sealedMine target writer) then
      .ok state
    else .error .dishonestReadiness
  | .trim newFloor =>
    if state.floor ≤ newFloor ∧ !(bases newFloor state.head state.announces).isEmpty then
      .ok { state with floor := newFloor }
    else .error .uncoveredFloor

def verify (events : List Event) : Except Refusal State :=
  events.foldlM step {}

def run (input : String) : IO Unit := do
  if input.trimAscii.isEmpty then
    throw (IO.userError "the trace needs recovery events")
  let mut state : State := {}
  for (line, index) in (input.splitOn "\n").zipIdx 1 do
    unless line.trimAscii.isEmpty do
      let event : Except String Event := (Json.parse line).bind fromJson?
      match event with
      | .error reason => throw (IO.userError s!"line {index}: {reason}")
      | .ok event =>
        match step state event with
        | .error refusal => throw (IO.userError s!"line {index}: {repr refusal}")
        | .ok next => state := next
  IO.println s!"accepted recovery trace through {state.cut}"

end RTDB.Recovery.Trace
