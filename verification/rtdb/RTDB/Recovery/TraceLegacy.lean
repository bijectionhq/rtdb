import Lean.Data.Json

namespace RTDB.Recovery.TraceLegacy

open Lean

structure Checkpoint where
  block : Int
  boundary : Int
  root_sha256 : Option (List Nat)
  deriving FromJson

structure Revision where
  version : Nat
  scope : Json
  checkpoint : Option Checkpoint
  manifest : Option (List Nat)
  authorized_through : Option Int
  first_required : List Int
  deriving FromJson

structure Trace where
  revisions : List Revision
  retained_floors : List (Nat × Int)
  deriving FromJson

def validDigest (digest : Option (List Nat)) : Bool :=
  match digest with
  | none => false
  | some bytes => bytes.length == 32 && bytes.all (· ≤ 255)

def verify (trace : Trace) : Except String Unit := do
  let some first := trace.revisions.head? | throw "the trace needs directory revisions"
  if trace.retained_floors.isEmpty then
    throw "the trace needs observed log floors"
  if first.authorized_through.isSome then
    throw "the trace starts after a trim was authorized"
  let mut previousVersion := none
  let mut previousThrough : Int := -1
  let mut previousCheckpoint : Option Checkpoint := none
  let mut observed : List (Nat × Int) := []
  for record in trace.revisions do
    let through := record.authorized_through.getD (-1)
    if record.scope != first.scope then
      throw s!"revision {record.version} names a different replica journal"
    if let some previous := previousVersion then
      if record.version != previous + 1 then
        throw s!"revision {record.version} follows a gap"
    if let some checkpoint := record.checkpoint then
      let previousBlock := previousCheckpoint.map (·.block) |>.getD (-1)
      let previousBoundary := previousCheckpoint.map (·.boundary) |>.getD (-1)
      if checkpoint.block < previousBlock || checkpoint.boundary < previousBoundary then
        throw s!"revision {record.version} rewinds the checkpoint"
    else if previousCheckpoint.any (·.block ≥ 0) then
      throw s!"revision {record.version} discards its checkpoint"
    if through < previousThrough then
      throw s!"revision {record.version} rewinds the authorization"
    if record.first_required.any (· ≤ through) then
      throw s!"revision {record.version} overlaps an authorized trim and a replay hold"
    if previousThrough < through then
      let covered := record.checkpoint.any fun checkpoint =>
        validDigest checkpoint.root_sha256 && validDigest record.manifest && through < checkpoint.boundary
      if !covered then
        throw s!"revision {record.version} authorizes a trim without a covering manifest"
    previousVersion := some record.version
    previousThrough := through
    previousCheckpoint := record.checkpoint.or previousCheckpoint
    observed := (record.version, through) :: observed

  let mut previousFloor := none
  for (version, floor) in trace.retained_floors do
    let some (_, through) := observed.find? (fun row => row.1 == version) |
      throw s!"the log floor references unknown revision {version}"
    if through + 1 < floor then
      throw s!"the log floor at revision {version} exceeds the authorized trim"
    if let some previous := previousFloor then
      if floor < previous then
        throw s!"the log floor at revision {version} moved backwards"
    previousFloor := some floor

end RTDB.Recovery.TraceLegacy
