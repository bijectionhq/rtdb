import Lean.Data.Json
import RTDB.Recovery.Cursor
import RTDB.Recovery.Install
import RTDB.Recovery.Readiness

namespace RTDB.Recovery.Oracle

open Lean
open RTDB.Recovery
open RTDB.Recovery.Install

def cursorVerdict : Cursor.Decision → String
  | .apply => "apply"
  | .skip => "skip"
  | .gap => "gap"
  | .regressed => "regressed"

def installVerdict : Except Refusal CutPlan → String
  | .ok _ => "admit"
  | .error .unverified => "unverified"
  | .error .unannounced => "unannounced"
  | .error .incarnationMismatch => "incarnation-mismatch"
  | .error .rootMismatch => "root-mismatch"
  | .error .codecUnsupported => "codec-unsupported"
  | .error .headerMismatch => "header-mismatch"
  | .error .foldMismatch => "fold-mismatch"
  | .error .regressed => "regressed"
  | .error .trimmed => "trimmed"
  | .error .inexactSuffix => "inexact-suffix"

def advanceSeed (seed : Nat) : Nat :=
  (1664525 * seed + 1013904223) % 4294967296

def numberBytes (number : Nat) : List Nat :=
  (List.range 8).map (fun index => (number / 256 ^ (7 - index)) % 256)

def textBytes (value : String) : List Nat :=
  let bytes := value.toUTF8.toList.map UInt8.toNat
  numberBytes bytes.length ++ bytes

def hexBytes (bytes : List Nat) : String :=
  let digit := fun value => Char.ofNat (if value < 10 then 48 + value else 87 + value)
  String.ofList (bytes.flatMap (fun byte => [digit (byte / 16), digit (byte % 16)]))

def sigmaBytes (through variation : Nat) : List Nat :=
  let catalog := List.replicate 32 variation
  let receipts := if variation % 2 = 0 then
    numberBytes 1 ++ textBytes "tenant" ++ textBytes "request" ++ List.replicate 32 19
    else numberBytes 0
  let source := if variation % 2 = 0 then [0] else [1] ++ textBytes "pg"
  let signedTime := if variation % 2 = 0 then through else 2 ^ 64 - (through + 1)
  let intake := numberBytes 1 ++ source ++ numberBytes signedTime ++ numberBytes variation
  let armed := if 5 ≤ variation then
    numberBytes 1 ++ List.replicate 32 27 ++ numberBytes through ++ List.replicate 32 29
    else numberBytes 0
  "rtdb.fold.catalog.v1".toUTF8.toList.map UInt8.toNat ++
    catalog ++ numberBytes through ++ receipts ++ intake ++ armed

def addRecord (state : Nat) (entry : Option Nat) : Nat :=
  state + entry.getD 0

def installSum (through tail : Nat) : Nat :=
  let target := through + tail
  let source := (List.range target).map (fun index => if index = through then none else some (index + 1))
  let cut : VerifiedCut addRecord 0 :=
    ⟨source, through, target,
     (source.take through).foldl addRecord 0, (source.take target).drop through,
     Nat.le_add_right through tail, by simp [source], rfl, rfl⟩
  install cut

def trace (seed : Nat) : Json :=
  let word := advanceSeed seed
  let next := advanceSeed word
  let cut := (word / 57) % 24
  let atPosition := (word / 971) % 26
  let extendsTip := (next / 193) % 2 == 0
  let matchesOverlap := match (next / 2193) % 3 with
    | 0 => none
    | 1 => some true
    | _ => some false
  let through := (next / 37) % 40
  let head := through + 5
  let variant := (word / 9973) % 11
  let announced : ImageHeader := ⟨7, through, 8, 9, 4, [12, 14], 15⟩
  let decoded :=
    if variant == 3 then { announced with root := 10 }
    else if variant == 5 then { announced with keys := [12, 13] }
    else if variant == 6 then { announced with fold := 14 }
    else if variant == 2 then { announced with incarnation := 8 }
    else announced
  let floor := if variant == 8 then through + 2 else max 1 through
  let evidence : Option Evidence := if variant == 0 then none else some ⟨7, floor, head⟩
  let announceAt := if variant == 1 then head + 1 else through + 2
  let target := if variant == 7 then head + 1 else if variant == 10 then through else head
  let suffix := if variant == 10 then none
    else some (if variant == 9 then through + 2 else through + 1, target)
  let currentCodec := if variant == 4 then 6 else 5
  let candidate : CandidateSummary :=
    ⟨evidence, announceAt, announced, decoded, currentCodec, target, suffix⟩
  Json.mkObj [
    ("cut", toJson cut), ("at", toJson atPosition),
    ("extends", toJson extendsTip), ("overlap", toJson matchesOverlap),
    ("decision", toJson (cursorVerdict (Cursor.decide cut atPosition extendsTip matchesOverlap))),
    ("through", toJson through), ("variant", toJson variant),
    ("admission", toJson (installVerdict (admit candidate))),
    ("sigma", toJson (hexBytes (sigmaBytes through variant))),
    ("installed", toJson (installSum through (variant % 4 + 1)))
  ]

def fixture : String :=
  "[\n" ++ String.intercalate ",\n" ((List.range 4096).map fun seed => (trace seed).compress) ++ "\n]\n"

def emit (path : System.FilePath) : IO Unit :=
  IO.FS.writeFile path fixture

end RTDB.Recovery.Oracle
