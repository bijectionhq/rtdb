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

def hexBytes (bytes : List UInt8) : String :=
  let digit := fun value => Char.ofNat (if value < 10 then 48 + value else 87 + value)
  String.ofList (bytes.flatMap (fun byte => [digit (byte.toNat / 16), digit (byte.toNat % 16)]))

def sigmaBytes (through variation : Nat) : List UInt8 :=
  let internal := variation % 2 = 0
  let src : Core.Src := if internal then .source else .external "pg"
  let time : Int := if internal then through else -(Int.ofNat through + 1)
  Image.catalogBytes {
    catalog := Vector.replicate 32 (UInt8.ofNat variation)
    historyFloor := through
    receipts := if internal then [(⟨"tenant", "request"⟩, Vector.replicate 32 19)] else []
    intake := [(src, ⟨time, variation⟩)]
    armed := if 5 ≤ variation then [(⟨⟨Vector.replicate 32 27⟩, through⟩, Vector.replicate 32 29)] else []
  }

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
