import RTDB.Liveness.Default
import RTDB.Multi.Activation
import RTDB.Serve.Lease
import RTDB.Writer.Policy
import RTDB.Writer.Tenure

namespace RTDB.TenureReplay

open RTDB.Writer

private def part (seed divisor modulus : Nat) : Nat := seed / divisor % modulus

private def effectCode : Session.Effect → Nat
  | .claim epoch _ => 1 + epoch
  | .ledgerInstall epoch => 16 + epoch
  | .readThrough cut => 32 + cut
  | .serve cut => 48 + cut
  | .append _ atPosition => 64 + atPosition
  | .ack through => 80 + through
  | .stop => 96
  | .demote => 97

private def writer (seed : Nat) : Nat :=
  let seen := part seed 1 11
  let applied := part seed 11 5
  let cover := part seed 55 5
  let expected := if part seed 275 3 = 0 then none else some (part seed 825 5)
  let conferred := seen + 1 + part seed 4125 2
  let installed := seen + part seed 8250 2
  let state : Session.State := ⟨.follower, seen, applied⟩
  let promotion : List Session.Event := [.claim .none expected, .claimed conferred cover,
    .ledgerInstalled installed, .claimed conferred cover, .applied cover]
  let (current, promoted) := Liveness.Default.advance state promotion
  let mode := part seed 16500 4
  let workload : List Session.Event := match current.phase with
    | .writable epoch _ =>
      if mode = 0 then [.observe epoch (current.applied - 1) current.applied true]
      else
        let next := current.applied + 1
        [.submit current.applied, .applied next,
          .readBack (if mode = 1 then epoch + 1 else epoch) next (mode != 2)]
    | _ => []
  let (final, written) := Liveness.Default.advance current workload
  let phase := match final.phase with
    | .follower => 0 | .claiming .. => 1 | .install .. => 2 | .installed .. => 3
    | .writable .. => 4 | .withdrawn => 5 | .regressed => 6
  (promoted ++ written).foldl (fun code effect => 128 * code + effectCode effect)
    (phase + 8 * final.seen + 128 * final.applied)

private def retry (seed : Nat) : Nat :=
  let basis := part seed 1 7
  let last := basis + 1 + part seed 7 5
  let head := part seed 35 14
  let matched := match part seed 490 3 with
    | 0 => none | 1 => some head | _ => some last
  match Session.afterUnavailable basis last head matched (part seed 1470 2 == 1) with
  | .unknown => 0 | .committed => 1 | .resend atPosition => atPosition + 2

private def tenancy (seed : Nat) : Nat :=
  let oldEpoch := part seed 1 7
  let epoch := part seed 7 7
  let status := match part seed 49 4 with
    | 0 => Tenure.Status.empty | 1 => .open oldEpoch | 2 => .released oldEpoch | _ => .retired oldEpoch
  let kind := match part seed 196 4 with
    | 0 => Tenure.Kind.batch | 1 => .other | 2 => .release false | _ => .release true
  match Tenure.tenancyAdmit status epoch kind with
  | none => 0 | some .empty => 1 | some (.open e) => 2 + e
  | some (.released e) => 9 + e | some (.retired e) => 16 + e

private def policy (seed : Nat) : Nat :=
  let preferred := match part seed 1 3 with | 0 => none | 1 => some true | _ => some false
  let tenure := match part seed 12 3 with | 0 => none | 1 => some TenureKind.writer | _ => some .custody
  let rel := match part seed 36 4 with
    | 0 => none | 1 => some ⟨part seed 288 5, none⟩
    | 2 => some ⟨part seed 288 5, some 1⟩ | _ => some ⟨part seed 288 5, some 2⟩
  let observation : Policy.Observation := ⟨preferred, part seed 3 2 == 1, part seed 6 2 == 1,
    tenure, rel, part seed 144 2 == 1, 1⟩
  match Policy.plan observation 3000 with
  | .stay => 0 | .release _ false => 1 | .release _ true => 2
  | .claim (.quiet _) _ => 3 | .claim .none none => 4 | .claim .none (some p) => 5 + p

private def activation (seed : Nat) : Nat :=
  let inspected := part seed 1 7
  let value := part seed 7 5
  let request := part seed 35 3
  let sealed : Multi.Activation.SealResult := match request with
    | 0 => .retry | 1 => .ended | _ => .sealed (part seed 105 7)
  match Multi.Activation.changeStep inspected value 1 sealed
      (fun state => if part seed 735 2 = 0 then none else some (state + 1)) with
  | .reread => 0 | .terminal => 1 | .done => 2 | .positionExhausted => 3
  | .append _ atPosition next => 4 + 8 * atPosition + next

private def digest (operation : Nat → Nat) : Nat :=
  (List.range 4096).foldl (fun hash index =>
    (hash * 16777619 + operation ((index * 1103515245 + 12345) % 2147483648)) % 4294967291) 0

def checksums : List Nat := [writer, retry, tenancy, policy, activation].map digest

def fixture : String := String.join (checksums.map fun checksum => s!"{checksum}\n")

end RTDB.TenureReplay
