import RTDB.Liveness.Default
import RTDB.Multi.Activation
import RTDB.Writer.Policy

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
  let conferred := seen + 1 + part seed 4125 2
  let installed := seen + part seed 8250 2
  let state : Session.State := ⟨.follower, seen, applied⟩
  let promotion : List Session.Event := [.claim .none none, .claimed conferred cover,
    .ledgerInstalled installed, .claimed conferred cover, .applied cover]
  let (current, promoted) := Liveness.Default.advance state promotion
  let mode := part seed 16500 4
  let workload : List Session.Event := match current.phase with
    | .writable epoch _ _ =>
      if mode = 0 then [.observe epoch (current.applied - 1) current.applied true]
      else
        let next := current.applied + 1
        [.submit current.applied, .applied next,
          .readBack (if mode = 1 then epoch + 1 else epoch) next (mode != 2)]
    | _ => []
  let (final, written) := Liveness.Default.advance current workload
  let phase := match final.phase with
    | .follower => 0 | .claiming .. => 1 | .install .. => 2 | .installed .. => 3
    | .writable .. => 4 | .withdrawn => 5 | .regressed => 6 | .recovering .. => 7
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

private def policy (seed : Nat) : Nat :=
  let tenure := part seed 1 3
  let release := part seed 3 4
  let ended := part seed 12 2 == 1
  let holder := part seed 24 3
  let writer := tenure == 1
  let released := tenure == 0 || release != 0
  let mine := !ended && writer && !released && holder == 1
  let releasedElsewhere := tenure != 0 && release == 3
  let holderReachable := holder == 2 && part seed 72 2 == 1
  match Policy.classify ended mine released releasedElsewhere writer holderReachable with
  | .gone => 0 | .serving => 1 | .redirectReleased => 2
  | .redirectHolder => 3 | .wake => 4 | .failover => 5

private def activation (seed : Nat) : Nat :=
  let source := part seed 1 7
  let base := part seed 7 7
  let predecessor := match part seed 49 3 with
    | 0 => Multi.Activation.Predecessor.open
    | 1 => .ended source
    | _ => .declaredLoss source (part seed 147 2 == 1)
  if Multi.Activation.mayPublish predecessor base then 1 else 0

private def digest (operation : Nat → Nat) : Nat :=
  (List.range 4096).foldl (fun hash index =>
    (hash * 16777619 + operation ((index * 1103515245 + 12345) % 2147483648)) % 4294967291) 0

def checksums : List Nat := [writer, retry, policy, activation].map digest

def fixture : String := String.join (checksums.map fun checksum => s!"{checksum}\n")

end RTDB.TenureReplay
