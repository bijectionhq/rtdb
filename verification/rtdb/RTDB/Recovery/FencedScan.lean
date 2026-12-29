import Std

set_option autoImplicit false

namespace RTDB.Recovery.FencedScan

/-!
The retry portion of `Committed::scan` in rust/crates/tx/src/replay.rs.
A site records where the fence arose, including a stream that opened successfully.
The trace projects away unrelated executor polls and records only completed root checks.
A pending yield can be cancelled at any prefix; its ready poll assumes a repoll.
-/

inductive Site where
  | openRead
  | nextFrame

structure Cursor where
  position : Nat
  through : Nat
  anchor : Option Nat

inductive Event where
  | checkRoot (site : Site)
  | wake
  | pending
  | ready
  | reopen (cursor : Cursor)
  | trimmed
  | failed

/-- The order of the two polls of a fresh `yield_once` and the following log read. -/
def turn (c : Cursor) (s : Site) : List Event :=
  [.checkRoot s, .wake, .pending, .ready, .reopen c]

/-- Consecutive fences at one unread position.
The flag is the result of `stopped` being `WarmStop::Trimmed` for that attempt. -/
def scan (c : Cursor) (used : Nat) : List (Site × Bool) → List Event
  | [] => []
  | (s, trimmed) :: rest =>
    if trimmed then [.checkRoot s, .trimmed]
    else if used < 32 then turn c s ++ scan c (used + 1) rest
    else [.checkRoot s, .failed]

theorem trim_stops (c : Cursor) (used : Nat) (s : Site) (rest : List (Site × Bool)) :
    scan c used ((s, true) :: rest) = [.checkRoot s, .trimmed] := by
  simp [scan]

theorem exhausted (c : Cursor) (used : Nat) (h : 32 ≤ used)
    (s : Site) (rest : List (Site × Bool)) :
    scan c used ((s, false) :: rest) = [.checkRoot s, .failed] := by
  simp [scan, Nat.not_lt.mpr h]

/-- Both sites spend the same budget.
Every retry reopens the original range with the same pending anchor. -/
theorem retry_prefix (c : Cursor) (sites : List Site) (used : Nat)
    (room : used + sites.length ≤ 32) (rest : List (Site × Bool)) :
    scan c used (sites.map (fun s => (s, false)) ++ rest) =
      sites.flatMap (turn c) ++ scan c (used + sites.length) rest := by
  induction sites generalizing used with
  | nil => simp
  | cons s sites ih =>
    simp only [List.length_cons] at room
    have budget : used < 32 := by omega
    have remaining : used + 1 + sites.length ≤ 32 := by omega
    have count : used + (sites.length + 1) = used + 1 + sites.length := by omega
    simp only [List.map_cons, List.cons_append, List.flatMap_cons, List.length_cons,
      List.append_assoc, count]
    rw [scan]
    simp [budget, ih (used + 1) remaining]

theorem thirty_third_stops (c : Cursor) (sites : List Site) (full : sites.length = 32)
    (s : Site) (rest : List (Site × Bool)) :
    scan c 0 (sites.map (fun site => (site, false)) ++ (s, false) :: rest) =
      sites.flatMap (turn c) ++ [.checkRoot s, .failed] := by
  rw [retry_prefix c sites 0 (by omega), exhausted c (0 + sites.length) (by omega)]

/-- After a successful comparison or application below the end, the next frame
has no pending anchor and starts its own budget even on the same stream. -/
def afterFrame (c : Cursor) (rest : List (Site × Bool)) : List Event :=
  scan ⟨c.position + 1, c.through, none⟩ 0 rest

theorem frame_resets (c : Cursor) (s : Site) (rest : List (Site × Bool)) :
    afterFrame c ((s, false) :: rest) =
      turn ⟨c.position + 1, c.through, none⟩ s ++
        scan ⟨c.position + 1, c.through, none⟩ 1 rest := by
  simp [afterFrame, scan]

end RTDB.Recovery.FencedScan
