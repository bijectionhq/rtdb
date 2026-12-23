import RTDB.System.Compose.NodeClock

set_option autoImplicit false

/-!
# RTDB.System.Compose.NodeClockWitness

See spec/transaction.allium.

A run of `Compose.machine` that meets every premise of `machine_run` and `node_run` at once: `JournalGrows`, `Written` with
its grants, and `HeadTimes`.

| Step | What happens | Head that granted it |
| --- | --- | --- |
| 0, 1 | Nodes 1 and 2 start. | |
| 2 | The first writer commits at 10. | an empty head |
| 3 | Node 1 replays that slot. | |
| 4 | The first writer commits at 20. | the head that wrote slot 1 |
| 5 | The first writer writes an in-place restore. The log keeps both batches. | the same head, at 20 |
| 6 | Node 2 replays all three slots. | |
| 7 | Node 1 crashes. | |
| 8 | The second writer commits at 30, under a grant whose predecessor is 25. | a head that replayed the three slots |
| 9 | Node 2 replays that slot. | |

The premises speak of the heads that grant and not of the claims of the sessions. So the log here takes any append, and no
session claims an epoch. `LogkeeperWitness` and `RecordedWitness` show keepers that take the claims of two writers. No node
opens a checkpoint here: `HeadTimes` allows it, but this run does not show it.
-/

namespace RTDB.System.Compose.NodeClockWitness

open RTDB.Core
open RTDB.Core.History.Time (assign covers finish_ok)
open RTDB.System.Compose.StampedHistory (batchFrames frameTime)
open RTDB.System.Compose.WriterClock (HeadOf Follows Written HeadTimes foldedTime folded_times lastTime follows_batch
  follows_other WrittenFrom nothing_written one_written journalAt node_bounds heldBy)

/-! ## The log -/

/-- A log that appends what it is given. -/
def log : Backend Unit where
  State := List (Database.Slot Unit)
  Action := Option (Database.Slot Unit)
  machine := { initial := fun s => s = [], next := fun s a t => t = s ++ a.toList }
  idle := none
  stutter s := (List.append_nil s).symm
  requires _ _ _ := []
  journal s _ := { view := ⟨s, 0, Nat.zero_le _⟩, observed := fun _ _ => False }

def bytes : Digest := Vector.replicate 32 7
def db : DatabaseId := ⟨bytes⟩

def commit (pos : Nat) (time : Int) : Framed Unit := ⟨pos, ⟨bytes, none⟩, ⟨.batch ⟨time, [], none, none⟩, bytes⟩⟩
def restore : Framed Unit := ⟨3, ⟨bytes, none⟩, ⟨.lineage ⟨⟨db, 1⟩, bytes⟩, bytes⟩⟩

def j0 : List (Database.Slot Unit) := []
def j1 : List (Database.Slot Unit) := j0 ++ [some (commit 1 10)]
def j2 : List (Database.Slot Unit) := j1 ++ [some (commit 2 20)]
def j3 : List (Database.Slot Unit) := j2 ++ [some restore]
def j4 : List (Database.Slot Unit) := j3 ++ [some (commit 4 30)]

/-! ## The grants -/

theorem commits {held granted : Option Int} {pos : Nat} {time : Int} (above : covers granted held)
    (assigned : assign none granted (.observed time) = .ok time) :
    Follows held (some (commit pos time)) (some time) := by
  rw [follows_batch (f := commit pos time) rfl]
  exact ⟨⟨granted, none, .observed time, above, assigned⟩, rfl⟩

theorem first_step (inherited : Option Int) (empty : inherited = none) :
    Follows inherited (some (commit 1 10)) (some 10) := by
  subst empty
  exact commits (granted := none) True.intro (finish_ok.mpr ⟨⟨by decide, by decide⟩, rfl⟩)

theorem second_step : Follows (some 10) (some (commit 2 20)) (some 20) :=
  commits (granted := some 10) (Int.le_refl 10) (finish_ok.mpr ⟨⟨by decide, by decide⟩, by decide⟩)

theorem restore_step : Follows (some 20) (some restore) (some 20) := by
  rw [follows_other (f := restore) (by decide)]

theorem third_step : Follows (some 20) (some (commit 4 30)) (some 30) :=
  commits (granted := some 25) (show (20 : Int) ≤ 25 by decide) (finish_ok.mpr ⟨⟨by decide, by decide⟩, by decide⟩)

/-! ## The heads -/

theorem first_head : HeadOf j1 1 (some 10) :=
  HeadOf.wrote (HeadOf.empty none) (show j1[0]? = some (some (commit 1 10)) from rfl) (first_step none rfl)

theorem second_head : HeadOf j2 2 (some 20) :=
  HeadOf.wrote (first_head.grows (List.prefix_append _ _)) (show j2[1]? = some (some (commit 2 20)) from rfl) second_step

/-- The head of the second writer. It wrote none of the slots. -/
theorem replayed_head : HeadOf j3 3 (some 20) := by
  have folded : HeadOf j3 3 (lastTime none ((j3.take 3).drop 0)) :=
    HeadOf.folded (HeadOf.empty none) (Nat.zero_le 3) (show 3 ≤ 3 from Nat.le_refl 3)
  exact folded

theorem first_written : WrittenFrom j0 j1 := one_written (HeadOf.empty none) (first_step none rfl)
theorem second_written : WrittenFrom j1 j2 := one_written first_head second_step
theorem restore_written : WrittenFrom j2 j3 := one_written second_head restore_step
theorem third_written : WrittenFrom j3 j4 := one_written replayed_head third_step

/-! ## The run -/

abbrev Heads := DatabaseId → Database.Replica

def fresh : Heads := fun _ => Database.freshReplica

/-- A replica after it replayed through `through`. -/
def after (replica : Database.Replica) (through : Nat) : Database.Replica :=
  ((Database.Command.replay through).step replica 0).1

def caught : Heads := update fresh db (after (fresh db) 3)

theorem caught_at : caught db = after (fresh db) 3 := update_at _ _ _

def s0 : State log where
  log := j0
  nodes := fun _ => .stopped 0
  store := { objects := fun _ => none, ledgers := fun _ => none, ledgerKeys := fun _ _ stored => by cases stored }
  pending := []
  nextProposal := 0

def s1 : State log := { s0 with nodes := update s0.nodes 1 (.running (0 + 1) fresh) }
def s2 : State log := { s1 with nodes := update s1.nodes 2 (.running (0 + 1) fresh) }
def s3 : State log := { s2 with log := j1, pending := [] }
def s4 : State log := s3.applyCommand db ⟨1, 0 + 1⟩ fresh (.replay 1)
def s5 : State log := { s4 with log := j2, pending := [] }
def s6 : State log := { s5 with log := j3, pending := [] }
def s7 : State log := s6.applyCommand db ⟨2, 0 + 1⟩ fresh (.replay 3)
def s8 : State log := { s7 with nodes := update s7.nodes 1 (.stopped (0 + 1)) }
def s9 : State log := { s8 with log := j4, pending := [] }
def s10 : State log := s9.applyCommand db ⟨2, 0 + 1⟩ caught (.replay 4)

def states : Nat → State log
  | 0 => s0 | 1 => s1 | 2 => s2 | 3 => s3 | 4 => s4 | 5 => s5 | 6 => s6 | 7 => s7 | 8 => s8 | 9 => s9 | _ => s10

def actions : Nat → Action log
  | 0 => .restart 1
  | 1 => .restart 2
  | 2 => .log (some (some (commit 1 10)))
  | 3 => .replica db 1 (.replay 1)
  | 4 => .log (some (some (commit 2 20)))
  | 5 => .log (some (some restore))
  | 6 => .replica db 2 (.replay 3)
  | 7 => .crash 1
  | 8 => .log (some (some (commit 4 30)))
  | 9 => .replica db 2 (.replay 4)
  | _ => .idle

private theorem running_one : s3.nodes 1 = .running (0 + 1) fresh := rfl
private theorem running_two : s6.nodes 2 = .running (0 + 1) fresh := rfl
private theorem running_caught : s9.nodes 2 = .running (0 + 1) caught := rfl

private theorem last_replay : (Database.Command.replay 4).allows (log.journal s9.log db) (s9.store.ledgers db)
    ⟨2, 0 + 1⟩ (caught db) := by
  rw [caught_at]
  exact ⟨⟨Nat.zero_le _, rfl⟩, show 3 ≤ 4 by decide, show 4 ≤ 4 from Nat.le_refl 4⟩

theorem moves : ∀ n, Next (states n) (actions n) (states (n + 1))
  | 0 => Next.restart (s := s0) (node := 1) rfl
  | 1 => Next.restart (s := s1) (node := 2) rfl
  | 2 => Next.log (s := s2) (log := j1) rfl rfl
  | 3 => Next.replica (s := s3) running_one
      ⟨⟨Nat.zero_le _, rfl⟩, Nat.zero_le _, show 1 ≤ 1 from Nat.le_refl 1⟩ (fun _ => Nat.zero_le _)
  | 4 => Next.log (s := s4) (log := j2) rfl rfl
  | 5 => Next.log (s := s5) (log := j3) rfl rfl
  | 6 => Next.replica (s := s6) running_two
      ⟨⟨Nat.zero_le _, rfl⟩, Nat.zero_le _, show 3 ≤ 3 from Nat.le_refl 3⟩ (fun _ => Nat.zero_le _)
  | 7 => Next.crash (s := s7) (node := 1) rfl
  | 8 => Next.log (s := s8) (log := j4) rfl rfl
  | 9 => Next.replica (s := s9) running_caught last_replay (fun _ => Nat.zero_le _)
  | _n + 10 => Next.idle s10

def run : Compose.Run (Compose.machine log) where
  state := states
  action := actions
  initial := ⟨rfl, rfl, rfl, fun _ => rfl⟩
  next := moves

/-! ## The premises -/

def history (s : State log) : List (Database.Slot Unit) := s.log

theorem grows : JournalGrows run db := fun n => by
  have step : history (states (n + 1)) =
      history (states n) ++ Option.toList (α := Database.Slot Unit) (actions n).logLabel := Next.log_project (moves n)
  refine ⟨?_, Nat.le_refl 0⟩
  show history (states n) <+: history (states (n + 1))
  rw [step]
  exact List.prefix_append _ _

theorem grants : ∀ n, WrittenFrom (journalAt (databaseRun run db grows) n) (journalAt (databaseRun run db grows) (n + 1))
  | 0 => nothing_written j0
  | 1 => nothing_written j0
  | 2 => first_written
  | 3 => nothing_written j1
  | 4 => second_written
  | 5 => restore_written
  | 6 => nothing_written j3
  | 7 => nothing_written j3
  | 8 => third_written
  | 9 => nothing_written j4
  | _ + 10 => nothing_written j4

/-- The journal starts empty, and each slot was granted over a head that its writer held. -/
theorem written : Written (databaseRun run db grows) := ⟨⟨none, WriterClock.Run.opened none⟩, grants⟩

/-- **The premises hold together.** -/
theorem premises_meet : ∃ (run : Compose.Run (Compose.machine log)) (grows : JournalGrows run db)
    (time : Nat → NodeId → Option Int),
    Written (databaseRun run db grows) ∧ HeadTimes (databaseRun run db grows) time :=
  ⟨run, grows, _, written, folded_times _⟩

/-- Node 2 ends with all four slots applied, the restore and the slot of the second writer among them. -/
theorem node_two : ((databaseRun run db grows).state 10).replicas 2 = .running (0 + 1) (after (caught db) 4) :=
  congrArg (Node.running (0 + 1)) (update_at caught db (after (caught db) 4))

theorem node_two_applied : (after (caught db) 4).writer.applied = 4 := by
  have same := congrArg (fun replica => (after replica 4).writer.applied) caught_at
  exact same

/-- So its head is no earlier than any batch of the four slots. -/
theorem node_two_bounds : ∀ g ∈ batchFrames (heldBy ((databaseRun run db grows).state 10) (after (caught db) 4)),
    ∃ clock, foldedTime (databaseRun run db grows) 10 2 = some clock ∧ frameTime g ≤ clock :=
  node_bounds written (folded_times _) node_two

#print axioms premises_meet
#print axioms node_two_bounds

end RTDB.System.Compose.NodeClockWitness
