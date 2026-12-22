import RTDB.System.Compose.LogkeeperWitness
import RTDB.System.Compose.RecordedJournal

set_option autoImplicit false

/-!
# A run of the deployment that contains a roll

The keepers of `LogkeeperWitness` through its answered read round and the key of segment 2 (`k19`), then the writer
rolls instead of being replaced. The epochs are those that the heads record, with `stored := id`.

| acts | keeper step | what it is |
|---|---|---|
| 0 to 18 | as in `LogkeeperWitness` | the claim at epoch 1, two appends, one read round, the key of segment 2 |
| 19 to 21 | `genesis`, `createMember` x2 | segment 2 for the same writer |
| 22, 23 | `fence` x2 | segment 1 fenced |
| 24 | `sealTo` | the roll: the register goes to version 2 and the epoch stays 1 (`one_epoch`) |
| 25 to 28 | `write`, `accept` x2, `commit` | the third append, in segment 2 and still under epoch 1 |
| 29 on | `idle` | |

`old_machine_refuses`: `LogkeeperJournal` does not serve that append after the roll, because it asks for epoch 2.

Lean was not run on this file.
-/

namespace RTDB.System.Compose.RecordedWitness

open _root_.Logkeeper.Ideal
open LogkeeperJournal (Quiet written invoked)
open LogkeeperWitness hiding sv0 states acts moves initial
open RecordedJournal (Service Act Moves backend)

variable {V D : Type}

/-- The writer's next segment: the same writer and keepers, continuing after position 2. -/
def rolled : Genesis Nat Nat where
  writer := 1
  base := 3
  members := [1, 2, 3]
  lastAllowed := 9
  maxRecords := 7
  validCutoff := by decide
  nodup := by decide

section States

variable (c : Scene V) (third : Core.Framed V)

def r20 : Keeper V := genesisAt (k19 c) 2 rolled ((k19 c).log 1)
def r21 : Keeper V := createMemberAt (r20 c) 1 2
def r22 : Keeper V := createMemberAt (r21 c) 2 2
def r23 : Keeper V := fenceAt (r22 c) 1 1
def r24 : Keeper V := fenceAt (r23 c) 2 1
def r25 : Keeper V := sealToAt (r24 c) 1 votes 2 (.hot 2) 0
def r26 : Keeper V := written (r25 c) 2 (some third)
def r27 : Keeper V := acceptAt (r26 c third) 1 2 3
def r28 : Keeper V := acceptAt (r27 c third) 2 2 3
def r29 : Keeper V := commitAt (r28 c third) 2 3 votes

/-- The writer's append after its roll. -/
def thirdAppend : Request := ⟨c.home, c.writer, .append 1 3 0 third.stored.digest⟩

end States

section Steps

variable (c : Scene V) (third : Core.Framed V) {H : ChainHash D (Database.Slot V)} {d0 : D}

theorem roll19 : Step H d0 (k19 c) (r20 c) :=
  Step.genesis _ 2 rolled ((k19 c).log 1) rfl (by decide)

theorem roll20 : Step H d0 (r20 c) (r21 c) :=
  Step.createMember _ 1 2 rolled rfl (by decide) rfl rfl

theorem roll21 : Step H d0 (r21 c) (r22 c) :=
  Step.createMember _ 2 2 rolled rfl (by decide) rfl rfl

theorem roll22 : Step H d0 (r22 c) (r23 c) :=
  Step.fence _ 1 1 genesis1 rfl (by decide) ⟨rfl, rfl⟩

theorem roll23 : Step H d0 (r23 c) (r24 c) :=
  Step.fence _ 2 1 genesis1 rfl (by decide) ⟨rfl, rfl⟩

theorem roll_certified : Cert (r24 c) 1 votes 2 :=
  ⟨genesis1, rfl, majority,
    fun k _ voted => by
      rcases of_decide_eq_true voted with rfl | rfl <;> exact ⟨rfl, Nat.le_refl _⟩,
    1, by decide, rfl, Nat.le_refl _⟩

theorem roll_replicated : Replicated (r24 c) 1 2 :=
  ⟨genesis1, votes, 0, rfl, majority,
    fun k _ voted => by
      rcases of_decide_eq_true voted with rfl | rfl <;> exact ⟨_, rfl, rfl, Nat.le_refl _⟩⟩

theorem roll24 : Step H d0 (r24 c) (r25 c) :=
  Step.sealTo _ 1 votes 2 (.hot 2) 0 rfl (roll_certified c) (roll_replicated c)
    (by
      show ∃ g', _
      exact ⟨rolled, rfl, rfl, rfl, rfl, agrees _ _ _ _⟩)
    (by
      show (∃ k, _) ∧ _
      exact ⟨⟨1, rfl⟩, fun _ h => by cases h⟩)

theorem roll26 : Step H d0 (r26 c third) (r27 c third) :=
  Step.accept _ 1 2 1 3 ((r26 c third).log 2 3) rolled rfl (by decide) rfl ⟨rfl, rfl⟩ rfl rfl
    (Nat.le_of_ble_eq_true rfl) rfl

theorem roll27 : Step H d0 (r27 c third) (r28 c third) :=
  Step.accept _ 2 2 1 3 ((r27 c third).log 2 3) rolled rfl (by decide) rfl ⟨rfl, rfl⟩ rfl rfl
    (Nat.le_of_ble_eq_true rfl) rfl

theorem roll28 : Step H d0 (r28 c third) (r29 c third) :=
  Step.commit _ 2 3 votes rolled 24 rfl rfl majority
    (by
      intro k _ voted
      rcases of_decide_eq_true voted with rfl | rfl <;> exact Nat.le_refl _)
    (Nat.le_refl _) (Nat.zero_le _)

end Steps

section Trace

variable (c : Scene V) (third : Core.Framed V)

/-- The service over `keeper`. RTDB releases no floor in this run. -/
def svc (keeper : Keeper V) (heads : Nat → Option Request) (epochs : Nat → Nat) : Service Nat V Nat :=
  ⟨{ keeper := keeper, floor := 0, heads := heads }, epochs⟩

/-- No round is bound before the successor asks for the head. -/
def unasked : Nat → Option Request := fun _ => none

/-- The round bound to the successor's inquiry. -/
def asked : Nat → Option Request :=
  ((svc (k14 c) unasked (fun _ => 0)).log.serving (headRequest c) (k15 c)).heads

/-- The epochs before the claim, after it, and after the roll. -/
def unclaimed : Nat → Nat := fun _ => 0
def claimed : Nat → Nat := upd unclaimed 1 1
def kept : Nat → Nat := upd claimed 2 (claimed 1)

/-- The service state at each log time. -/
def states : Nat → Service Nat V Nat
  | 0 => svc k0 unasked unclaimed | 1 => svc k1 unasked unclaimed | 2 => svc k2 unasked unclaimed
  | 3 => svc k3 unasked unclaimed | 4 => svc k4 unasked unclaimed | 5 => svc k5 unasked unclaimed
  | 6 => svc k6 unasked claimed | 7 => svc (k7 c) unasked claimed | 8 => svc (k8 c) unasked claimed
  | 9 => svc (k9 c) unasked claimed | 10 => svc (k10 c) unasked claimed | 11 => svc (k11 c) unasked claimed
  | 12 => svc (k12 c) unasked claimed | 13 => svc (k13 c) unasked claimed | 14 => svc (k14 c) unasked claimed
  | 15 => svc (k15 c) (asked c) claimed | 16 => svc (k16 c) (asked c) claimed | 17 => svc (k17 c) (asked c) claimed
  | 18 => svc (k18 c) (asked c) claimed | 19 => svc (k19 c) (asked c) claimed | 20 => svc (r20 c) (asked c) claimed
  | 21 => svc (r21 c) (asked c) claimed | 22 => svc (r22 c) (asked c) claimed | 23 => svc (r23 c) (asked c) claimed
  | 24 => svc (r24 c) (asked c) claimed | 25 => svc (r25 c) (asked c) kept | 26 => svc (r26 c third) (asked c) kept
  | 27 => svc (r27 c third) (asked c) kept | 28 => svc (r28 c third) (asked c) kept
  | _ => svc (r29 c third) (asked c) kept

/-- The log action at each log time. -/
def acts : Nat → Act
  | 5 => .serve (claimRequest c)
  | 6 => .serve (firstAppend c)
  | 10 => .serve (secondAppend c)
  | 14 => .serve (headRequest c)
  | 24 => .roll
  | 25 => .serve (thirdAppend c third)
  | n => if n < 29 then .keep else .idle

theorem initial (others : Keeper V → SessionId → Database.Observation → Prop) :
    (backend hash [] c.home id others).machine.initial (states c third 0) :=
  ⟨_, _, rfl, rfl, rfl⟩

private theorem quiet {s t : Keeper V} (wlen : t.wlen = s.wlen) (installed : t.installed = s.installed) :
    Quiet s t :=
  ⟨fun S _ => congrFun wlen S, installed⟩

/-- **Every log time moves by the deployment's transition relation.** -/
theorem moves : ∀ n, Moves hash [] c.home id (states c third n) (acts c third n) (states c third (n + 1))
  | 0 => Moves.keep _ _ step0 (quiet rfl rfl)
  | 1 => Moves.keep _ _ step1 (quiet_genesis _ 1 genesis1 _ rfl)
  | 2 => Moves.keep _ _ step2 (quiet rfl rfl)
  | 3 => Moves.keep _ _ step3 (quiet rfl rfl)
  | 4 => Moves.keep _ _ step4 (quiet rfl rfl)
  | 5 => Moves.claim _ c.writer Writer.Guard.none 0 k6 1 (served5 c).step rfl rfl (fun h => by cases h)
  | 6 => Moves.append _ c.writer 0 c.first.stored.digest 1 genesis1 5 c.first rfl rfl rfl (Nat.le_of_ble_eq_true rfl) rfl
  | 7 => Moves.keep _ _ (step7 c) (quiet rfl rfl)
  | 8 => Moves.keep _ _ (step8 c) (quiet rfl rfl)
  | 9 => Moves.keep _ _ (step9 c) (quiet rfl rfl)
  | 10 => Moves.append _ c.writer 0 c.second.stored.digest 1 genesis1 5 c.second rfl rfl rfl (Nat.le_of_ble_eq_true rfl) rfl
  | 11 => Moves.keep _ _ (step11 c) (quiet rfl rfl)
  | 12 => Moves.keep _ _ (step12 c) (quiet rfl rfl)
  | 13 => Moves.keep _ _ (step13 c) (quiet rfl rfl)
  | 14 => Moves.head _ c.successor 0 0 0 0 rfl
  | 15 => Moves.keep _ _ (step15 c) (quiet rfl rfl)
  | 16 => Moves.keep _ _ (step16 c) (quiet rfl rfl)
  | 17 => Moves.keep _ _ (step17 c) (quiet rfl rfl)
  | 18 => Moves.keep _ _ (step18 c) (quiet rfl rfl)
  | 19 => Moves.keep _ _ (roll19 c) (quiet_genesis _ 2 rolled _ rfl)
  | 20 => Moves.keep _ _ (roll20 c) (quiet rfl rfl)
  | 21 => Moves.keep _ _ (roll21 c) (quiet rfl rfl)
  | 22 => Moves.keep _ _ (roll22 c) (quiet rfl rfl)
  | 23 => Moves.keep _ _ (roll23 c) (quiet rfl rfl)
  | 24 => Moves.roll _ (r25 c) 1 2 genesis1 rolled (roll24 c) rfl rfl rfl rfl rfl rfl (fun h => by cases h)
  | 25 => Moves.append _ c.writer 0 third.stored.digest 2 rolled 24 third rfl rfl rfl (Nat.le_of_ble_eq_true rfl) rfl
  | 26 => Moves.keep _ _ (roll26 c third) (quiet rfl rfl)
  | 27 => Moves.keep _ _ (roll27 c third) (quiet rfl rfl)
  | 28 => Moves.keep _ _ (roll28 c third) (quiet rfl rfl)
  | n + 29 => by
    show Moves hash [] c.home id (svc (r29 c third) (asked c) kept) (if n + 29 < 29 then .keep else .idle)
      (svc (r29 c third) (asked c) kept)
    rw [ite_eq_right (by omega)]
    exact Moves.idle _

/-! ## What the run shows -/

/-- The roll moved the version from 1 to 2, and both segments have epoch 1. -/
theorem one_epoch : (states c third 24).log.keeper.ver = 1 ∧ (states c third 25).log.keeper.ver = 2 ∧
    (states c third 25).epochs 1 = 1 ∧ (states c third 25).epochs 2 = 1 :=
  ⟨rfl, rfl, rfl, rfl⟩

/-- All three appends are committed, the third in the second segment. -/
theorem committed_three : (r29 c third).wcommit 1 = 2 ∧ (r29 c third).wcommit 2 = 3 ∧
    (r29 c third).log 2 1 = some c.first ∧ (r29 c third).log 2 3 = some third :=
  ⟨rfl, rfl, rfl, rfl⟩

/-- The machine that numbers an epoch by the version does not serve the third append after the roll. -/
theorem old_machine_refuses (t : Keeper V) :
    ¬ LogkeeperJournal.Serves hash [] (thirdAppend c third) (r25 c) t := by
  refine RecordedJournal.old_refuses ?_
  show (1 : Nat) ≠ 2
  decide

#print axioms moves
#print axioms old_machine_refuses

end Trace

end RTDB.System.Compose.RecordedWitness
