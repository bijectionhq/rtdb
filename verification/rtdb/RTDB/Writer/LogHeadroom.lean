/-!
# Native log admission classes

The writer's only reservation of native log bytes is `LogBudget::admit` with the class ceiling
`LogAppend::limit` (rust/crates/writer/src/pipeline.rs), the class chosen in `Authority::prepare_inner`
(rust/crates/writer/src/pipeline/writer/append.rs).
Quantities are bytes of one database: `T` is the keeper quota (`CellLimits::quota_bytes`),
`r = min (T / 16) 4096`, and a sealed record charges the length of its stored form, at least 242 bytes
(`RTDB.Writer.RecordCharge.charge_floor`; a group's charge is its sum, `RecordCharge.admit_frames`).
`LogBudget::admit` takes no argument beyond the charges and the class, so a class admits a group exactly when the
held stock plus the group's charge fits its ceiling.
Retained bytes fall only when a read reports a higher stand floor (`RTDB.Writer.RetainedRelease`): on a continuing
seat, after a covered segment drop answered `Dropped` under a published root, which needs flush-class appends; a
keeper's trim inside a retained segment lowers nothing until that drop, a boot, or a verify read at a head the keepers
trimmed through exactly.

This is a byte budget per quota.
It counts no positions: an abstract schedule of `k` slots costs at least `k` bytes natively, so slot
sufficiency (`RTDB.System.Multi.SuccessorFlush`) never implies byte sufficiency.
The ladder reserves headroom per class, not per pending cycle: `flush_fits` needs the explicit premise
that the owed bytes and the flush cycle fit `T / 4 - r`.
-/

namespace RTDB.Writer.LogHeadroom

/-- `evidence_has_room` (rust/crates/writer/src/pipeline/cut_evidence/packs.rs): the second condition on a client append,
for `kept` bytes of retry evidence below the history floor. Its Verus contract states the right side of `room_iff`. -/
def room (T kept : Nat) : Bool := decide (kept / 48 < T)

theorem room_iff (T kept : Nat) : room T kept = true ↔ kept < 48 * T := by
  simp only [room, decide_eq_true_eq]
  omega

/-- Control: evidence at its limit leaves no room. -/
theorem full_has_no_room (T : Nat) : room T (48 * T) = false := by
  simp only [room, decide_eq_false_iff_not]
  omega

/-- `LogAppend`, lowest ceiling first.
`client` holds application batches, history pin placements and renewals (a cursor pin's acknowledgement advance
included), and turn reservations and redemptions.
A refusal (`run` answering `none`) is definite and unsent: it takes no position and leaves the stock, so a writer
serving at its prefix resets locally rather than re-fencing; nothing here models recovery. -/
inductive Class where
  | client
  | control
  | settlement
  | flush
  deriving DecidableEq, Repr

def reserve (T : Nat) : Nat := min (T / 16) 4096

/-- `LogAppend::limit`. -/
def ceiling (T : Nat) : Class → Nat
  | .client => T - T / 4
  | .control => T - 3 * reserve T
  | .settlement => T - 2 * reserve T
  | .flush => T - reserve T

def rank : Class → Nat
  | .client => 0
  | .control => 1
  | .settlement => 2
  | .flush => 3

/-- Admitted appends in order, each `(class, charge)`, from a held stock with no trim between them.
`none` is the first refusal (`rtdb/log-flush-pressure`): nothing after it is appended. -/
def run (T : Nat) : Nat → List (Class × Nat) → Option Nat
  | held, [] => some held
  | held, (c, bytes) :: rest => if held + bytes ≤ ceiling T c then run T (held + bytes) rest else none

/-- The bytes of a history appended by work the writer owes rather than by client commands. -/
def owedBy : Class → Nat → Nat
  | .client, _ => 0
  | .control, bytes => bytes
  | .settlement, bytes => bytes
  | .flush, bytes => bytes

def owed : List (Class × Nat) → Nat
  | [] => 0
  | (c, bytes) :: rest => owedBy c bytes + owed rest

theorem reserve_le (T : Nat) : reserve T ≤ T / 16 := Nat.min_le_left _ _

/-- The ceilings rise with the class. -/
theorem ladder (T : Nat) {a b : Class} (h : rank a ≤ rank b) : ceiling T a ≤ ceiling T b := by
  have hr := reserve_le T
  cases a <;> cases b <;> simp only [rank, ceiling] at h ⊢ <;> omega

/-- Client commands never hold stock above the client ceiling: whatever lies above it was appended by owed work. -/
theorem client_bounded (T : Nat) : ∀ (h : List (Class × Nat)) (held final : Nat),
    run T held h = some final →
      final ≤ held + owed h ∨ final ≤ ceiling T .client + owed h
  | [], held, final, ran => by
      simp only [run, Option.some.injEq] at ran
      simp only [owed]
      omega
  | (c, bytes) :: rest, held, final, ran => by
      simp only [run] at ran
      split at ran
      · rename_i fits
        have ih := client_bounded T rest (held + bytes) final ran
        cases c <;> simp only [owed, owedBy, ceiling] at ih fits ⊢ <;> omega
      · simp at ran

/-- The bytes of a history. -/
def spent : List (Class × Nat) → Nat
  | [] => 0
  | (_, bytes) :: rest => bytes + spent rest

/-- An admitted history adds exactly its charges: nothing is reserved or returned between two refreshes. -/
theorem run_spent (T : Nat) : ∀ (h : List (Class × Nat)) (held final : Nat),
    run T held h = some final → final = held + spent h
  | [], held, final, ran => by
      simp only [run, Option.some.injEq] at ran
      simp only [spent]
      omega
  | (c, bytes) :: rest, held, final, ran => by
      simp only [run] at ran
      split at ran
      · have ih := run_spent T rest (held + bytes) final ran
        simp only [spent]
        omega
      · simp at ran

/-- From a quiet stock, a flush cycle of `G` bytes is admitted after any admitted history whose owed bytes and the
cycle fit the headroom above the client ceiling. -/
theorem flush_fits (T held final G : Nat) (h : List (Class × Nat))
    (start : held ≤ ceiling T .client) (ran : run T held h = some final)
    (room : owed h + G ≤ T / 4 - reserve T) :
    run T final [(.flush, G)] = some (final + G) := by
  have hb := client_bounded T h held final ran
  have hr := reserve_le T
  have fits : final + G ≤ ceiling T .flush := by
    simp only [ceiling] at start hb ⊢
    rcases hb with hb | hb <;> omega
  simp only [run, ite_eq_left fits]

/-- Before the repair a pin renewal or turn redemption was a control append.
With `T = 64 KiB`, client work fills the stock to its ceiling, one 4 KiB renewal reaches the control ceiling, and a
flush cycle of `2r + 1` bytes is refused; no class can then lower the stock. -/
theorem strands_before :
    run 65536 0 [(.client, 49152), (.control, 4096)] = some 53248 ∧
    run 65536 53248 [(.flush, 8193)] = none := by
  decide

/-- After the repair the same renewal is a client append: it is refused at the client ceiling, and the same flush
cycle is admitted. -/
theorem refused_after :
    run 65536 49152 [(.client, 4096)] = none ∧
    run 65536 49152 [(.flush, 8193)] = some 57345 := by
  decide

/-- The premise of `flush_fits` is needed: one byte more than `T / 4 - r` refuses the cycle from the client ceiling. -/
theorem premise_needed :
    run 65536 49152 [(.flush, 12288)] = some 61440 ∧
    run 65536 49152 [(.flush, 12289)] = none := by
  decide

end RTDB.Writer.LogHeadroom
