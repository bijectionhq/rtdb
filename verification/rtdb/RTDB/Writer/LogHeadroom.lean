/-!
# Native log admission classes

The writer's only reservation of native log bytes is `LogBudget::admit` with the class ceiling
`log_headroom::limit` (rust/crates/writer/src/pipeline/log_headroom.rs, bound by link area `log_headroom`) of the rung
`LogAppend::rung` (rust/crates/writer/src/pipeline.rs) gives, the class chosen in `Authority::prepare_inner`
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

/-- `ERASURE_RESERVE_RECORDS`. -/
def erasureReserve : Nat := 2 ^ 24

/-- `takes_reserve` (packs.rs), which has this value as its Verus contract: a record may draw on the reserve when it commits
nothing beyond erasure, or when it also erases a version the database stores. -/
def takes (beyond erases : Bool) : Bool := !beyond || erases

/-- A submit commits whole, so one with an effective erase draws on the reserve with everything it writes. -/
theorem effective_erase_takes (beyond : Bool) : takes beyond true = true := by simp [takes]

/-- An erase that selects nothing carries no other write through. -/
theorem idle_erase_carries_nothing : takes true false = false := rfl

/-- The most bytes the evidence of one client record holds: its header and record leaf (asserted beside
`CONTINUING_FRAME_HEADER_MAX_BYTES`) and the seal of a batch it is alone in. The body enters only through its digest, so
this does not depend on the operations of the submit. -/
def openingBytes : Nat := 160
def batchSealBytes : Nat := 184

/-- The whole reserve leaves less than 6 GiB of evidence. -/
theorem reserve_bytes (records : Nat) (within : records ≤ erasureReserve) :
    records * (openingBytes + batchSealBytes) < 6 * 2 ^ 30 := by
  simp only [erasureReserve, openingBytes, batchSealBytes] at *
  omega

/-- `spent_past_limit` (packs.rs), which has this value as its Verus contract: the erasure records appended past the limit
after a group of client work, or `none` when the group waits. `erasures` is `none` for a group with a record that
does not `takes` the reserve. -/
def past (room : Bool) (erasures : Option Nat) (spent : Nat) : Option Nat :=
  if room then some 0 else
    match erasures with
    | some n => if spent + n ≤ erasureReserve then some (spent + n) else none
    | none => none

/-- Work that does not take the reserve waits without room. -/
theorem ordinary_waits (spent : Nat) : past false none spent = none := rfl

/-- The client groups in order while the stock has no room: `none` for other work, `some n` for `n` erasure records. A group
that waits appends nothing and leaves the count. -/
def pastAll : Nat → List (Option Nat) → Nat
  | spent, [] => spent
  | spent, group :: rest => pastAll ((past false group spent).getD spent) rest

def erased : List (Option Nat) → Nat
  | [] => 0
  | group :: rest => group.getD 0 + erased rest

theorem pastAll_le (groups : List (Option Nat)) : ∀ spent, pastAll spent groups ≤ spent + erased groups := by
  induction groups with
  | nil => intro spent; simp [pastAll, erased]
  | cons group rest ih =>
      intro spent
      have tail := ih ((past false group spent).getD spent)
      have head : (past false group spent).getD spent ≤ spent + group.getD 0 := by
        cases group with
        | none => simp [past]
        | some n =>
            by_cases fits : spent + n ≤ erasureReserve <;> simp [past, fits]
      simp only [pastAll, erased]
      omega

/-- An erase waits only behind erasures. Whatever other work was offered and whatever evidence it left, an erase of `n`
records is admitted while the erasures offered since the stock had room leave `n` of the reserve. -/
theorem erasures_wait_only_for_erasures (groups : List (Option Nat)) (n : Nat)
    (fits : erased groups + n ≤ erasureReserve) :
    past false (some n) (pastAll 0 groups) = some (pastAll 0 groups + n) := by
  have := pastAll_le groups 0
  have within : pastAll 0 groups + n ≤ erasureReserve := by omega
  simp [past, within]

/-- Erasures past the limit are bounded too. -/
theorem past_bounded {erasures : Option Nat} {spent after : Nat} (h : past false erasures spent = some after) :
    after ≤ erasureReserve := by
  cases erasures with
  | none => simp [past] at h
  | some n =>
      by_cases fits : spent + n ≤ erasureReserve
      · simp [past, fits] at h; omega
      · simp [past, fits] at h

/-- Control: a spent reserve admits no further erase. -/
theorem spent_reserve_waits : past false (some 1) erasureReserve = none := by
  simp [past]

/-- `LogAppend`, lowest ceiling first.
`client` holds application batches, erasures included (`LogAppend::Erasure` has the same ceiling), history pin placements and renewals (a cursor pin's acknowledgement advance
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

/-- `log_headroom::limit`. -/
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
