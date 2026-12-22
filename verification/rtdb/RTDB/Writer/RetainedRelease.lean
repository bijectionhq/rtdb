import RTDB.Writer.RecordCharge

/-!
# Which acknowledgement lowers the writer's retained log charge

The writer's native log stock is `Committed::retained_bytes` (rust/crates/tx/src/replay.rs), the `Charges` total
(rust/crates/tx/src/replay/charges.rs): one row per applied record above the state's floor, each the keeper charge
`RTDB.Writer.RecordCharge.retained` of its stored length, summed by `RecordCharge.total`. `LogBudget::admit`
(`RTDB.Writer.LogHeadroom`) adds a group's charges to this stock.

The stock falls in exactly one place, `Committed::trim_to`, by `Charges::trim(removed)` with
`removed = min (φ - floor) rows`: the exact sum of the discarded front rows. `trim_to` runs only when a replay read
reports a floor `φ` above the state's floor (`read_prefix`, replay.rs). A continuing seat's read reports
`Stand::floor`, the base of the oldest segment still in its stand (rust/crates/log/src/seat.rs). That base rises only
by `Seat::forget` of the oldest-first prefix of fenced tail segments whose drop answered `DropDisposition::Dropped`
(`SegmentLog::drop_covered`, rust/crates/log/src/segment_log.rs), after which the flush pass refreshes
(rust/crates/writer/src/pipeline/flush.rs). The one other way in is a verify read at the applied head that finds the
keepers trimmed through exactly that head (`replay_order::after_trim` answers `RetainPrefix` only when the reported
floor is the head plus one): the floor then moves inside a retained segment and every row is discarded. A seat
further behind restarts, which is a boot. A boot reads the retained prefix from the keeper's own trimmed base
(`SegmentLog::read_retained_prefix`, rust/crates/log/src/segment_log/retained.rs) and charges every record it reads.

`Ack` names the answers a seat can see and `Prefix.observe` what each does to the stock:

* `dropped base` lowers it by exactly `freed base` (`dropExact`), and by nothing when `base` is not above the floor
  (`notAbove`); `retainPrefix base` does the same at the keepers' intra-segment base;
* `boot` replaces it by the charges of the records the keepers still retain;
* a restorable-floor raise, a keeper's intra-segment trim read only above the applied head, a publication, and a
  drop pass that stops at `StillNeeded`, `Pending` or a failure leave it unchanged (`falls`);
* the rollback of an interrupted or refused candidate restores the stock it started from (`rollbackRestores`). It is
  not a release.

`continuing` and `rebooted` are the separating history: one seat holding positions 6–20 at the least record charge
(242 bytes, `RecordCharge.charge_floor`), segment 6–18 then 19–20, keepers trimmed through 13. The continuing seat
keeps all fifteen charges, a reboot keeps seven, and the drop of segment 6–18 leaves two on either.

Units are retained-charge bytes of one database. A drop deducts at `Dropped`, before the segment's bytes are known to
be absent: a key tombstone, a key lease deadline, a cold page or a third copy can still hold them. This module says
nothing about physical absence.
-/

namespace RTDB.Writer.RetainedRelease

open RTDB.Writer.RecordCharge (total total_append)

theorem total_take_pos (rows : List Nat) (k : Nat) (pos : ∀ r ∈ rows, 0 < r) (hk : 0 < k)
    (len : 0 < rows.length) : 0 < total (rows.take k) := by
  cases rows with
  | nil => simp at len
  | cons r rs =>
    cases k with
    | zero => omega
    | succ k =>
      have hr := pos r (by simp)
      simp only [List.take_succ_cons, total]
      omega

/-- `Committed`'s floor and its `Charges` rows: row `i` charges position `floor + i`. -/
structure Prefix where
  floor : Nat
  rows : List Nat

/-- `Charges::bytes`. -/
def Prefix.held (p : Prefix) : Nat := total p.rows

/-- The rows `trim_to φ` discards. -/
def Prefix.removed (p : Prefix) (φ : Nat) : Nat := min (φ - p.floor) p.rows.length

/-- The charge `trim_to φ` frees: the discarded front rows. -/
def Prefix.freed (p : Prefix) (φ : Nat) : Nat := total (p.rows.take (p.removed φ))

/-- `Committed::trim_to`. -/
def Prefix.trimTo (p : Prefix) (φ : Nat) : Prefix := ⟨φ, p.rows.drop (p.removed φ)⟩

/-- `Charges::add` of each row in order. -/
def Prefix.append (p : Prefix) (cs : List Nat) : Prefix := ⟨p.floor, p.rows ++ cs⟩

/-- `Charges::rollback`. -/
def Prefix.rollback (p : Prefix) (kept : Nat) : Prefix := ⟨p.floor, p.rows.take kept⟩

/-- The trim is exact: what stays plus what is freed is what was held. No truncation. -/
theorem trimExact (p : Prefix) (φ : Nat) : (p.trimTo φ).held + p.freed φ = p.held := by
  have h := RTDB.Writer.RecordCharge.trim_frees p.rows (p.removed φ)
  simp only [RTDB.Writer.RecordCharge.trimmed] at h
  simp only [Prefix.held, Prefix.trimTo, Prefix.freed]
  omega

/-- A floor above the state's floor over a nonempty prefix frees at least one byte. -/
theorem freed_pos (p : Prefix) (φ : Nat) (pos : ∀ r ∈ p.rows, 0 < r) (above : p.floor < φ)
    (len : 0 < p.rows.length) : 0 < p.freed φ :=
  total_take_pos p.rows (p.removed φ) pos (Nat.lt_min.mpr ⟨by omega, len⟩) len

theorem held_append (p : Prefix) (cs : List Nat) : (p.append cs).held = p.held + total cs :=
  total_append p.rows cs

/-- Rolling back an interrupted candidate restores the prefix it started from. -/
theorem rollbackRestores (p : Prefix) (cs : List Nat) : (p.append cs).rollback p.rows.length = p := by
  cases p
  simp [Prefix.append, Prefix.rollback]

/-- The answers a seat can see on its way to a lower stock. -/
inductive Ack where
  /-- `raise_restorable_floor` or `compare_hot_retention` answered with the raised annex. -/
  | floorRaised
  /-- A keeper acknowledged `trim` inside a segment that stays in the stand, and the seat reads only above its
  applied head. -/
  | keeperTrim
  /-- A `RootPublish` or flush cut was applied. -/
  | published
  /-- `drop_covered` forgot an oldest-first prefix of the tail and the refresh read the stand floor `base`. -/
  | dropped (base : Nat)
  /-- A verify read at the applied head met the keepers' trim through exactly that head
  (`TrimProgress::RetainPrefix`); `base` is the head plus one. -/
  | retainPrefix (base : Nat)
  /-- The drop pass stopped at `DropDisposition::StillNeeded`. -/
  | stillNeeded
  /-- The drop pass stopped at `DropDisposition::Pending`. -/
  | pending
  /-- The drop pass stopped at an error, including an unknown send. -/
  | failed
  /-- A boot read the retained prefix from the keepers' trimmed base `base`, charging `rows`. -/
  | boot (base : Nat) (rows : List Nat)

/-- What each answer does to the stock. -/
def Prefix.observe (p : Prefix) : Ack → Prefix
  | .dropped base => if p.floor < base then p.trimTo base else p
  | .retainPrefix base => if p.floor < base then p.trimTo base else p
  | .boot base rows => ⟨base, rows⟩
  | _ => p

/-- Only a forgotten drop, a retained prefix at the head or a boot can lower the stock. -/
theorem falls (p : Prefix) (a : Ack) (lt : (p.observe a).held < p.held) :
    (∃ base, a = .dropped base) ∨ (∃ base, a = .retainPrefix base) ∨ ∃ base rows, a = .boot base rows := by
  cases a with
  | dropped base => exact .inl ⟨base, rfl⟩
  | retainPrefix base => exact .inr (.inl ⟨base, rfl⟩)
  | boot base rows => exact .inr (.inr ⟨base, rows, rfl⟩)
  | floorRaised => exact absurd lt (Nat.lt_irrefl _)
  | keeperTrim => exact absurd lt (Nat.lt_irrefl _)
  | published => exact absurd lt (Nat.lt_irrefl _)
  | stillNeeded => exact absurd lt (Nat.lt_irrefl _)
  | pending => exact absurd lt (Nat.lt_irrefl _)
  | failed => exact absurd lt (Nat.lt_irrefl _)

/-- A forgotten drop above the floor deducts exactly the discarded rows. -/
theorem dropExact (p : Prefix) (base : Nat) (above : p.floor < base) :
    p.observe (.dropped base) = p.trimTo base ∧ (p.trimTo base).held + p.freed base = p.held :=
  ⟨ite_eq_left above, trimExact p base⟩

/-- A drop that leaves the stand floor at or below the state's floor deducts nothing. -/
theorem notAbove (p : Prefix) (base : Nat) (below : base ≤ p.floor) :
    p.observe (.dropped base) = p :=
  ite_eq_right (Nat.not_lt.mpr below)

/-- The charge a drop to `base` frees. -/
def dropFreed (p : Prefix) (base : Nat) : Nat := if p.floor < base then p.freed base else 0

theorem observeDropped (p : Prefix) (base : Nat) :
    (p.observe (.dropped base)).held + dropFreed p base = p.held := by
  by_cases h : p.floor < base
  · rw [(dropExact p base h).1]
    show (p.trimTo base).held + (if p.floor < base then p.freed base else 0) = p.held
    rw [ite_eq_left h]
    exact trimExact p base
  · rw [notAbove p base (Nat.not_lt.mp h)]
    show p.held + (if p.floor < base then p.freed base else 0) = p.held
    simp only [ite_eq_right h, Nat.add_zero]

/-- A verify read at the head that meets the keepers' trim through that head empties the stock. -/
theorem retainAll (p : Prefix) : (p.observe (.retainPrefix (p.floor + p.rows.length))).held = 0 := by
  obtain ⟨φ, rows⟩ := p
  cases rows with
  | nil =>
    have no : ¬ φ < φ + ([] : List Nat).length := Nat.lt_irrefl φ
    show (if φ < φ + ([] : List Nat).length then Prefix.trimTo ⟨φ, []⟩ (φ + ([] : List Nat).length)
      else (⟨φ, []⟩ : Prefix)).held = 0
    rw [ite_eq_right no]
    rfl
  | cons r rs =>
    have above : φ < φ + (r :: rs).length := by
      simp only [List.length_cons]
      omega
    have all : min (φ + (r :: rs).length - φ) (r :: rs).length = (r :: rs).length := by omega
    show (if φ < φ + (r :: rs).length then Prefix.trimTo ⟨φ, r :: rs⟩ (φ + (r :: rs).length)
      else (⟨φ, r :: rs⟩ : Prefix)).held = 0
    rw [ite_eq_left above]
    show total ((r :: rs).drop (min (φ + (r :: rs).length - φ) (r :: rs).length)) = 0
    rw [all, List.drop_length]
    rfl

/-- An unknown append of `cs` of which recovery keeps the first `k`: the stock gains exactly their charges, never more
than the group's, and a trim through the recovered head read there still empties it. -/
theorem unknownSettled (p : Prefix) (cs : List Nat) (k : Nat) :
    (p.append (cs.take k)).held = p.held + total (cs.take k) ∧
    (p.append (cs.take k)).held ≤ (p.append cs).held ∧
    ((p.append (cs.take k)).observe
      (.retainPrefix (p.floor + (p.append (cs.take k)).rows.length))).held = 0 := by
  have kept := held_append p (cs.take k)
  have whole := held_append p cs
  have part := (RTDB.Writer.RecordCharge.unknown_refresh p.rows cs k).2.2.1
  exact ⟨kept, by omega, retainAll (p.append (cs.take k))⟩

/-! ## The separating history -/

/-- Positions 6–20 at the least record charge: segment 6–18, then 19–20. -/
def seat : Prefix := ⟨6, List.replicate 15 242⟩

/-- A continuing seat after the keepers trimmed through 13 inside segment 6–18: the trim and the floor raise are
answered, and the stand floor is still 6. -/
def continuing : Prefix := (seat.observe .keeperTrim).observe .floorRaised

/-- A boot after the same trim reads 14–20 from the keepers. -/
def rebooted : Prefix := seat.observe (.boot 14 (List.replicate 7 242))

theorem separated :
    continuing.held = 15 * 242 ∧ rebooted.held = 7 * 242 ∧
      (continuing.observe (.dropped 19)).held = 2 * 242 ∧ (rebooted.observe (.dropped 19)).held = 2 * 242 ∧
      dropFreed continuing 19 = 13 * 242 ∧ dropFreed rebooted 19 = 5 * 242 := by
  decide

end RTDB.Writer.RetainedRelease
