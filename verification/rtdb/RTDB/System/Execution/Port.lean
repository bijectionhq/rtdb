import RTDB.Core.Resolve
import RTDB.Log.Port
import RTDB.Core.Temporal.EventAdmission
import RTDB.System.Execution.ErasureRead
import RTDB.Read.EpochView
import RTDB.Erase.Inflight

set_option autoImplicit false

namespace RTDB.System.Execution

open Core

/-- Guard validation scans committed frames at their physical predecessor coordinates. -/
theorem guard_checks_actual_committed_slots {Value : Type} (view : Log.View (Option (Framed Value)))
    (projection : Resolve.Guard.TouchProjection) (historyFloor : Pos) (guards : List Resolve.Guard) :
    Resolve.Guard.admitWithEraseRanges projection (view.history.map frameEntry) historyFloor guards = .ok () ↔
      (∀ guard ∈ guards, historyFloor ≤ guard.since ∧ guard.since ≤ view.head) ∧
      ∀ guard ∈ guards, ∀ frame position,
        view.history[position - 1]? = some (some frame) → guard.since < position → position ≤ view.head →
        Resolve.Guard.entryTouchesWithEraseRanges projection guard (some frame.stored.entry) = false := by
  rw [Resolve.guard_exact]
  simp only [List.length_map, List.getElem?_map, Nat.lt_succ_iff, Log.View.head]
  apply and_congr_right
  intro _
  constructor
  · intro guardHolds guard known frame position located after within
    exact guardHolds guard known (some frame.stored.entry) position (by simp [located, frameEntry]) after within
  · intro framesHold guard known entry position projected after within
    cases located : view.history[position - 1]? with
    | none => simp [located] at projected
    | some slot =>
      have agrees : frameEntry slot = entry := by simpa [located] using projected
      rw [← agrees]
      cases slot with
      | none => rfl
      | some frame => exact framesHold guard known frame position located after within

/-- The selected frame supplies the operations. Holes count toward positions
and control entries have no row operations. -/
theorem committed_op_refuses {Value : Type} (view : Log.View (Option (Framed Value)))
    (projection : Resolve.Guard.TouchProjection) (historyFloor : Pos) (guards : List Resolve.Guard)
    (guard : Resolve.Guard) (member : guard ∈ guards) (frame : Framed Value) (position : Pos)
    (located : view.history[position - 1]? = some (some frame))
    (after : guard.since < position) (within : position ≤ view.head)
    (batch : Batch Value) (recorded : frame.stored.entry = .batch batch)
    (op : Op Value) (written : op ∈ batch.ops)
    (hit : Resolve.Guard.opTouches projection guard op = true) :
    Resolve.Guard.admitWithEraseRanges projection (view.history.map frameEntry) historyFloor guards ≠ .ok () := by
  intro allowed
  have quiet := ((guard_checks_actual_committed_slots view projection historyFloor guards).mp allowed).2
    guard member frame position located after within
  rw [recorded] at quiet
  have touched : batch.ops.any (Resolve.Guard.opTouches projection guard) = true :=
    List.any_eq_true.mpr ⟨op, written, hit⟩
  simp [Resolve.Guard.entryTouchesWithEraseRanges, touched] at quiet

/-- All groups see one predecessor. This equivalence preserves acceptance only.
The earliest competing slot and the ordinal within a tie remain observable. -/
theorem grouped_guard_verdict {Value : Type} (view : Log.View (Option (Framed Value)))
    (projection : Resolve.Guard.TouchProjection) (historyFloor : Pos) (groups : List (List Resolve.Guard)) :
    Resolve.Guard.admitWithEraseRanges projection (view.history.map frameEntry) historyFloor groups.flatten = .ok () ↔
      ∀ group ∈ groups,
        Resolve.Guard.admitWithEraseRanges projection (view.history.map frameEntry) historyFloor group = .ok () := by
  simp only [guard_checks_actual_committed_slots, List.mem_flatten]
  constructor
  · rintro ⟨basis, quiet⟩ group included
    exact ⟨fun guard member => basis guard ⟨group, included, member⟩,
      fun guard member => quiet guard ⟨group, included, member⟩⟩
  · intro each
    constructor
    · rintro guard ⟨group, included, member⟩
      exact (each group included).1 guard member
    · rintro guard ⟨group, included, member⟩
      exact (each group included).2 guard member

/-- Two occurrences can expose different competing positions. A deletion
cannot cancel an earlier insertion. Removing the earlier observation admits
the later one, even though both name the same address. -/
theorem transient_insert_and_guard_order :
    let table : TableRef := ⟨"public", "t"⟩
    let range : Resolve.GuardRange := ⟨[4], some [8], by decide_cbv⟩
    let early : Resolve.Guard := ⟨table, range, 1⟩
    let late : Resolve.Guard := ⟨table, range, 3⟩
    let key : Resolve.Guard.TouchProjection := ⟨fun _ _ => [5], fun _ => []⟩
    let iid : Iid := Vector.replicate 16 1
    let h : List (Option (Entry Unit)) := [none,
      some (.batch ⟨1, [.put table iid ⟨0, 1⟩ ()], none, none⟩),
      some (.batch ⟨2, [.delete table iid ⟨0, 1⟩], none, none⟩)]
    Resolve.Guard.admitWithEraseRanges key h 1 [late, early] = .error (.touched 1 2) ∧
    Resolve.Guard.admitWithEraseRanges key h 1 [early, late] = .error (.touched 0 2) ∧
    Resolve.Guard.admitWithEraseRanges key h 1 [late] = .ok () ∧
    Resolve.Guard.admitWithEraseRanges key h 1 [late, {early with since := 0}] = .error (.basisRetired 1 0 1) := by
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem authenticated_erase_range_refuses_an_overlapping_guard :
    let table : TableRef := ⟨"public", "t"⟩
    let range : Resolve.GuardRange := ⟨[4], some [8], by decide_cbv⟩
    let guard : Resolve.Guard := ⟨table, range, 0⟩
    let ownership : Resolve.Guard.TouchProjection := ⟨fun _ _ => [], fun _ => [range]⟩
    let digest : Digest := Vector.replicate 32 0
    let frame : Framed Unit := ⟨1, ⟨digest, none⟩,
      ⟨.batch ⟨1, [.erase ⟨table, []⟩ 1], none, none⟩, digest⟩⟩
    let view : Log.View (Option (Framed Unit)) := ⟨[some frame], 0, Nat.zero_le _⟩
    Resolve.Guard.admitWithEraseRanges ownership (view.history.map frameEntry) 0 [guard] =
      .error (.touched 0 1) := by
  cbv

namespace SessionBasis

open RTDB.Read.CutView RTDB.Read.CutView.Historical
open RTDB.Core.Temporal RTDB.Core.Temporal.EventAdmission

/-- After admission only Home can answer, including a scan that returns no rows.
A guard from the batch names the selected durable position, even under a private clock.
The catalog and the conflict check use the same physical interval. -/
theorem home_guard_iff {Value : Type} (view : Log.View (Option (Framed Value)))
    (projection : Resolve.Guard.TouchProjection) (historyFloor sessionFloor database : Nat)
    (base : Prefix) (whole : Bool) (pin : Pin) (table : TableRef) (range : Resolve.GuardRange) :
    let guard : Resolve.Guard := ⟨table, range, base.position⟩
    (partition base database whole pin = some base ∧
      ahead base.position sessionFloor = false ∧
      Resolve.Guard.admitWithEraseRanges projection (view.history.map frameEntry) historyFloor [guard] = .ok ()) ↔
    base.placed = false ∧ base.database = database ∧ whole = true ∧ pin = .whole ∧
      Logkeeper.Catalog.CutView.admitted ⟨base.position, max historyFloor sessionFloor, view.head⟩ = true ∧
      ∀ frame position, view.history[position - 1]? = some (some frame) →
        base.position < position → position ≤ view.head →
        Resolve.Guard.entryTouchesWithEraseRanges projection guard (some frame.stored.entry) = false := by
  dsimp only
  rw [partition_iff, guard_checks_actual_committed_slots,
    ← RTDB.Read.EpochView.select_admitted_iff_catalog, select_admitted_iff]
  simp [ahead, Nat.max_le, and_assoc, and_left_comm, and_comm]

/-- Every same-database floor is an observer. Identical recorded times across a
control slot do not permit discarding the position. -/
theorem floors_separate (a b : Nat) :
    (∀ floor, ahead a floor = ahead b floor) ↔ a = b := by
  constructor
  · intro agree
    have left := agree a
    have right := agree b
    simp [ahead] at left right
    omega
  · rintro rfl _
    rfl

/-- The receiving session joins only the incoming component for this database.
The same criterion applies before and after a transaction installs its private key. -/
theorem restored_catalog (db source floor incoming head position : Nat) :
    Logkeeper.Catalog.CutView.admitted
      ⟨position, if db = source then max floor incoming else floor, head⟩ = true ↔
    Logkeeper.Catalog.CutView.admitted ⟨position, floor, head⟩ = true ∧
      (db = source → incoming ≤ position) := by
  rw [← RTDB.Read.EpochView.select_admitted_iff_catalog,
    ← RTDB.Read.EpochView.select_admitted_iff_catalog]
  exact restored_floor db source floor incoming head position

/-- Only the whole pin reaches either SQL consumer.
Consequently the former owner-specific time branch is unreachable after admission,
even for a non-Home placement and an empty overlay. -/
theorem resident_limit (base : Prefix) (database : Nat) (whole : Bool) (pin : Pin)
    (accepted : partition base database whole pin = some base)
    (resident owner : Option Int) (placed overlay : Bool) :
    (match pin with
    | .whole => resident
    | .missing _ | .observed .. => if placed && !overlay then owner else resident) = resident := by
  have exactPin := ((partition_iff base base database whole pin).mp accepted).2.2.2.1
  subst pin
  rfl

/-- The scan checks the original capture before filtering.
The outer option distinguishes a failed conversion from an admitted untimed cut.
At the session boundary the capture is the singleton supplied by the opener. -/
theorem scan_inventory_iff (base : Prefix) (database : Nat) (basis : Option (Option Int))
    (parts : List (Bool × Pin)) :
    (!parts.isEmpty && basis.isSome &&
      parts.all (fun part => (partition base database part.1 part.2).isSome)) = true ↔
    parts ≠ [] ∧ basis ≠ none ∧
      ∀ part ∈ parts, base.placed = false ∧ base.database = database ∧
        part.1 = true ∧ part.2 = .whole := by
  have one (part : Bool × Pin) :
      (partition base database part.1 part.2).isSome = true ↔
      base.placed = false ∧ base.database = database ∧ part.1 = true ∧ part.2 = .whole := by
    rw [Option.isSome_iff_exists]
    simp only [partition_iff]
    constructor
    · rintro ⟨_, clear, same, full, pin, _⟩
      exact ⟨clear, same, full, pin⟩
    · rintro ⟨clear, same, full, pin⟩
      exact ⟨base, clear, same, full, pin, rfl⟩
  simp only [Bool.and_eq_true, List.all_eq_true, one]
  cases parts <;> cases basis <;> simp

/-- A successful sequence of explicit caps on a timed partition.
An absent request leaves the installed cap unchanged. -/
theorem cap_exact (initial t : Int) (caps : List Int) :
    t ≤ caps.foldl min initial ↔ t ≤ initial ∧ ∀ cap ∈ caps, t ≤ cap := by
  induction caps generalizing initial with
  | nil => simp
  | cons cap rest ih =>
    rw [List.foldl_cons, ih, Int.le_min]
    simp [and_assoc]

/-- Once resident, a second copy of the requested cap has no observable
effect for any later narrowing or window, even with arbitrary captured masks.
The temporal cut can be the private tip. The erasure position is the held head.
No claim is made about replay before residency or a failed cap installation. -/
theorem opened_event_without_cap_copy (head cut seen clock time : Int)
    (prior future : List Int) (system valid : Sel) (clamp erase : Bool)
    (masks : List CapturedErase) (held iid ordinal : Nat) :
    let installed := prior.foldl min head
    let observe := fun limit =>
      EventAdmission.admitEvent ⟨cut, seen, (window (min cut limit) clock system valid clamp).system.hi⟩
        time erase (hidesVersion masks held iid time ordinal)
    observe (future.foldl min (prior.foldl min installed)) =
      observe (future.foldl min installed) := by
  have tight : prior.foldl min head ≤ head ∧ ∀ c ∈ prior, prior.foldl min head ≤ c :=
    (cap_exact head _ prior).mp (Int.le_refl _)
  have same : prior.foldl min (prior.foldl min head) = prior.foldl min head :=
    Int.le_antisymm ((cap_exact _ _ prior).mp (Int.le_refl _)).1
      ((cap_exact _ _ prior).mpr ⟨Int.le_refl _, tight.2⟩)
  dsimp only
  rw [same]

/-- Derive the exclusive bound from the actual SQL selector after all
successful narrowings, then retain the physical horizons through arbitrary
log growth. This fixes the held view, never a future delivery permission. -/
theorem held_window_after_growth {Value : Type}
    {earlier later : Log.View (Compose.Database.Slot Value)}
    (valid : WF (earlier.history.filterMap Core.frameEntry)) (grows : earlier.Grows later)
    {cut seen : Pos} (ordered : cut ≤ seen) (within : seen ≤ earlier.head)
    (caps : List Int) (clock : Int) (system validTime : Sel) (clamp : Bool) :
    let limit := caps.foldl min (recordedTimeThrough earlier cut)
    let upper := (window limit clock system validTime clamp).system.hi
    physicalReadBasis later cut seen upper =
      some ⟨recordedTimeThrough earlier cut, recordedTimeThrough earlier seen, upper⟩ := by
  let limit := caps.foldl min (recordedTimeThrough earlier cut)
  let upper := (window limit clock system validTime clamp).system.hi
  have tight : limit ≤ recordedTimeThrough earlier cut :=
    ((cap_exact (recordedTimeThrough earlier cut) limit caps).mp (Int.le_refl limit)).1
  have bounded : upper ≤ limit + 1 :=
    cap_le_cut_successor (cut := limit) (clock := clock) (system := system)
      (valid := validTime) (clampValid := clamp)
  have legal : upper ≤ recordedTimeThrough earlier cut + 1 :=
    Int.le_trans bounded (Int.add_le_add_right tight 1)
  exact physical_read_basis_stable_at_old_pair grows
    (physical_basis_from_positions earlier valid ordered within legal)

open RTDB.Erase.Inflight

/-- A compacted run precedes the remaining exact admissions.
Only a reader at or past its endpoint can proceed to the full suffix and
family ledger decision. Retirement and witness availability remain external. -/
theorem compacted_then_exact (start last held : Nat) (middle : List Nat)
    (ordered : start ≤ last) (bounded : ∀ p ∈ middle, p ≤ last)
    (lookup : Nat → Option Nat) (history : List (Nat × Int)) (ledger : Option Int) (upper : Int) :
    (last ≤ held ∧ ∃ result,
      resolveOwn lookup (history.filter fun pair => decide (held < pair.1)) none = some result ∧
      beforeEach (upper + deliveryMargin) result ∧ beforeEach (upper + deliveryMargin) ledger) ↔
    (∀ p ∈ start :: (middle ++ [last]), p ≤ held) ∧
      beforeEach (upper + deliveryMargin) ledger ∧
      ∀ pair ∈ history, held < pair.1 → ∃ micros, lookup pair.1 = some micros ∧
        acknowledgeable ⟨pair.2, micros⟩ deliveryMargin (some upper) := by
  rw [delivery_from_fold]
  have crossed := compacted_span_refusal start last held middle ordered bounded
  have safe : last ≤ held ↔ ∀ p ∈ start :: (middle ++ [last]), p ≤ held := by
    constructor
    · intro covered p member
      exact Nat.le_of_not_gt fun missed => (Nat.not_lt_of_ge covered) (crossed.mpr ⟨p, member, missed⟩)
    · intro all
      exact all last (by simp)
  rw [safe]

theorem controls_overlay_and_late_erase :
    ahead 1024 1025 = true ∧ ahead 1025 1025 = false ∧
    admitGenesis 0 false (some 0) = .skip ∧
    EventAdmission.admitEvent ⟨10, 20, 11⟩ 20 false false = .skip ∧
    EventAdmission.admitEvent ⟨20, 20, 21⟩ 20 false false = .apply ∧
    EventAdmission.admitEvent ⟨20, 20, 11⟩ 20 false false = .skip ∧
    EventAdmission.admitEvent ⟨10, 20, 11⟩ 20 true false = .apply ∧
    hidesVersion [⟨1025, 20, 0, 7⟩] 1024 7 10 0 = false ∧
    hidesVersion [⟨1025, 20, 0, 7⟩] 1025 7 10 0 = true := by
  decide

end SessionBasis

end RTDB.System.Execution
