import RTDB.Transaction.Instant
import RTDB.Read.Instant

/-!
For one series and one instant, a slot is a row of a transaction block together
with the column of its base and delta bitmaps at that row's index.
The row type includes its label, attachments and value.
Projecting the slot list retains these columns together, even across a floor.
-/
namespace RTDB.Erase.Instant

open RTDB.Transaction.Instant

variable {α : Type}

structure Slot (α : Type) where
  row : α
  born : Nat
  base : Bool
  bits : List Nat

def Slot.openAt (s : Slot α) (cut : Nat) : Bool :=
  decide (s.born ≤ cut) && !s.base && !s.bits.any (fun v => decide (v ≤ cut))

def scan (cut : Nat) : List (Slot α) → List α
  | [] => []
  | s :: ss => if s.openAt cut then s.row :: scan cut ss else scan cut ss

def seal (floor : Nat) (s : Slot α) : Slot α :=
  { s with base := s.base || s.bits.any (fun v => decide (v ≤ floor)),
           bits := s.bits.filter (fun v => decide (floor < v)) }

theorem seal_exact (floor cut : Nat) (retained : floor ≤ cut) (s : Slot α) :
    (seal floor s).openAt cut = s.openAt cut := by
  have split : (s.bits.any (fun v => decide (v ≤ floor)) ||
      (s.bits.filter (fun v => decide (floor < v))).any (fun v => decide (v ≤ cut))) =
      s.bits.any (fun v => decide (v ≤ cut)) := by
    apply Bool.eq_iff_iff.mpr
    simp only [Bool.or_eq_true, List.any_eq_true, List.mem_filter, decide_eq_true_eq]
    constructor
    · rintro (⟨v, h, le⟩ | ⟨v, ⟨h, _⟩, le⟩)
      · exact ⟨v, h, Nat.le_trans le retained⟩
      · exact ⟨v, h, le⟩
    · rintro ⟨v, h, le⟩
      by_cases old : v ≤ floor
      · exact Or.inl ⟨v, h, old⟩
      · exact Or.inr ⟨v, ⟨h, Nat.lt_of_not_ge old⟩, le⟩
  simp only [Slot.openAt, seal]
  rw [← split]
  cases s.base <;> cases s.bits.any (fun v => decide (v ≤ floor)) <;> simp

theorem seal_scan (floor cut : Nat) (retained : floor ≤ cut) (ss : List (Slot α)) :
    scan cut (ss.map (seal floor)) = scan cut ss := by
  induction ss with
  | nil => rfl
  | cons s ss ih =>
    rw [List.map_cons, scan, scan, seal_exact floor cut retained, ih]

/-- Every surviving row keeps its own history, including bits after a deleted slot. -/
theorem rewrite_scan (cut : Nat) (keep : α → Bool) (ss : List (Slot α)) :
    scan cut (ss.filter (fun s => keep s.row)) = (scan cut ss).filter keep := by
  induction ss with
  | nil => rfl
  | cons s ss ih =>
    cases h : keep s.row <;> cases b : s.openAt cut <;> simp [scan, h, b, ih]

def retract (v : Nat) (s : Slot α) : Slot α := { s with bits := v :: s.bits }

theorem retract_scan (cut v : Nat) (ss : List (Slot α)) :
    scan cut (ss.map (retract v)) = if v ≤ cut then [] else scan cut ss := by
  induction ss with
  | nil => simp [scan]
  | cons s ss ih =>
    by_cases h : v ≤ cut <;> simp [scan, retract, Slot.openAt, h, ih]

/-- At one instant, an untouched transaction has no bitmap and no append.
A touched transaction retracts older slots before optionally adding a fresh one. -/
def persist (v : Nat) (change : Option (Option α)) (ss : List (Slot α)) : List (Slot α) :=
  match change with
  | none => ss
  | some none => ss.map (retract v)
  | some (some row) => ⟨row, v, false, []⟩ :: ss.map (retract v)

theorem persist_scan (cut v : Nat) (change : Option (Option α)) (ss : List (Slot α)) :
    scan cut (persist v change ss) =
      if v ≤ cut then (change.map Option.toList).getD (scan cut ss) else scan cut ss := by
  rcases change with _ | (_ | row) <;> by_cases h : v ≤ cut <;>
    simp [persist, scan, Slot.openAt, retract_scan, h]

/-- The mask at delivery can be stronger than the one applied when sealing the image. -/
theorem checkpoint_scan (cut floor : Nat) (retained : floor ≤ cut)
    (keep allowed : α → Bool) (covers : ∀ row, allowed row = true → keep row = true)
    (ss : List (Slot α)) :
    (scan cut ((ss.filter (fun s => keep s.row)).map (seal floor))).filter allowed =
      (scan cut ss).filter allowed := by
  rw [seal_scan floor cut retained, rewrite_scan, List.filter_filter]
  apply List.filter_congr
  intro row _
  cases h : allowed row with
  | false => simp
  | true => simp [covers row h]

/-- At the target cut, equivalent decoded images stay equivalent through a suffix,
including a suffix that supersedes a physically removed row. -/
theorem resume_scan (cut : Nat) (allowed : α → Bool)
    (delta : Commit α → Option (Option α)) (suffix : List (Commit α))
    (left right : List (Slot α))
    (same : (scan cut left).filter allowed = (scan cut right).filter allowed) :
    (scan cut (suffix.foldl (fun ss e => persist e.version (delta e) ss) left)).filter allowed =
      (scan cut (suffix.foldl (fun ss e => persist e.version (delta e) ss) right)).filter allowed := by
  induction suffix generalizing left right with
  | nil => exact same
  | cons e rest ih =>
    simp only [List.foldl_cons]
    apply ih
    rw [persist_scan, persist_scan]
    cases delta e <;> by_cases h : e.version ≤ cut <;> simp [h, same]

def delta (t : Int) (e : Commit α) : Option (Option α) :=
  match reduce t e.edits with
  | (false, none) => none
  | (_, replacement) => some replacement

def write (t : Int) (ss : List (Slot α)) (e : Commit α) : List (Slot α) :=
  persist e.version (delta t e) ss

theorem write_scan (t : Int) (cut : Nat) (ss : List (Slot α)) (old : Option α)
    (same : scan cut ss = old.toList) (e : Commit α) :
    scan cut (write t ss e) =
      (if e.version ≤ cut then step t old e else old).toList := by
  unfold write
  rw [persist_scan, same]
  unfold delta step overlay
  rcases h : reduce t e.edits with ⟨hit, row⟩
  cases hit <;> cases row <;> by_cases inside : e.version ≤ cut <;> simp [inside]

theorem replay_scan (t : Int) (cut : Nat) (log : List (Commit α))
    (ss : List (Slot α)) (old : Option α) (same : scan cut ss = old.toList) :
    scan cut (log.foldl (write t) ss) =
      ((log.filter (fun e => decide (e.version ≤ cut))).foldl (step t) old).toList := by
  induction log generalizing ss old with
  | nil => exact same
  | cons e rest ih =>
    rw [List.foldl_cons, ih _ _ (write_scan t cut ss old same e)]
    by_cases inside : e.version ≤ cut <;> simp [inside]

/-- At every admitted cut, reconstruct from the compacted, scrubbed checkpoint and
the ordered suffix. The authenticated decode must return the sealed slots.
Delivery checks the current family closure and the reader's label scope. -/
theorem checkpoint_live (t : Int) (v : Logkeeper.Catalog.CutView.View)
    (prefixLog suffix : List (Commit α)) (decoded : List (Slot α))
    (kept openUnit label expiry : α → Bool)
    (monotone : ∀ row, openUnit row = true → kept row = true)
    (installed : decoded = (((prefixLog.foldl (write t) []).filter
      (fun s => kept s.row)).map (seal v.floor)))
    (hf : v.floor ≤ v.cut) (hh : v.cut ≤ v.head) :
    let allowed := fun row => openUnit row && label row && expiry row
    some ((scan v.cut (suffix.foldl (write t) decoded)).filter allowed) =
      (live t v (prefixLog ++ suffix)).map (fun row => row.toList.filter allowed) := by
  intro allowed
  rw [live_at_cut t v _ hf hh, installed]
  have covers : ∀ row, allowed row = true → kept row = true := by
    intro row h
    exact monotone row (Bool.and_eq_true.mp (Bool.and_eq_true.mp h).1).1
  have same := checkpoint_scan v.cut v.floor hf kept allowed covers
    (prefixLog.foldl (write t) [])
  have resumed := resume_scan v.cut allowed (delta t) suffix _ _ same
  change (scan v.cut (suffix.foldl (write t) _)).filter allowed =
    (scan v.cut (suffix.foldl (write t) (prefixLog.foldl (write t) []))).filter allowed at resumed
  rw [resumed, ← List.foldl_append, replay_scan t v.cut _ [] none rfl] <;> rfl

/-- The admitted staged overlay is ephemeral. Its synthetic position includes it at
the queried cut even when the durable suffix already has later commits.
The predecessor and the next boundary use the same filtered domain. -/
theorem staged_boundaries (v : Logkeeper.Catalog.CutView.View)
    (prefixLog suffix : List (Commit α)) (staged : List (Op α))
    (decoded : Int → List (Slot α)) (kept openUnit label expiry : α → Bool)
    (monotone : ∀ row, openUnit row = true → kept row = true)
    (installed : ∀ i, decoded i = (((prefixLog.foldl (write i) []).filter
      (fun s => kept s.row)).map (seal v.floor)))
    (hf : v.floor ≤ v.cut) (hh : v.cut ≤ v.head) (t x : Int) :
    let tailLog := suffix ++ [Commit.mk v.cut staged]
    let allowed := fun row => openUnit row && label row && expiry row
    let stored := fun i => (scan v.cut (tailLog.foldl (write i) (decoded i))).filter allowed ≠ []
    let logical := fun i => ∃ a, live i v (prefixLog ++ tailLog) = some a ∧
      a.toList.filter allowed ≠ []
    (RTDB.Read.Instant.predecessor stored t x ↔ RTDB.Read.Instant.predecessor logical t x) ∧
    (RTDB.Read.Instant.horizon stored t x ↔ RTDB.Read.Instant.horizon logical t x) := by
  intro tailLog allowed stored logical
  have eq : stored = logical := by
    funext i
    have observed := checkpoint_live i v prefixLog tailLog (decoded i) kept openUnit label expiry
      monotone (installed i) hf hh
    simp only [live_at_cut i v _ hf hh, Option.map_some, Option.some.injEq] at observed
    apply propext
    unfold stored logical allowed
    rw [live_at_cut i v _ hf hh, observed]
    simp
  rw [eq]
  exact ⟨Iff.rfl, Iff.rfl⟩

/-- Dropping an erased replacement from the edit stream would resurrect the old value. -/
example : scan 2 ((([⟨1, [.put 7 11]⟩, ⟨2, [.put 7 22]⟩] : List (Commit Nat)).foldl
    (write 7) []).filter (fun s => s.row != 22)) = [] ∧
    scan 2 (([⟨1, [.put 7 11]⟩] : List (Commit Nat)).foldl (write 7) []) = [11] := by
  decide

namespace Packed

/-- At one signed start, each source slot contributes an origin and a payload.
The output block number is immaterial once its columns have been joined by slot. -/
def stamp (s : Slot α) : Slot (Nat × α) :=
  ⟨(s.born, s.row), s.born, s.base, s.bits⟩

/-- The last creation in a settled run lies between each origin and the floor.
An unsettled creation stays in its own block. The upper bound need not survive purge as a row. -/
def pack (floor : Nat) (upper : Nat → Nat) (s : Slot α) : Slot (Nat × α) :=
  seal floor { stamp s with born := max s.born (min floor (upper s.born)) }

theorem pack_scan (floor cut : Nat) (upper : Nat → Nat) (retained : floor ≤ cut)
    (ss : List (Slot α)) :
    scan cut (ss.map (pack floor upper)) = scan cut (ss.map stamp) := by
  induction ss with
  | nil => rfl
  | cons s ss ih =>
    have same : (pack floor upper s).openAt cut = (stamp s).openAt cut := by
      unfold pack
      rw [seal_exact floor cut retained]
      have h : min floor (upper s.born) ≤ cut := by omega
      simp [Slot.openAt, stamp, Nat.max_le, h]
    rw [List.map_cons, List.map_cons, scan, scan, same, ih] <;> rfl

/-- Rewind removes the whole suffix of blocks and truncates each surviving mask. -/
def rewind (cap : Nat) (ss : List (Slot α)) : List (Slot α) :=
  (ss.filter (fun s => decide (s.born ≤ cap))).map fun s =>
    { s with bits := s.bits.filter (fun v => decide (v ≤ cap)) }

theorem rewind_scan (cap cut : Nat) (later : cap ≤ cut) (ss : List (Slot α)) :
    scan cut (rewind cap ss) = scan cap ss := by
  induction ss with
  | nil => rfl
  | cons s ss ih =>
    by_cases kept : s.born ≤ cap
    · have bits : ((s.bits.filter (fun v => decide (v ≤ cap))).any (fun v => decide (v ≤ cut))) =
          s.bits.any (fun v => decide (v ≤ cap)) := by
        apply Bool.eq_iff_iff.mpr
        simp only [List.any_eq_true, List.mem_filter, decide_eq_true_eq]
        constructor
        · rintro ⟨v, ⟨mem, le⟩, _⟩
          exact ⟨v, mem, le⟩
        · rintro ⟨v, mem, le⟩
          exact ⟨v, ⟨mem, le⟩, Nat.le_trans le later⟩
      unfold rewind at ih ⊢
      simp [kept, Nat.le_trans kept later, scan, Slot.openAt, bits, ih]
    · unfold rewind at ih ⊢
      simp [kept, scan, Slot.openAt, ih]

/-- Column order of the stored slot. Physical creation and logical origin have separate fields. -/
def columns (s : Slot (Nat × α)) : Nat × Nat × α × Bool × List Nat :=
  (s.born, s.row.1, s.row.2, s.base, s.bits)

def reload (c : Nat × Nat × α × Bool × List Nat) : Slot (Nat × α) :=
  ⟨(c.2.1, c.2.2.1), c.1, c.2.2.2.1, c.2.2.2.2⟩

theorem reload_slots (ss : List (Slot (Nat × α))) :
    (ss.map columns).map reload = ss := by
  induction ss with
  | nil => rfl
  | cons s ss ih =>
    rw [List.map_cons, List.map_cons, ih] <;> rfl

/-- The remap is shared by the origin, payload and every mask column.
A left inverse on surviving positions suffices, including when purge removes other positions. -/
theorem remap {ι κ : Type} (out : ι → κ) (back : κ → ι)
    (kept : ι → Prop) (inverse : ∀ i, kept i → back (out i) = i)
    (input : ι → Slot (Nat × α)) (i : ι) (hi : kept i) :
    reload (columns (input (back (out i)))) = input i := by
  rw [inverse i hi] <;> rfl

def image (floor : Nat) (upper : Nat → Nat) (keep : Nat × α → Bool)
    (ss : List (Slot α)) : List (Slot (Nat × α)) :=
  let surviving := (ss.map (pack floor upper)).filter (fun s => keep s.row)
  (surviving.map columns).map reload

/-- Compare the complete origin-bearing map, before any choice of page, anchor or dependency.
The right side reads the old history at the restore cap, with no physical packing or reload. -/
theorem restored_map (floor cap cut : Nat) (retained : floor ≤ cap) (later : cap ≤ cut)
    (upper : Int → Nat → Nat) (keep : Nat × α → Bool) (source : Int → List (Slot α)) :
    (fun i => scan cut (rewind cap (image floor (upper i) keep (source i)))) =
    (fun i => (scan cap ((source i).map stamp)).filter keep) := by
  funext i
  unfold image
  rw [reload_slots, rewind_scan cap cut later, rewrite_scan, pack_scan floor cap _ retained]

/-- Persist a future edit stream on the restored image. Its logical counterpart
applies replacement, removal or identity directly to the origin-bearing answer. -/
def advance (t : Int) (cut : Nat) (rows : List α) (e : Commit α) : List α :=
  if e.version ≤ cut then ((delta t e).map Option.toList).getD rows else rows

theorem future_scan (t : Int) (cut : Nat) (suffix : List (Commit α)) (ss : List (Slot α)) :
    scan cut (suffix.foldl (write t) ss) = suffix.foldl (advance t cut) (scan cut ss) := by
  induction suffix generalizing ss with
  | nil => rfl
  | cons e rest ih =>
    rw [List.foldl_cons, List.foldl_cons, ih]
    have one : scan cut (write t ss e) = advance t cut (scan cut ss) := by
      unfold write advance
      rw [persist_scan]
    rw [one]

theorem restored_future (floor cap cut : Nat) (retained : floor ≤ cap) (later : cap ≤ cut)
    (upper : Int → Nat → Nat) (keep : Nat × α → Bool) (source : Int → List (Slot α))
    (suffix : List (Commit (Nat × α))) (t : Int) :
    scan cut (suffix.foldl (write t) (rewind cap (image floor (upper t) keep (source t)))) =
      suffix.foldl (advance t cut) ((scan cap ((source t).map stamp)).filter keep) := by
  rw [future_scan, congrFun (restored_map floor cap cut retained later upper keep source) t]

/-- An atomic root selection can recover either floor after an unanswered publication.
The old root still applies current closure. Below the new floor a refusal is distinct from vacancy. -/
def recovery (published : Bool) (floor cut : Nat) (upper : Nat → Nat)
    (keep : Nat × α → Bool) (ss : List (Slot α)) : Option (List (Nat × α)) :=
  if published then
    if floor ≤ cut then some (scan cut (image floor upper keep ss)) else none
  else some ((scan cut (ss.map stamp)).filter keep)

theorem recovery_cases (published : Bool) (floor cut : Nat) (upper : Nat → Nat)
    (keep : Nat × α → Bool) (ss : List (Slot α)) :
    recovery published floor cut upper keep ss =
      if published = true ∧ cut < floor then none
      else some ((scan cut (ss.map stamp)).filter keep) := by
  cases published with
  | false => simp [recovery]
  | true =>
    by_cases h : floor ≤ cut
    · simp only [recovery, if_true, h, image]
      rw [reload_slots, rewrite_scan, pack_scan floor cut upper h]
      simp [Nat.not_lt.mpr h]
    · simp [recovery, h, Nat.lt_of_not_ge h]

/-- A partial feed position may still select events at its own commit.
The filter preserves both ordinal order and the full event identity. -/
theorem feed_resume (floor after : Nat) (retained : floor ≤ after)
    (position : α → Nat) (selected : α → Bool)
    (range : ∀ e, selected e = true → after ≤ position e) (events : List α) :
    (events.filter (fun e => decide (floor ≤ position e))).filter selected = events.filter selected := by
  rw [List.filter_filter]
  apply List.filter_congr
  intro e _
  cases h : selected e with
  | false => simp
  | true => simp [Nat.le_trans retained (range e h)]

theorem floor_anchor_needs_same_commit :
    let events : List (Nat × Nat) := [(3, 0), (3, 1)]
    let resume := fun e : Nat × Nat => decide (e.1 = 3 ∧ e.2 ≥ 1)
    (events.filter (fun e => decide (3 < e.1))).filter resume = [] ∧
      events.filter resume = [(3, 1)] := by
  decide

theorem retired_cut_changes_answer :
    let s : Slot Nat := ⟨7, 1, false, []⟩
    scan 1 [pack 2 (fun _ => 2) s] = [] ∧ scan 1 [stamp s] = [(1, 7)] := by
  decide

theorem same_payload_distinct_origin :
    let s : Slot Nat := ⟨7, 1, false, []⟩
    let r : Slot Nat := ⟨7, 2, false, []⟩
    (pack 2 (fun _ => 2) s).born = (stamp r).born ∧
      scan 2 [pack 2 (fun _ => 2) s] ≠ scan 2 [stamp r] := by
  decide

end Packed

end RTDB.Erase.Instant
