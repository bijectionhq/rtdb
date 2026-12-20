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

end RTDB.Erase.Instant
