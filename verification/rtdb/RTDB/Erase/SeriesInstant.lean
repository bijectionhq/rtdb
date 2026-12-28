import RTDB.Log.Contract
import RTDB.Core.SeriesInstant
import RTDB.Read.SeriesInstant
import RTDB.Query.WitnessCustody

/-!
For one series and one instant, a slot is a row of a transaction block together
with the column of its base and delta bitmaps at that row's index.
The row type includes its label, attachments and value.
Projecting the slot list retains these columns together, even across a floor.
-/
namespace RTDB.Erase.SeriesInstant

open RTDB.Transaction.SeriesInstant

variable {α : Type}

structure Slot (α : Type) where
  row : α
  born : Nat
  base : Bool
  bits : List Nat
  deriving DecidableEq

def Slot.openAt (s : Slot α) (cut : Nat) : Bool :=
  decide (s.born ≤ cut) && !s.base && !s.bits.any (fun v => decide (v ≤ cut))

/-- Reusing the mask of a cached block must preserve each bit for every possible layout. -/
def reusableMask (held asked : Nat) : Prop :=
  ∀ names : Nat → Bool, names held = names asked

/-- Taking the base and delta masks from the cache preserves visibility at the cursor's cut. -/
theorem cached_mask_visible (slot : Nat → Slot α) (cut held asked : Nat) (hit : reusableMask held asked) :
    (Slot.mk (slot asked).row (slot asked).born (slot held).base (slot held).bits).openAt cut =
      (slot asked).openAt cut := by
  have base : (slot held).base = (slot asked).base := hit fun b => (slot b).base
  have bits : (slot held).bits.any (fun v => decide (v ≤ cut)) =
      (slot asked).bits.any (fun v => decide (v ≤ cut)) :=
    hit fun b => (slot b).bits.any (fun v => decide (v ≤ cut))
  simp only [Slot.openAt, base, bits]

def scan (cut : Nat) : List (Slot α) → List α
  | [] => []
  | s :: ss => if s.openAt cut then s.row :: scan cut ss else scan cut ss

theorem scan_closed (cut : Nat) (ss : List (Slot α)) (closed : ∀ s ∈ ss, s.openAt cut = false) :
    scan cut ss = [] := by
  induction ss with
  | nil => rfl
  | cons s rest ih =>
    have here : s.openAt cut = false := closed s (by simp)
    have later : scan cut rest = [] := ih (fun x member => closed x (by simp [member]))
    simp [scan, here, later]

/-- Where one slot of an instant is open and no other is, its row is the whole answer. Verus `standing` finds that slot. -/
theorem scan_alone (cut : Nat) (before after : List (Slot α)) (s : Slot α) (here : s.openAt cut = true)
    (older : ∀ x ∈ before, x.openAt cut = false) (newer : ∀ x ∈ after, x.openAt cut = false) :
    scan cut (before ++ s :: after) = [s.row] := by
  induction before with
  | nil => simp [scan, here, scan_closed cut after newer]
  | cons x rest ih =>
    have shut : x.openAt cut = false := older x (by simp)
    have tail := ih (fun y member => older y (by simp [member]))
    simp [scan, shut, tail]

def «seal» (floor : Nat) (s : Slot α) : Slot α :=
  { s with base := s.base || s.bits.any (fun v => decide (v ≤ floor)),
           bits := s.bits.filter (fun v => decide (floor < v)) }

theorem seal_exact (floor cut : Nat) (retained : floor ≤ cut) (s : Slot α) :
    («seal» floor s).openAt cut = s.openAt cut := by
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
  simp only [Slot.openAt, «seal»]
  rw [← split]
  cases s.base <;> cases s.bits.any (fun v => decide (v ≤ floor)) <;> simp <;> rfl

theorem seal_scan (floor cut : Nat) (retained : floor ≤ cut) (ss : List (Slot α)) :
    scan cut (ss.map («seal» floor)) = scan cut ss := by
  induction ss with
  | nil => rfl
  | cons s ss ih =>
    rw [List.map_cons, scan, scan, seal_exact floor cut retained, ih]
    rfl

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
    (scan cut ((ss.filter (fun s => keep s.row)).map («seal» floor))).filter allowed =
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
      (fun s => kept s.row)).map («seal» v.floor)))
    (hf : v.floor ≤ v.cut) (hh : v.cut ≤ v.head) :
    let allowed := fun row => openUnit row && label row && expiry row
    some ((scan v.cut (suffix.foldl (write t) decoded)).filter allowed) =
      (live t v (prefixLog ++ suffix)).map (fun row => row.toList.filter allowed) := by
  intro allowed
  rw [live_at_cut t v _ hf hh, installed]
  have covers : ∀ row, allowed row = true → kept row = true := by
    intro row h
    exact monotone row (Bool.and_eq_true_iff.mp (Bool.and_eq_true_iff.mp h).1).1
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
      (fun s => kept s.row)).map («seal» v.floor)))
    (hf : v.floor ≤ v.cut) (hh : v.cut ≤ v.head) (t x : Int) :
    let tailLog := suffix ++ [Commit.mk v.cut staged]
    let allowed := fun row => openUnit row && label row && expiry row
    let stored := fun i => (scan v.cut (tailLog.foldl (write i) (decoded i))).filter allowed ≠ []
    let logical := fun i => ∃ a, live i v (prefixLog ++ tailLog) = some a ∧
      a.toList.filter allowed ≠ []
    (RTDB.Read.SeriesInstant.predecessor stored t x ↔ RTDB.Read.SeriesInstant.predecessor logical t x) ∧
    (RTDB.Read.SeriesInstant.horizon stored t x ↔ RTDB.Read.SeriesInstant.horizon logical t x) := by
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

/-- A second packing changes only physical creation and masks. The row
already carries its transaction origin, even across a restore. -/
def repack (floor : Nat) (upper : Nat → Nat) (s : Slot α) : Slot α :=
  «seal» floor { s with born := max s.born (min floor (upper s.born)) }

theorem repack_scan (floor cut : Nat) (upper : Nat → Nat) (kept : floor ≤ cut)
    (ss : List (Slot α)) : scan cut (ss.map (repack floor upper)) = scan cut ss := by
  induction ss with
  | nil => rfl
  | cons s rest ih =>
    have same : (repack floor upper s).openAt cut = s.openAt cut := by
      unfold repack
      rw [seal_exact floor cut kept]
      have h : min floor (upper s.born) ≤ cut := by omega
      simp [Slot.openAt, Nat.max_le, h]
    rw [List.map_cons, scan, scan, same, ih]
    rfl

/-- The last creation in a settled run lies between each origin and the floor.
An unsettled creation stays in its own block. The upper bound need not survive purge as a row. -/
def pack (floor : Nat) (upper : Nat → Nat) (s : Slot α) : Slot (Nat × α) :=
  repack floor upper (stamp s)

theorem pack_scan (floor cut : Nat) (upper : Nat → Nat) (retained : floor ≤ cut)
    (ss : List (Slot α)) :
    scan cut (ss.map (pack floor upper)) = scan cut (ss.map stamp) := by
  unfold pack
  simpa only [List.map_map, Function.comp_def] using
    repack_scan floor cut upper retained (ss.map stamp)

/-- Rewind removes the whole suffix of blocks and truncates each surviving mask. -/
def rewind (cap : Nat) (ss : List (Slot α)) : List (Slot α) :=
  (ss.filter (fun s => decide (s.born ≤ cap))).map fun s =>
    { s with bits := s.bits.filter (fun v => decide (v ≤ cap)) }

theorem rewind_scan_min (cap cut : Nat) (ss : List (Slot α)) :
    scan cut (rewind cap ss) = scan (min cap cut) ss := by
  induction ss with
  | nil => rfl
  | cons s ss ih =>
    have bits : ((s.bits.filter (fun v => decide (v ≤ cap))).any (fun v => decide (v ≤ cut))) =
        s.bits.any (fun v => decide (v ≤ min cap cut)) := by
      apply Bool.eq_iff_iff.mpr
      simp only [List.any_eq_true, List.mem_filter, decide_eq_true_eq, Nat.le_min]
      constructor
      · rintro ⟨v, ⟨mem, le⟩, h⟩
        exact ⟨v, mem, le, h⟩
      · rintro ⟨v, mem, le, h⟩
        exact ⟨v, ⟨mem, le⟩, h⟩
    unfold rewind at ih ⊢
    by_cases kept : s.born ≤ cap <;> simp [kept, scan, Slot.openAt, bits, Nat.le_min, ih]

theorem rewind_scan (cap cut : Nat) (later : cap ≤ cut) (ss : List (Slot α)) :
    scan cut (rewind cap ss) = scan cap ss := by
  rw [rewind_scan_min, Nat.min_eq_left later]

/-- The mask columns are the projections of base and versioned bitmaps at each
output slot. Join independently emitted columns in their persisted order. -/
def joinSlots (ss : List (Slot (Nat × α))) (payloads : List α) : List (Slot (Nat × α)) :=
  let births := ss.map (fun s => s.born)
  let origins := ss.map (fun s => s.row.1)
  let base := ss.map (fun s => s.base)
  let suffix := ss.map (fun s => s.bits)
  ((births.zip (origins.zip payloads)).zip (base.zip suffix)).map fun c =>
    ⟨c.1.2, c.1.1, c.2.1, c.2.2⟩

def reload (ss : List (Slot (Nat × α))) := joinSlots ss (ss.map fun s => s.row.2)

theorem reload_slots (ss : List (Slot (Nat × α))) : reload ss = ss := by
  induction ss with
  | nil => rfl
  | cons s ss ih =>
    change s :: reload ss = s :: ss
    rw [ih]

/-- Signed start, value, label and the metadata projection (units, acceptance and expiry).
Origin is the fifth native column and is joined by joinSlots. -/
abbrev Native (α : Type) := Int × List UInt8 × List UInt8 × α

def sampleColumns (ss : List (Slot (Nat × Native α))) : List (Native α) :=
  let times := ss.map (fun s => s.row.2.1)
  let values := ss.map (fun s => s.row.2.2.1)
  let labels := ss.map (fun s => s.row.2.2.2.1)
  let metadata := ss.map (fun s => s.row.2.2.2.2)
  times.zip (values.zip (labels.zip metadata))

theorem native_reload (ss : List (Slot (Nat × Native α))) :
    joinSlots ss (sampleColumns ss) = ss := by
  induction ss with
  | nil => rfl
  | cons s ss ih =>
    change s :: joinSlots ss (sampleColumns ss) = s :: ss
    rw [ih]

/-- One run of distinct starts, ordered as by the signed-key map in append_run.
Project before emitting the columns, so even the masks after a deleted slot move. -/
def startLE (a b : Slot (Nat × Native α)) : Bool := decide (a.row.2.1 ≤ b.row.2.1)

theorem ordered_reload (input : List (Slot (Nat × Native α))) (keep : Nat × Native α → Bool) :
    let survivors := input.filter (fun s => keep s.row)
    let run := survivors.mergeSort startLE
    let decoded := joinSlots run (sampleColumns run)
    decoded.Perm survivors ∧ decoded.Pairwise (fun a b => a.row.2.1 ≤ b.row.2.1) := by
  intro survivors run decoded
  unfold decoded
  rw [native_reload]
  refine ⟨List.mergeSort_perm _ _, ?_⟩
  have trans (a b c : Slot (Nat × Native α)) (ab : startLE a b = true) (bc : startLE b c = true) :
      startLE a c = true := by
    simp only [startLE, decide_eq_true_eq] at *
    omega
  have total (a b : Slot (Nat × Native α)) : (startLE a b || startLE b a) = true := by
    simp only [startLE, Bool.or_eq_true, decide_eq_true_eq]
    omega
  exact (List.pairwise_mergeSort trans total survivors).imp (fun h => of_decide_eq_true h)

/-- Hold order within one series, independent of the run or its slot number. -/
def captureLE (a b : Nat × Native α) : Bool :=
  decide (a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2.1 ≤ b.2.1))

def captureRun (keep : Nat × Native α → Bool) (input : List (Slot (Nat × Native α))) :=
  let run := (input.filter fun s => keep s.row).mergeSort startLE
  (joinSlots run (sampleColumns run)).map Slot.row

/-- Split anywhere in the input, including before a repeated start. Decode
each run in valid-time order, then recover the same occurrence sequence
as a capture directly from the unsplit input. A selected address must
identify one image. Equal payloads at distinct positions need no tie rule. -/
theorem split_capture (input : List (Slot (Nat × Native α))) (n : Nat)
    (keep : Nat × Native α → Bool)
    (unique : ∀ a ∈ input.map Slot.row, ∀ b ∈ input.map Slot.row,
      a.1 = b.1 → a.2.1 = b.2.1 → a = b) :
    (captureRun keep (input.take n) ++ captureRun keep (input.drop n)).mergeSort captureLE =
      ((input.filter fun s => keep s.row).map Slot.row).mergeSort captureLE := by
  let left := captureRun keep (input.take n) ++ captureRun keep (input.drop n)
  let right := (input.filter fun s => keep s.row).map Slot.row
  have perm : left.Perm right := by
    have parts := ((ordered_reload (input.take n) keep).1.map Slot.row).append
      ((ordered_reload (input.drop n) keep).1.map Slot.row)
    change left.Perm (((input.take n).filter fun s => keep s.row).map Slot.row ++
      ((input.drop n).filter fun s => keep s.row).map Slot.row) at parts
    rw [← List.map_append, ← List.filter_append, List.take_append_drop] at parts
    exact parts
  have sorted : (left.mergeSort captureLE).Perm (right.mergeSort captureLE) :=
    (List.mergeSort_perm _ _).trans (perm.trans (List.mergeSort_perm _ _).symm)
  have member (x : Nat × Native α) (h : x ∈ right.mergeSort captureLE) :
      x ∈ input.map Slot.row := by
    obtain ⟨s, hs, rfl⟩ := List.mem_map.mp (List.mem_mergeSort.mp h)
    exact List.mem_map.mpr ⟨s, (List.mem_filter.mp hs).1, rfl⟩
  have trans (a b c : Nat × Native α) (ab : captureLE a b = true) (bc : captureLE b c = true) :
      captureLE a c = true := by
    simp only [captureLE, decide_eq_true_eq] at ab bc ⊢
    omega
  have total (a b : Nat × Native α) : (captureLE a b || captureLE b a) = true := by
    simp only [captureLE, Bool.or_eq_true, decide_eq_true_eq]
    omega
  apply List.Perm.eq_of_pairwise (le := fun a b => captureLE a b = true)
  · intro a b ha hb ab ba
    apply unique a (member a (sorted.mem_iff.mp ha)) b (member b hb)
    all_goals simp only [captureLE, decide_eq_true_eq] at ab ba
    all_goals omega
  · exact List.pairwise_mergeSort trans total left
  · exact List.pairwise_mergeSort trans total right
  · exact sorted

def image (floor : Nat) (upper : Nat → Nat) (keep : Nat × α → Bool)
    (ss : List (Slot α)) : List (Slot (Nat × α)) :=
  let surviving := (ss.map (pack floor upper)).filter (fun s => keep s.row)
  reload surviving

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
    have one : scan cut (write t ss e) = advance t cut (scan cut ss) e := by
      unfold write advance
      rw [persist_scan]
    rw [one]

theorem restored_future (floor cap cut : Nat) (retained : floor ≤ cap) (later : cap ≤ cut)
    (upper : Int → Nat → Nat) (keep : Nat × α → Bool) (source : Int → List (Slot α))
    (suffix : List (Commit (Nat × α))) (t : Int) :
    scan cut (suffix.foldl (write t) (rewind cap (image floor (upper t) keep (source t)))) =
      suffix.foldl (advance t cut) ((scan cap ((source t).map stamp)).filter keep) := by
  rw [future_scan, congrFun (restored_map floor cap cut retained later upper keep source) t]

/-- Stamp the replacement from its transaction, including a late edit at an old
signed start. Purging that replacement must leave its predecessor masked. -/
def correction (t : Int) (ss : List (Slot (Nat × α))) (e : Commit α) :=
  persist e.version ((delta t e).map (fun row => row.map (fun x => (e.version, x)))) ss

def logicalCorrection (t : Int) (cut : Nat) (rows : List (Nat × α)) (e : Commit α) :=
  if e.version ≤ cut then
    match delta t e with
    | none => rows
    | some none => []
    | some (some x) => [(e.version, x)]
  else rows

theorem correction_scan (t : Int) (cut : Nat) (suffix : List (Commit α))
    (ss : List (Slot (Nat × α))) :
    scan cut (suffix.foldl (correction t) ss) =
      suffix.foldl (logicalCorrection t cut) (scan cut ss) := by
  induction suffix generalizing ss with
  | nil => rfl
  | cons e rest ih =>
    rw [List.foldl_cons, List.foldl_cons, ih]
    have one : scan cut (correction t ss e) = logicalCorrection t cut (scan cut ss) e := by
      unfold correction logicalCorrection
      rw [persist_scan]
      rcases h : delta t e with _ | (_ | x) <;> simp
    rw [one]

/-- Reopen, rewind, correct, purge, then reopen again. The logical side has
neither physical blocks nor a separately supplied origin for the correction. -/
theorem restored_purge (floor cap cut : Nat) (retained : floor ≤ cap) (later : cap ≤ cut)
    (upper : Int → Nat → Nat) (source : Int → List (Slot α)) (suffix : List (Commit α))
    (keep : Nat × α → Bool) :
    (fun t =>
      let restored := rewind cap (image floor (upper t) (fun _ => true) (source t))
      let corrected := suffix.foldl (correction t) restored
      scan cut (reload (corrected.filter fun s => keep s.row))) =
    (fun t => (suffix.foldl (logicalCorrection t cut) (scan cap ((source t).map stamp))).filter keep) := by
  funext t
  dsimp only
  rw [reload_slots, rewrite_scan, correction_scan]
  rw [congrFun (restored_map floor cap cut retained later upper (fun _ => true) source) t]
  rw [List.filter_eq_self.mpr (fun _ _ => rfl)]

/-- The mask observes marker identities and family-ticket contents.
    The ticket's issuer and position remain necessary to settle the debt. -/
inductive ClosureEffect where
  | marker (digest : Nat)
  | family (issuer position : Nat) (digests : List Nat)
  | other

def ClosureEffect.units : ClosureEffect → List Nat
  | .marker d => [d]
  | .family _ _ ds => ds
  | .other => []

def survives (effects : List ClosureEffect) (attached : α → List Nat) (row : Nat × α) : Bool :=
  !((attached row.2).any fun d => decide (d ∈ effects.flatMap ClosureEffect.units))

theorem survives_iff (effects : List ClosureEffect) (attached : α → List Nat) (row : Nat × α) :
    survives effects attached row = true ↔
      ¬ ∃ d ∈ attached row.2, ∃ e ∈ effects, d ∈ e.units := by
  have hit : ((attached row.2).any fun d => decide (d ∈ effects.flatMap ClosureEffect.units)) = true ↔
      ∃ d ∈ attached row.2, ∃ e ∈ effects, d ∈ e.units := by
    simp only [List.any_eq_true, decide_eq_true_eq, List.mem_flatMap]
  unfold survives
  rw [← hit]
  cases (attached row.2).any (fun d => decide (d ∈ effects.flatMap ClosureEffect.units)) <;> decide

theorem effect_purge (floor cap cut : Nat) (retained : floor ≤ cap) (later : cap ≤ cut)
    (upper : Int → Nat → Nat) (source : Int → List (Slot α)) (suffix : List (Commit α))
    (effects : List ClosureEffect) (attached : α → List Nat) :
    (fun t =>
      let restored := rewind cap (image floor (upper t) (fun _ => true) (source t))
      let corrected := suffix.foldl (correction t) restored
      scan cut (reload (corrected.filter fun s => survives effects attached s.row))) =
    (fun t => (suffix.foldl (logicalCorrection t cut) (scan cap ((source t).map stamp))).filter
      (survives effects attached)) :=
  restored_purge floor cap cut retained later upper source suffix (survives effects attached)

theorem stamp_writes (t : Int) (log : List (Commit α)) (ss : List (Slot α)) :
    (log.foldl (write t) ss).map stamp = log.foldl (correction t) (ss.map stamp) := by
  induction log generalizing ss with
  | nil => rfl
  | cons e rest ih =>
    rw [List.foldl_cons, List.foldl_cons, ih]
    have one : (write t ss e).map stamp = correction t (ss.map stamp) e := by
      unfold write correction
      rcases h : delta t e with _ | (_ | x) <;>
        simp [persist, List.map_map, Function.comp_def, stamp, retract]
    rw [one]

/-- The source is built from the committed prefix. Only the logical cap and
the new suffix can contribute, even if an old write in the hole has equal bytes. -/
theorem reopened_history (floor cap cut : Nat) (retained : floor ≤ cap) (later : cap ≤ cut)
    (upper : Int → Nat → Nat) (before after : List (Commit α)) (keep : Nat × α → Bool) (t : Int) :
    let source := before.foldl (write t) []
    let restored := rewind cap (image floor (upper t) (fun _ => true) source)
    let corrected := after.foldl (correction t) restored
    scan cut (reload (corrected.filter fun s => keep s.row)) =
      (after.foldl (logicalCorrection t cut) (before.foldl (logicalCorrection t cap) [])).filter keep := by
  have observed := congrFun (restored_purge floor cap cut retained later upper
    (fun i => before.foldl (write i) []) after keep) t
  simpa only [stamp_writes, correction_scan, List.map_nil, scan] using observed

/-- At each emitted signed start the original block and slot select the
bitmap column. Equal slot numbers in different blocks are independent. -/
abbrev Address := Nat × Nat

def projectedBits (ordered : List Address) (bits : List Address) : List Bool :=
  ordered.map fun a => decide (a ∈ bits)

theorem projected_bit (ordered bits : List Address) (i : Nat) (a : Address)
    (emitted : ordered[i]? = some a) :
    (projectedBits ordered bits)[i]? = some true ↔ a ∈ bits := by
  simp [projectedBits, List.getElem?_map, emitted]

theorem crossing_mask :
    projectedBits [(9, 0), (3, 0)] [(3, 0)] = [false, true] ∧
    projectedBits [(9, 0), (3, 0)] [(9, 0)] = [true, false] := by decide

/-- Admission is judged on the selected head and all of its open intervals.
Recompacting after a restore never reopens a hidden cut. -/
def admitted (head floor cut : Nat) (holes : List (Nat × Nat)) : Bool :=
  decide (floor ≤ cut ∧ cut ≤ head) &&
    !holes.any (fun h => decide (h.1 < cut ∧ cut < h.2))

theorem hidden_refuses (head floor cut cap marker : Nat) (holes : List (Nat × Nat))
    (seen : (cap, marker) ∈ holes) (inside : cap < cut ∧ cut < marker) :
    admitted head floor cut holes = false := by
  have hit : holes.any (fun h => decide (h.1 < cut ∧ cut < h.2)) = true :=
    List.any_eq_true.mpr ⟨(cap, marker), seen, decide_eq_true inside⟩
  rw [admitted, hit]
  simp

theorem repacked_history (floor cap marker nextFloor head cut : Nat)
    (retained : floor ≤ cap)
    (holes : List (Nat × Nat)) (seen : (cap, marker) ∈ holes)
    (accepted : admitted head nextFloor cut holes = true) (fromCap : cap ≤ cut)
    (upper : Int → Nat → Nat) (second : Nat → Nat) (before after : List (Commit α))
    (keep : Nat × α → Bool) (t : Int) :
    let source := before.foldl (write t) []
    let restored := rewind cap (image floor (upper t) (fun _ => true) source)
    let corrected := after.foldl (correction t) restored
    (cut = cap ∨ marker ≤ cut) ∧
      scan cut (reload ((corrected.filter fun s => keep s.row).map (repack nextFloor second))) =
        (after.foldl (logicalCorrection t cut) (before.foldl (logicalCorrection t cap) [])).filter keep := by
  have gate := accepted
  unfold admitted at gate
  have bound : nextFloor ≤ cut ∧ cut ≤ head := of_decide_eq_true (Bool.and_eq_true_iff.mp gate).1
  have outside : ¬ (cap < cut ∧ cut < marker) := by
    intro inside
    rw [hidden_refuses head nextFloor cut cap marker holes seen inside] at accepted
    contradiction
  dsimp only
  refine ⟨by omega, ?_⟩
  rw [reload_slots, repack_scan nextFloor cut second bound.1]
  simpa only [reload_slots] using reopened_history floor cap cut retained fromCap upper before after keep t

/-- At one signed start, compare every ordered transaction continuation
and every final exact cut. A failed cut is an observable refusal, distinct
from a successful empty scan and from an out-of-order transaction path.
The history floor and restore links are fixed during this suffix. -/
def continuations (t : Int) (floor : Nat) (holes : List (Nat × Nat))
    (head : Nat) (ss : List (Slot (Nat × α))) :=
  Logkeeper.Catalog.Factors.future
    (RTDB.Log.Contract.Replay.guardStep
      (fun (s : Nat × List (Slot (Nat × α))) (e : Commit α) => s.1 < e.version)
      (fun s e => (e.version, correction t s.2 e)))
    (fun s cut => some (if admitted s.1 floor cut holes then some (scan cut s.2) else none))
    (some (head, ss))

private theorem same_future (t : Int) (head floor : Nat) (holes : List (Nat × Nat))
    (left right : List (Slot (Nat × α)))
    (exactCuts : ∀ cut, floor ≤ cut → scan cut left = scan cut right) :
    continuations t floor holes head left = continuations t floor holes head right := by
  let save := fun (s : Nat × List (Slot (Nat × α))) =>
    (s.1, fun cut : Nat => if floor ≤ cut then scan cut s.2 else [])
  let logical := fun (s : Nat × (Nat → List (Nat × α))) (e : Commit α) =>
    (e.version, fun cut : Nat =>
      if floor ≤ cut then logicalCorrection t cut (s.2 cut) e else [])
  let observe := fun (s : Nat × (Nat → List (Nat × α))) (cut : Nat) =>
    some (if admitted s.1 floor cut holes then some (s.2 cut) else none)
  have project (rows : List (Slot (Nat × α))) :
      Logkeeper.Catalog.Factors.future
        (RTDB.Log.Contract.Replay.guardStep (fun (s : Nat × (Nat → List (Nat × α))) (e : Commit α) => s.1 < e.version) logical)
        observe (some (save (head, rows))) = continuations t floor holes head rows := by
    refine Logkeeper.Catalog.Factors.future_guarded
      (fun (s : Nat × List (Slot (Nat × α))) (e : Commit α) => s.1 < e.version)
      (fun s e => (e.version, correction t s.2 e))
      (fun (s : Nat × (Nat → List (Nat × α))) (e : Commit α) => s.1 < e.version) logical save (fun _ => True)
      (fun s cut => some (if admitted s.1 floor cut holes then some (scan cut s.2) else none))
      observe (fun _ _ _ => Iff.rfl) ?_ ?_ (head, rows) trivial
    · intro s _ e _
      refine ⟨trivial, Prod.ext rfl ?_⟩
      funext cut
      by_cases h : floor ≤ cut
      · simpa [logical, save, h] using (correction_scan t cut [e] s.2).symm
      · simp [logical, save, h]
    · intro s _ cut
      by_cases h : floor ≤ cut
      · simp [observe, save, h]
      · simp [observe, save, admitted, h]
  rw [← project left, ← project right]
  have same : save (head, left) = save (head, right) := by
    refine Prod.ext rfl ?_
    funext cut
    by_cases h : floor ≤ cut
    · simp [save, h, exactCuts cut h]
    · simp [save, h]
  rw [same]

theorem repacked_future (t : Int) (head floor : Nat) (holes : List (Nat × Nat))
    (upper : Nat → Nat) (ss : List (Slot (Nat × α))) :
    continuations t floor holes head (reload (ss.map (repack floor upper))) =
      continuations t floor holes head ss := by
  apply same_future
  intro cut kept
  rw [reload_slots, repack_scan floor cut upper kept]

/-- The mask plane can forget every touch after the first displacement.
The transaction fold prepends touches, whereas a bitmap iterator visits them in ascending order. -/
def firstBits : List Nat → List Nat
  | [] => []
  | v :: vs => [vs.foldl min v]

theorem firstBits_exact (cut : Nat) (bits : List Nat) :
    (firstBits bits).any (fun v => decide (v ≤ cut)) = bits.any (fun v => decide (v ≤ cut)) := by
  have least (vs : List Nat) (v : Nat) :
      vs.foldl min v ≤ cut ↔ v ≤ cut ∨ vs.any (fun w => decide (w ≤ cut)) = true := by
    induction vs generalizing v with
    | nil => simp
    | cons w rest ih =>
      rw [List.foldl_cons, ih]
      simp only [List.any_cons, Bool.or_eq_true, decide_eq_true_eq]
      have h : min v w ≤ cut ↔ v ≤ cut ∨ w ≤ cut := by omega
      rw [h, or_assoc]
  cases bits with
  | nil => rfl
  | cons v vs =>
    apply Bool.eq_iff_iff.mpr
    simpa [firstBits] using least vs v

/-- The output order is signed valid time, independently of creation order.
Even masked occurrences keep their origin, native columns and visibility. -/
theorem ordered_visibility (floor cut : Nat) (kept : floor ≤ cut) (upper : Nat → Nat)
    (input : List (Slot (Nat × Native α))) (keep : Nat × Native α → Bool) :
    let survivors := input.filter fun s => keep s.row
    let run := survivors.mergeSort startLE
    let decoded := joinSlots run (sampleColumns run)
    let emit := fun s : Slot (Nat × Native α) =>
      repack floor upper { s with bits := firstBits s.bits }
    let observe := fun s : Slot (Nat × Native α) => (s.row, s.openAt cut)
    ((decoded.map emit).map observe).Perm (survivors.map observe) := by
  intro survivors run decoded emit observe
  have same (s : Slot (Nat × Native α)) : observe (emit s) = observe s := by
    have h : min floor (upper s.born) ≤ cut := by omega
    refine Prod.ext rfl ?_
    change (emit s).openAt cut = s.openAt cut
    unfold emit repack
    rw [seal_exact floor cut kept]
    simp [Slot.openAt, Nat.max_le, h, firstBits_exact]
  rw [List.map_map, show observe ∘ emit = observe from funext same]
  exact (ordered_reload input keep).1.map observe

/-- The comparison at one signed start retains order and multiplicity.
A sealed start is invisible throughout the retained interval.
Clipping physical creation leaves the independent origin in the row. -/
def inventory (floor : Nat) (ss : List (Slot α)) : List (Slot α) :=
  ((ss.map («seal» floor)).filter fun s => !s.base).map fun s =>
    { s with born := max floor s.born, bits := firstBits s.bits }

theorem inventory_scan (floor cut : Nat) (kept : floor ≤ cut) (ss : List (Slot α)) :
    scan cut (inventory floor ss) = scan cut ss := by
  have visible (rows : List (Slot α)) :
      scan cut ((rows.filter fun s => !s.base).map fun s =>
        { s with born := max floor s.born, bits := firstBits s.bits }) = scan cut rows := by
    induction rows with
    | nil => rfl
    | cons s rest ih =>
      cases h : s.base <;> simp [h, scan, Slot.openAt, Nat.max_le, kept, firstBits_exact, ih]
  exact (visible (ss.map («seal» floor))).trans (seal_scan floor cut kept ss)

/-- Per signed start the chain is newest first. A capture sees masked
creations too, in reverse chain order, up to the selected root. -/
def retainedRows (cut : Nat) : List (Slot α) → List α
  | [] => []
  | s :: ss => if s.born ≤ cut then s.row :: retainedRows cut ss else retainedRows cut ss

private theorem retained_retract (cut v : Nat) (ss : List (Slot α)) :
    retainedRows cut (ss.map (retract v)) = retainedRows cut ss := by
  induction ss with
  | nil => rfl
  | cons s rest ih => simp [retainedRows, retract, ih]

private theorem retained_filter (cut : Nat) (keep : α → Bool) (ss : List (Slot α)) :
    retainedRows cut (ss.filter fun s => keep s.row) = (retainedRows cut ss).filter keep := by
  induction ss with
  | nil => rfl
  | cons s rest ih =>
    cases h : keep s.row <;> by_cases b : s.born ≤ cut <;> simp [h, b, retainedRows, ih]

private theorem retained_rewind (cap cut : Nat) (ss : List (Slot α)) :
    retainedRows cut (rewind cap ss) = retainedRows (min cap cut) ss := by
  induction ss with
  | nil => rfl
  | cons s rest ih =>
    unfold rewind at ih ⊢
    by_cases h : s.born ≤ cap <;> simp [retainedRows, h, Nat.le_min, ih]

/-- At one start a collision splits the run before the second occurrence.
Run boundaries can therefore move the physical upper but cannot interchange
two creations at this start. The reference never packs or clips masks. -/
inductive Replacement (t : Int) : Nat → List (Slot (Nat × α)) → List (Slot (Nat × α)) → Prop
  | empty : Replacement t 0 [] []
  | edit {f p r} (prior : Replacement t f p r) (e : Commit α) :
      Replacement t f (correction t p e) (correction t r e)
  | settle {f p r} (prior : Replacement t f p r) (floor : Nat) (raised : f ≤ floor)
      (upper : Nat → Nat) :
      Replacement t floor (reload (p.map fun s =>
        repack floor upper { s with bits := firstBits s.bits })) r
  | purge {f p r} (prior : Replacement t f p r) (keep : Nat × α → Bool) :
      Replacement t f (reload (p.filter fun s => keep s.row)) (r.filter fun s => keep s.row)
  | restore {f p r} (prior : Replacement t f p r) (cap : Nat) (kept : f ≤ cap) :
      Replacement t f (rewind cap p) (rewind cap r)

theorem Replacement.exact {t : Int} {floor : Nat} {p r : List (Slot (Nat × α))}
    (history : Replacement t floor p r) (cut : Nat) (kept : floor ≤ cut) :
    scan cut p = scan cut r ∧ retainedRows cut p = retainedRows cut r := by
  induction history generalizing cut with
  | empty => exact ⟨rfl, rfl⟩
  | @edit f p r prior e ih =>
    obtain ⟨live, held⟩ := ih cut kept
    constructor
    · unfold correction
      rw [persist_scan, persist_scan, live]
    · unfold correction
      rcases h : delta t e with _ | (_ | row) <;>
        simp [persist, retainedRows, retained_retract, held]
  | @settle f p r prior floor raised upper ih =>
    rw [reload_slots]
    let emit := fun s : Slot (Nat × α) => repack floor upper { s with bits := firstBits s.bits }
    have unchanged (ss : List (Slot (Nat × α))) :
        scan cut (ss.map emit) = scan cut ss ∧ retainedRows cut (ss.map emit) = retainedRows cut ss := by
      induction ss with
      | nil => exact ⟨rfl, rfl⟩
      | cons s rest tail =>
        have bound : min floor (upper s.born) ≤ cut := by omega
        have visible : (emit s).openAt cut = s.openAt cut := by
          unfold emit repack
          rw [seal_exact floor cut kept]
          simp [Slot.openAt, Nat.max_le, bound, firstBits_exact]
        constructor
        · have row : (emit s).row = s.row := rfl
          rw [List.map_cons, scan, scan, visible, tail.1, row]
        · simp only [List.map_cons, retainedRows, tail.2]
          simp [emit, repack, «seal», Nat.max_le, bound]
    obtain ⟨live, held⟩ := ih cut (Nat.le_trans raised kept)
    exact ⟨(unchanged p).1.trans live, (unchanged p).2.trans held⟩
  | purge prior keep ih =>
    obtain ⟨live, held⟩ := ih cut kept
    rw [reload_slots, rewrite_scan, rewrite_scan, retained_filter, retained_filter, live, held]
    exact ⟨rfl, rfl⟩
  | restore prior cap allowed ih =>
    rw [rewind_scan_min, rewind_scan_min, retained_rewind, retained_rewind]
    exact ih _ (Nat.le_min.mpr ⟨allowed, kept⟩)

/-- The contribution of one signed start to InlineEvidence.since.
Each block bounds creation and all of its sorted delta positions.
Other starts in the same store can only raise this fence. -/
def lastSlotChange : List (Slot α) → Nat
  | [] => 0
  | s :: rest => max (s.bits.foldr max s.born) (lastSlotChange rest)

/-- Read the oldest-to-newest put-only rebuild from its newest end.
A masked slot contributes no mutation, even when it is the last slot. -/
def rebuilt : List (Slot α) → Option α
  | [] => none
  | s :: rest => if s.base || !s.bits.isEmpty then rebuilt rest else some s.row

private theorem allBits (born cut : Nat) (bits : List Nat)
    (bound : bits.foldr max born ≤ cut) :
    born ≤ cut ∧ bits.any (fun v => decide (v ≤ cut)) = (!bits.isEmpty) := by
  induction bits with
  | nil => exact ⟨bound, rfl⟩
  | cons v vs ih =>
    change max v (vs.foldr max born) ≤ cut at bound
    have bounds := Nat.max_le.mp bound
    exact ⟨(ih bounds.2).1, by simp [bounds.1]⟩

theorem rebuilt_at (ss : List (Slot α)) (cut : Nat) (bound : lastSlotChange ss ≤ cut) :
    rebuilt ss = (scan cut ss).head? := by
  induction ss with
  | nil => rfl
  | cons s rest ih =>
    rw [lastSlotChange] at bound
    have bounds := Nat.max_le.mp bound
    obtain ⟨born, bits⟩ := allBits s.born cut s.bits bounds.1
    rw [rebuilt, scan, ih bounds.2]
    cases b : s.base <;> cases e : s.bits.isEmpty <;>
      simp [Slot.openAt, born, bits, b, e]

/-- append_registered checks the immediately preceding slot at each collision.
The check at every link rules out fallback to *any* older incarnation. -/
def separated : List (Slot α) → Prop
  | newer :: older :: rest =>
    (older.base || older.bits.any (fun v => decide (v ≤ newer.born))) = true ∧
      separated (older :: rest)
  | _ => True

theorem no_stale_leaf (s : Slot α) (rest : List (Slot α))
    (ok : separated (s :: rest)) : rebuilt rest = none := by
  induction rest generalizing s with
  | nil => rfl
  | cons older tail ih =>
    rw [separated] at ok
    obtain ⟨hit, prior⟩ := ok
    have masked : (older.base || !older.bits.isEmpty) = true := by
      cases h : older.bits with
      | nil => simpa [h] using hit
      | cons => simp
    rw [rebuilt, masked, ite_eq_left rfl]
    exact ih older prior

/-- A retained historical cut uses the cursor below the fence.
Above it, use the index rebuilt from joined columns. Stage before applying
delivery policy. Capture independently keeps displaced bodies at its own cut. -/
theorem Replacement.indexed {t : Int} {floor : Nat} {p r : List (Slot (Nat × α))}
    (history : Replacement t floor p r) (suffix : List (Commit α))
    (cut hold : Nat) (kept : floor ≤ cut) (held : floor ≤ hold)
    (otherChanges : Nat)
    (staged : List (Op (Nat × α))) (allowed : Nat × α → Bool) :
    let physical := reload (suffix.foldl (correction t) p)
    let reference := suffix.foldl (correction t) r
    let leaf := if max otherChanges (lastSlotChange physical) ≤ cut then rebuilt physical else (scan cut physical).head?
    (RTDB.Read.SeriesInstant.Range.splice t leaf staged).toList.filter allowed =
      (staged.foldl (applyOp t) (scan cut reference).head?).toList.filter allowed ∧
    retainedRows hold physical = retainedRows hold reference := by
  have extend (edits : List (Commit α)) {a b : List (Slot (Nat × α))}
      (prior : Replacement t floor a b) :
      Replacement t floor (edits.foldl (correction t) a) (edits.foldl (correction t) b) := by
    induction edits generalizing a b with
    | nil => exact prior
    | cons e es ih => exact ih (prior.edit e)
  have next := extend suffix history
  dsimp only
  rw [reload_slots, RTDB.Read.SeriesInstant.Range.splice_exact]
  refine ⟨?_, (next.exact hold held).2⟩
  split
  · rename_i bound
    rw [rebuilt_at _ cut (Nat.max_le.mp bound).2, (next.exact cut kept).1]
  · rw [(next.exact cut kept).1]

theorem stale_leaf_without_displacement :
    let old : Slot Nat := ⟨7, 1, false, []⟩
    let recent : Slot Nat := ⟨8, 2, false, [3]⟩
    ¬ separated [recent, old] ∧ rebuilt [recent, old] = some 7 ∧
      rebuilt [recent, retract 2 old] = none ∧
      (scan 2 [recent, retract 2 old]).head? = some 8 := by
  simp [separated, rebuilt, retract, scan, Slot.openAt]

/-- Project one series/version/start from the reverse ordinal walk.
The block occurrence uses zero. An edit-only occurrence uses ordinal + 1. -/
def selectedPut (t : Int) (keep : α → Bool) : Nat × Op α → Option (Nat × α)
  | (n, .put k row) => if t = k ∧ keep row = true then some (n + 1, row) else none
  | (_, .point _) | (_, .span _ _) => none

/-- If the reduction owes a selected block, the first selected Put in
reverse order must be its image. Consume only that occurrence. -/
theorem winner_occurrence (t : Int) (keep : α → Bool) (rev : List (Nat × Op α)) (row : α)
    (winner : (reduce t (rev.reverse.map Prod.snd)).2 = some row)
    (selected : keep row = true) :
    ∃ n tail, rev.filterMap (selectedPut t keep) = (n + 1, row) :: tail := by
  induction rev with
  | nil => simp [reduce] at winner
  | cons pair rest ih =>
    obtain ⟨n, op⟩ := pair
    simp only [reduce, List.reverse_cons, List.map_append, List.map_cons, List.map_nil,
      List.foldl_append, List.foldl_cons, List.foldl_nil] at winner
    by_cases hit : covers t op = true
    · cases op with
      | put k value =>
        have same : value = row := by simpa [applyOp, hit] using winner
        have atKey : t = k := of_decide_eq_true hit
        subst value
        exact ⟨n, rest.filterMap (selectedPut t keep), by simp [selectedPut, atKey, selected]⟩
      | point => simp [applyOp, hit] at winner
      | span => simp [applyOp, hit] at winner
    · have skip : selectedPut t keep (n, op) = none := by
        cases op <;> simp [covers] at hit <;> simp [selectedPut, hit]
      rw [List.filterMap_cons, skip]
      exact ih (by simpa [applyOp, hit, reduce] using winner)

theorem duplicate_hold_distinguishes :
    let once : List (Nat × Op Nat) := [(0, .put 7 11)]
    let twice : List (Nat × Op Nat) := (1, .put 7 11) :: once
    reduce 7 (once.reverse.map Prod.snd) = reduce 7 (twice.reverse.map Prod.snd) ∧
      (once.filterMap (selectedPut 7 (fun _ => true))).tail = [] ∧
      (twice.filterMap (selectedPut 7 (fun _ => true))).tail = [(1, 11)] := by
  decide

/-- After *any* successful ordered prefix, another correction or a retry
at any cut can still be tested. The guard includes order, even for an
unavailable probe. No permission to release captured bodies follows. -/
theorem Replacement.residual {t : Int} {floor : Nat} {p r : List (Slot (Nat × α))}
    (history : Replacement t floor p r) (head : Nat) (holes : List (Nat × Nat))
    (path : List (Commit α)) :
    let ok := fun (s : Nat × List (Slot (Nat × α))) (e : Commit α) => s.1 < e.version
    let applyEdit := fun (s : Nat × List (Slot (Nat × α))) (e : Commit α) =>
      (e.version, correction t s.2 e)
    RTDB.Log.Contract.Replay.guarded ok applyEdit (head, r) path →
      RTDB.Log.Contract.Replay.guarded ok applyEdit (head, p) path ∧
        let a := path.foldl applyEdit (head, r)
        let b := path.foldl applyEdit (head, p)
        continuations t floor holes a.1 a.2 = continuations t floor holes b.1 b.2 := by
  intro ok applyEdit legal
  have same := same_future t head floor holes r p (fun cut h => (history.exact cut h).1.symm)
  exact Logkeeper.Catalog.Factors.guarded_residual ok applyEdit
    (fun s cut => some (if admitted s.1 floor cut holes then some (scan cut s.2) else none))
    same legal

/-- A materialized answer is a separate obligation from replay. The body
must still open at its original fence, even for an identical replay. -/
theorem Replacement.redeemed [DecidableEq α] {t : Int} {floor : Nat} {p r : List (Slot (Nat × α))}
    (history : Replacement t floor p r) (cut : Nat) (kept : floor ≤ cut)
    (before after expiryFloor : Nat) (loaded : Option (List (Nat × α))) :
    RTDB.Read.WitnessCustody.redeem (scan cut r) before after expiryFloor cut loaded =
        some (scan cut p) ↔
      before = after ∧ expiryFloor ≤ cut ∧ loaded = some (scan cut r) := by
  rw [(history.exact cut kept).1, RTDB.Read.WitnessCustody.redeem_exact]

theorem sealed_hold_distinguishes :
    let old := correction 20 [] (⟨1, [.put 20 7]⟩ : Commit Nat)
    let replaced := correction 20 old ⟨2, [.put 20 7]⟩
    let packed := replaced.map (repack 2 (fun _ => 2))
    let weak := inventory 2 packed
    scan 2 packed = scan 2 weak ∧
      retainedRows 2 packed = [(2, 7), (1, 7)] ∧ retainedRows 2 weak = [(2, 7)] := by
  decide

/-- The selected pre-floor base is trusted. The ordered retained edits,
including point redactions, supply the required new starts and displacements. -/
def reopen [DecidableEq α] (t : Int) (floor : Nat) (base physical : List (Slot (Nat × α)))
    (edits : List (Commit α)) : Option (List (Slot (Nat × α))) :=
  if inventory floor physical = inventory floor (edits.foldl (correction t) base)
  then some physical else none

theorem reopened_future [DecidableEq α] (t : Int) (head floor : Nat) (holes : List (Nat × Nat))
    (base physical installed : List (Slot (Nat × α))) (edits : List (Commit α))
    (opened : reopen t floor base physical edits = some installed) :
    continuations t floor holes head installed =
      continuations t floor holes head (edits.foldl (correction t) base) := by
  unfold reopen at opened
  split at opened
  next equal =>
    cases opened
    apply same_future
    intro cut kept
    rw [← inventory_scan floor cut kept physical, equal, inventory_scan floor cut kept]
  next => contradiction

theorem missing_creation :
    let edit : Commit Nat := ⟨7, [.put 20 9]⟩
    reopen 20 7 [] [] [edit] = none ∧
    reopen 20 7 [] [⟨(7, 9), 7, false, [8]⟩] [edit] = none ∧
    reopen 20 7 [] [⟨(7, 9), 7, false, []⟩] [edit] ≠ none ∧
    reopen (α := Nat) 20 7 [] [] [] ≠ none := by decide

theorem purged_correction_keeps_mask :
    let old : Slot Nat := ⟨11, 1, false, []⟩
    let restored := rewind 2 (image 2 (fun _ => 2) (fun _ => true) [old])
    let edit : Commit Nat := ⟨5, [.put (-7) 22]⟩
    let after := correction (-7) restored edit
    let visible := fun effects => scan 5 (reload (after.filter fun s =>
      survives effects (fun d => [d]) s.row))
    visible [.family 3 17 [22]] = [] ∧ visible [.marker 22] = [] ∧
      visible [.family 3 17 [11]] = [(5, 22)] ∧ scan 5 restored = [(1, 11)] := by
  decide

/-- Resource refusal is part of the observation. Equal answers suffice precisely
when both complete walks fit or both refuse under the same grant. -/
theorem same_grant (grant left right : Nat) (answer : α) :
    (if left ≤ grant then some answer else none) = (if right ≤ grant then some answer else none) ↔
      max left right ≤ grant ∨ grant < min left right := by
  by_cases l : left ≤ grant <;> by_cases r : right ≤ grant <;> simp [l, r] <;> omega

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
    · simp only [recovery, ite_true, h, image]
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

end RTDB.Erase.SeriesInstant
