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
  deriving DecidableEq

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

/-- A second packing changes only physical creation and masks. The row
already carries its transaction origin, even across a restore. -/
def repack (floor : Nat) (upper : Nat → Nat) (s : Slot α) : Slot α :=
  seal floor { s with born := max s.born (min floor (upper s.born)) }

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

/-- The last creation in a settled run lies between each origin and the floor.
An unsettled creation stays in its own block. The upper bound need not survive purge as a row. -/
def pack (floor : Nat) (upper : Nat → Nat) (s : Slot α) : Slot (Nat × α) :=
  repack floor upper (stamp s)

theorem pack_scan (floor cut : Nat) (upper : Nat → Nat) (retained : floor ≤ cut)
    (ss : List (Slot α)) :
    scan cut (ss.map (pack floor upper)) = scan cut (ss.map stamp) := by
  simpa only [List.map_map, Function.comp_def, pack] using
    repack_scan floor cut upper retained (ss.map stamp)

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
  simp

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
  simp [admitted, hit]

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
  have bound : nextFloor ≤ cut ∧ cut ≤ head := of_decide_eq_true (Bool.and_eq_true.mp gate).1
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
    (Logkeeper.Fold.guardStep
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
        (Logkeeper.Fold.guardStep (fun (s : Nat × (Nat → List (Nat × α))) (e : Commit α) => s.1 < e.version) logical)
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
  ((ss.map (seal floor)).filter fun s => !s.base).map fun s =>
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
  exact (visible (ss.map (seal floor))).trans (seal_scan floor cut kept ss)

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
    let purged := (correction (-7) restored edit).filter (fun s => s.row.2 != 22)
    scan 5 (reload purged) = [] ∧ scan 5 restored = [(1, 11)] := by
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
