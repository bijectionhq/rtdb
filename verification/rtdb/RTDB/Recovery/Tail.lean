import Logkeeper.Fold
import Logkeeper.FoldableLog
import RTDB.Log.Port
import RTDB.Recovery.Cover

set_option autoImplicit false

/-!
# Native checkpoint and tail

A restored reader holds an admitted checkpoint at `through` and reads the tail
`through + 1 ..= target` from the retained log in pages.
`segment_log::scan::records_from` checks the page header with
`replay_order::page_start` and releases the payload and cursor together
through `replay_order::deliver`.
`scan` is that loop over the records in the order the pages supply them.

The tail it accepts is exactly the authenticated entries at the consecutive
ordinals `through + 1 ..= target` (`scan_positions`, `scan_inOrder`).
Folding it onto the checkpoint is the fold of the requested prefix
(`restored`), and a checkpoint that stores less than that fold still stands
for it (`resumed`), so every positional answer, including a customer receipt, is
the original one at its original ordinal (`receipts_preserved`).
The checkpoint admission of the first page's floor is derived from a
successful scan (`admitted`), and an empty tail is never accepted
(`nonempty`): a target at the checkpoint reads nothing.

A missing position, a record beyond its page's commit evidence, a repeated
position, a raised floor and a stream that ends below the target each refuse
with the `ScanError` kind the Rust scan reports (`separating`).

Conversely `covered_restore` constructs that scan from adjacent page
intervals with a shared logical history. A smaller intervening quorum
head is allowed. The proof derives the payloads and bounds the number
of successful page reads at a given capacity.
-/

namespace RTDB.Recovery.Tail

open _root_.Logkeeper.Fold (Fold)
open _root_.Logkeeper.Recovery (Resumable)
open _root_.Logkeeper.Fold.Fold (admitsPagePosition afterPage PageProgress Delivery Reader Holds replay inOrder)

/-- One record as `records_from` releases it: its position and entry, with the
retained floor and commit evidence of the page that supplied it. -/
structure Read (E : Type) where
  floor : Nat
  head : Nat
  position : Nat
  entry : E

/-- `segment_log::scan::ScanError`, with its `Read(Corrupted)` named `torn`. -/
inductive Refusal where
  | trimmed
  | gap
  | regressed
  | torn
  deriving DecidableEq, Repr

variable {E : Type}

/-- The product returns the original payload and its cursor together. -/
inductive RecordDelivery (E : Type) where
  | record (entry : E) (next : Option Nat)
  | regressed
  | gap
  | torn

def refusal (expected position : Nat) (current regressed gap : E) : E :=
  if position < expected then regressed
  else if expected < position then gap
  else current

theorem refusal_current (expected position : Nat) (error : E) :
    refusal expected position (some error) none none = some error ↔ position = expected := by
  unfold refusal
  split <;> (try split) <;> simp <;> omega

def deliverRecord (floor head target expected position : Nat) (payload : E) : RecordDelivery E :=
  if admitsPagePosition floor head target expected position then
    match afterPage expected position target with
    | .complete => .record payload none
    | .fetch next => .record payload (some next)
    | .unavailable => .gap
  else refusal expected position .torn .regressed .gap

/-- Validate the new page before looking at its first position. On later
records of the same page the header remains valid and the cursor advances. -/
def step (target expected : Nat) (r : Read E) : Except Refusal (E × Option Nat) :=
  match Log.Page.start r.floor r.head expected false false with
  | .corrupted => .error .torn
  | .trimmed => .error .trimmed
  | .gap | .probeEnd => .error .gap
  | .read =>
    match deliverRecord r.floor r.head target expected r.position r.entry with
    | .record entry next => .ok (entry, next)
    | .regressed => .error .regressed
    | .gap => .error .gap
    | .torn => .error .torn

/-- One required range. A missing reply while a position is due is a gap. -/
def scan (target : Nat) : Nat → List (Read E) → Except Refusal (List (Nat × E))
  | _, [] => .error .gap
  | expected, r :: rest =>
    match step target expected r with
    | .error refusal => .error refusal
    | .ok (entry, none) => .ok [(r.position, entry)]
    | .ok (entry, some next) => (scan target next rest).map ((r.position, entry) :: ·)

theorem admits_iff {floor head target expected position : Nat} :
    admitsPagePosition floor head target expected position = true ↔
      0 < floor ∧ floor ≤ position ∧ position ≤ head ∧ position ≤ target ∧ position = expected := by
  simp [admitsPagePosition, and_assoc]

/-- After an admitted record the page decision never stalls. -/
theorem afterPage_admitted {expected target : Nat} (le : expected ≤ target) :
    afterPage expected expected target =
      if expected = target then _root_.Logkeeper.Fold.Fold.PageProgress.complete
      else _root_.Logkeeper.Fold.Fold.PageProgress.fetch (expected + 1) := by
  unfold afterPage
  by_cases done : expected = target
  · simp [done]
  · have go : expected < target ∧ expected < expected + 1 := ⟨by omega, by omega⟩
    simp [done, go]

theorem step_admitted {target expected : Nat} {r : Read E}
    (adm : admitsPagePosition r.floor r.head target expected r.position = true) :
    step target expected r = .ok (r.entry, if expected = target then none else some (expected + 1)) := by
  obtain ⟨floor0, floorLe, hi, upper, same⟩ := admits_iff.mp adm
  have read : Log.Page.start r.floor r.head expected false false = .read := by
    simp [Log.Page.start, Nat.ne_of_gt floor0, Nat.not_lt.mpr (show r.floor - 1 ≤ r.head by omega),
      Nat.not_lt.mpr (show r.floor ≤ expected by omega)]
  simp only [step, read, deliverRecord, adm, ↓reduceIte]
  rw [same, afterPage_admitted (by omega)]
  by_cases done : expected = target <;> simp [done]

/-- Starting a warm scan distinguishes an applied record still held in
memory from a checkpoint with no anchor to compare. -/
inductive Resume where
  | regressed
  | current
  | verify
  | advance (first : Nat)
  deriving DecidableEq, Repr

def resume (applied target : Nat) (recorded : Bool) : Resume :=
  if target < applied then .regressed
  else if recorded then .verify
  else if target = applied then .current
  else .advance (applied + 1)

/-- Reusing the resume decision at stream exhaustion requires the
requested end and no pending comparison, including for a zero-length tail. -/
theorem release_iff (applied target : Nat) (pending : Bool) :
    resume applied target pending = .current ↔ applied = target ∧ pending = false := by
  by_cases same : applied = target
  · subst target
    cases pending <;> simp [resume]
  · cases pending <;> simp [resume, same, Ne.symm same] <;> split <;> simp

inductive Extent where
  | complete (count : Nat)
  | interrupted
  | gap
  deriving DecidableEq, Repr

/-- Lookahead is available during image selection. Application receives
only the prefix owed by the target, or the prefix before an unsupported
position that is still owed. -/
def extent (predecessor target count : Nat) (extension : Option Nat) : Extent :=
  let last := predecessor + count
  if predecessor ≤ target ∧ last < 2 ^ 64 then
    match extension with
    | none => if target ≤ last then .complete (target - predecessor) else .gap
    | some atPos =>
      if atPos = last + 1 then
        if target < atPos then .complete (target - predecessor) else .interrupted
      else .gap
  else .gap

def resumable (applied atPos target : Nat) (anchor : Option Nat) : Bool :=
  decide (applied + 1 = atPos ∧ atPos ≤ target ∧ anchor.getD 0 ≤ applied)

theorem interrupted_iff (predecessor target count atPos : Nat) :
    extent predecessor target count (some atPos) = .interrupted ↔
      predecessor + count < 2 ^ 64 ∧ predecessor + count + 1 = atPos ∧ atPos ≤ target := by
  unfold extent
  dsimp only
  split <;> (try split) <;> (try split) <;> simp_all <;> omega

theorem interrupted_handoff (predecessor target count atPos : Nat) (anchor : Option Nat)
    (stop : extent predecessor target count (some atPos) = .interrupted) :
    resumable (predecessor + count) atPos target anchor = true ↔ anchor.getD 0 < atPos := by
  obtain ⟨_, next, owed⟩ := (interrupted_iff _ _ _ _).mp stop
  simp [resumable, next, owed]
  omega

/-- A digest comparison settles the question when available. Otherwise
all three decoded components must match the applied record. -/
def anchorMatches (applied position : Nat) (digest : Option Bool)
    (heldEpoch readEpoch : Nat) (sameRecord sameSections : Bool) : Bool :=
  if position = applied then
    digest.getD (decide (heldEpoch = readEpoch) && sameRecord && sameSections)
  else false

theorem anchor_matches_iff (applied position : Nat) (digest : Option Bool)
    (heldEpoch readEpoch : Nat) (sameRecord sameSections : Bool) :
    anchorMatches applied position digest heldEpoch readEpoch sameRecord sameSections = true ↔
      position = applied ∧ (digest = some true ∨
        (digest = none ∧ heldEpoch = readEpoch ∧ sameRecord = true ∧ sameSections = true)) := by
  cases digest <;> simp [anchorMatches, and_assoc]

/-- The anchor is checked before decoding any new entry. The comparison
function projects a completed `Committed::replayed` call to its answer. -/
def warm (applied target : Nat) (recorded : Bool) (agrees : E → Bool)
    (reads : List (Read E)) : Except Refusal (List (Nat × E)) :=
  match resume applied target recorded with
  | .regressed => .error .regressed
  | .current => .ok []
  | .advance first => scan target first reads
  | .verify =>
    match reads with
    | [] => .error .gap
    | anchor :: rest =>
      match step target applied anchor with
      | .error refusal => .error refusal
      | .ok (entry, next) =>
        if agrees entry then
          match next with
          | none => .ok []
          | some first => scan target first rest
        else .error .regressed

/-- A matching anchor consumes a record but adds no fold work. A different
record at the same ordinal refuses even when there is no further tail. -/
theorem warm_anchor (applied target : Nat) (agrees : E → Bool)
    (anchor : Read E) (rest : List (Read E))
    (adm : admitsPagePosition anchor.floor anchor.head target applied anchor.position = true) :
    warm applied target true agrees (anchor :: rest) =
      if agrees anchor.entry then warm applied target false agrees rest else .error .regressed := by
  obtain ⟨_, _, _, hi, same⟩ := admits_iff.mp adm
  have valid : ¬target < applied := by omega
  simp only [warm, resume, valid, ↓reduceIte, Bool.false_eq_true, step_admitted adm]
  by_cases done : applied = target
  · simp [done]
  · simp [done, Ne.symm done]

/-- `Page::unchanged_tail` checks a single returned member at the held
floor. A weak quorum head withholds this shortcut. -/
def unchanged (applied heldFloor floor head : Nat) : List (Nat × E) → Option E
  | [(p, payload)] =>
    if head = applied ∧ floor = heldFloor then
      match deliverRecord floor head applied applied p payload with
      | .record value none => some value
      | _ => none
    else none
  | _ => none

theorem unchanged_iff {applied heldFloor floor head : Nat} {records : List (Nat × E)} {e : E} :
    unchanged applied heldFloor floor head records = some e ↔
      head = applied ∧ floor = heldFloor ∧ 0 < heldFloor ∧ heldFloor ≤ applied ∧
      records = [(applied, e)] := by
  constructor
  · intro accepted
    match records with
    | [] | _ :: _ :: _ => cases accepted
    | [(p, payload)] =>
      simp only [unchanged] at accepted
      split at accepted
      · rename_i same
        by_cases ok : admitsPagePosition floor head applied applied p = true
        · obtain ⟨positive, retained, _, _, rfl⟩ := admits_iff.mp ok
          simp [deliverRecord, ok, afterPage_admitted (Nat.le_refl p)] at accepted
          exact ⟨same.1, same.2, same.2 ▸ positive, same.2 ▸ retained, by rw [accepted]⟩
        · by_cases before : p < applied <;> by_cases after : applied < p <;>
            simp [deliverRecord, refusal, ok, before, after] at accepted
      · cases accepted
  · rintro ⟨rfl, rfl, positive, retained, rfl⟩
    have ok := admits_iff.mpr ⟨positive, retained, Nat.le_refl _, Nat.le_refl _, rfl⟩
    simp [unchanged, deliverRecord, ok, afterPage_admitted (Nat.le_refl _)]

/-- Boolean observation of reuse, with a successful fresh head query
and a completed page read. The payload is the observed digest. -/
def Reuses (applied heldFloor : Nat) (held : Option E) (selected floor head : Nat)
    (records : List (Nat × E)) : Prop :=
  ∃ e, held = some e ∧ resume applied selected false = .current ∧
    unchanged applied heldFloor floor head records = some e

/-- The least information needed for the reuse bit alone. A missing
digest or an impossible retained interval gives the same constant answer. -/
def reuseKey (applied heldFloor : Nat) (held : Option E) : Option (Nat × Nat × E) :=
  if 0 < heldFloor ∧ heldFloor ≤ applied then held.map fun e => (applied, heldFloor, e)
  else none

theorem reuse_iff {applied heldFloor selected floor head : Nat} {held : Option E}
    {records : List (Nat × E)} :
    Reuses applied heldFloor held selected floor head records ↔
      ∃ e, reuseKey applied heldFloor held = some (selected, floor, e) ∧
        head = selected ∧ records = [(selected, e)] := by
  constructor
  · rintro ⟨e, rfl, same, opened⟩
    obtain ⟨rfl, _⟩ := (release_iff ..).mp same
    obtain ⟨rfl, rfl, positive, retained, rfl⟩ := unchanged_iff.mp opened
    exact ⟨e, by simp [reuseKey, positive, retained], rfl, rfl⟩
  · rintro ⟨e, key, rfl, rfl⟩
    unfold reuseKey at key
    split at key
    · rename_i valid
      obtain ⟨payload, someHeld, eq⟩ := Option.map_eq_some_iff.mp key
      cases eq
      exact ⟨_, someHeld, (release_iff ..).mpr ⟨rfl, rfl⟩,
        unchanged_iff.mpr ⟨rfl, rfl, valid.1, valid.2, rfl⟩⟩
    · cases key

/-- Every key distinction has a separating singleton read. No conclusion
about hiding errors, serving a newer read or reconstructing a digest
from its payload is needed for this observation language. -/
theorem reuse_observations_iff (a f b g : Nat) (left right : Option E) :
    (∀ selected floor head records, Reuses a f left selected floor head records ↔
      Reuses b g right selected floor head records) ↔
    reuseKey a f left = reuseKey b g right := by
  constructor
  · intro equiv
    apply Option.ext
    rintro ⟨selected, floor, e⟩
    simpa [reuse_iff] using equiv selected floor selected [(selected, e)]
  · intro same selected floor head records
    rw [reuse_iff, reuse_iff, same]

/-- A successful shortcut is a zero-application warm read. The only
record consumed is the held anchor and every later read stays unused. -/
theorem reuse_warm {applied heldFloor selected floor head : Nat} {held : Option E}
    {records : List (Nat × E)} (accepted : Reuses applied heldFloor held selected floor head records)
    (agrees : E → Bool) (compares : ∀ e, held = some e → agrees e = true) (rest : List (Read E)) :
    warm applied selected true agrees
      (records.map (fun r => ⟨floor, head, r.1, r.2⟩) ++ rest) = .ok [] := by
  obtain ⟨e, he, same, opened⟩ := accepted
  obtain ⟨rfl, rfl, positive, retained, rfl⟩ := unchanged_iff.mp opened
  obtain ⟨rfl, _⟩ := (release_iff ..).mp same
  simp only [List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  rw [warm_anchor head head agrees ⟨floor, head, head, e⟩ rest
    (admits_iff.mpr ⟨positive, retained, Nat.le_refl _, Nat.le_refl _, rfl⟩)]
  simp [compares e he, warm, resume]

/-- An exact criterion for a completed anchor comparison to preserve a
successful suffix. In particular identical user records alone do not suffice. -/
theorem warm_identity (applied target heldEpoch : Nat)
    (digest : E → Option Bool) (epoch : E → Nat) (record sections : E → Bool)
    (anchor : Read E) (rest : List (Read E)) (out : List (Nat × E))
    (adm : admitsPagePosition anchor.floor anchor.head target applied anchor.position = true)
    (suffix : warm applied target false (fun _ => false) rest = .ok out) :
    warm applied target true
        (fun e => anchorMatches applied anchor.position (digest e) heldEpoch (epoch e) (record e) (sections e))
        (anchor :: rest) = .ok out ↔
      digest anchor.entry = some true ∨
        (digest anchor.entry = none ∧ heldEpoch = epoch anchor.entry ∧
          record anchor.entry = true ∧ sections anchor.entry = true) := by
  have position := (admits_iff.mp adm).2.2.2.2
  have unaffected (comparison : E → Bool) : warm applied target false comparison rest = .ok out := by
    have before := (admits_iff.mp adm).2.2.2.1
    have valid : ¬target < applied := by omega
    by_cases done : target = applied <;>
      simp only [warm, resume, valid, done, Nat.lt_irrefl, Bool.false_eq_true, ↓reduceIte] at suffix ⊢ <;>
        exact suffix
  rw [warm_anchor _ _ _ _ _ adm, unaffected]
  by_cases equal : digest anchor.entry = some true <;> simp [anchor_matches_iff, position, equal]

theorem scan_cons (target expected : Nat) (r : Read E) (rest : List (Read E))
    (out : List (Nat × E)) :
    scan target expected (r :: rest) = .ok out ↔
      admitsPagePosition r.floor r.head target expected r.position = true ∧
      if expected = target then out = [(expected, r.entry)]
      else ∃ more, scan target (expected + 1) rest = .ok more ∧
        out = (expected, r.entry) :: more := by
  rw [scan]
  by_cases adm : admitsPagePosition r.floor r.head target expected r.position = true
  · obtain ⟨_, _, _, _, same⟩ := admits_iff.mp adm
    simp only [step_admitted adm, adm, true_and]
    rw [same]
    by_cases done : expected = target
    · simp [done] <;> exact eq_comm
    · rw [ite_eq_right done, ite_eq_right done]
      cases tail : scan target (expected + 1) rest <;> simp [Except.map, tail] <;> exact eq_comm
  · rw [iff_false_intro adm, false_and, iff_false]
    unfold step deliverRecord refusal
    rw [ite_eq_right adm]
    cases Log.Page.start r.floor r.head expected false false <;>
      by_cases lt : r.position < expected <;> by_cases gt : expected < r.position <;>
        simp_all only [↓reduceIte, reduceCtorEq, not_false_eq_true]

/-- Exact ordinals: an accepted tail names every position from `expected`
through `target` once, in order. -/
theorem scan_positions (target : Nat) :
    ∀ (reads : List (Read E)) (expected : Nat) (out : List (Nat × E)),
      scan target expected reads = .ok out →
      0 < expected ∧ expected ≤ target ∧
        out.map Prod.fst = List.range' expected (target + 1 - expected) := by
  intro reads
  induction reads with
  | nil => intro expected out h; simp [scan] at h
  | cons r rest ih =>
    intro expected out h
    obtain ⟨adm, accepted⟩ := (scan_cons ..).mp h
    obtain ⟨floor0, floorLe, _, upper, same⟩ := admits_iff.mp adm
    refine ⟨by omega, by omega, ?_⟩
    split at accepted
    · rename_i done
      rw [accepted, ← done, Nat.add_sub_cancel_left] <;> rfl
    · obtain ⟨more, tail, rfl⟩ := accepted
      have count : target + 1 - expected = (target + 1 - (expected + 1)) + 1 := by omega
      simp only [List.map_cons]
      rw [(ih _ _ tail).2.2, count, List.range'_succ]

/-- Every record the keeper authenticated is the log's entry at its position. -/
def Authentic (log : List E) (reads : List (Read E)) : Prop :=
  ∀ r ∈ reads, log[r.position - 1]? = some r.entry

/-- The record came from its own page, whose quorum saw a prefix of one
logical history. Different replies may have decreasing heads and unrelated
floors. Nothing requires the eventual floor to retain the record. -/
def Backed (log : List E) (r : Read E) : Prop :=
  ∃ (view : Log.View E) (page : Log.Page view),
    view.history <+: log ∧ r.floor = view.floor + 1 ∧ r.head = view.head ∧
    page.after < r.position ∧ r.position ≤ page.through ∧
    page.records[r.position - page.after - 1]? = some r.entry

theorem Backed.exact {log : List E} {r : Read E} (backed : Backed log r) :
    0 < r.floor ∧ r.floor ≤ r.position ∧ r.position ≤ r.head ∧
      log[r.position - 1]? = some r.entry := by
  obtain ⟨view, page, ⟨suffix, same⟩, floor, head, lo, hi, found⟩ := backed
  have retained := page.retained
  have available := page.available
  refine ⟨by omega, by omega, by omega, ?_⟩
  rw [page.at_position lo hi] at found
  rw [← same, List.getElem?_append_left (List.getElem?_eq_some_iff.mp found).1]
  exact found

/-- An exact criterion for the scan independent of the follower's state.
Only the positions and page membership of the demanded prefix matter.
The reply can offer arbitrary records after the target. -/
theorem scan_range (log : List E) (target : Nat) :
    ∀ (reads : List (Read E)) (expected : Nat) (out : List (Nat × E)),
      expected ≤ target →
      (∀ r ∈ reads.take (target + 1 - expected), Backed log r) →
      (scan target expected reads = .ok out ↔
        (reads.take (target + 1 - expected)).map Read.position =
          List.range' expected (target + 1 - expected) ∧
        out = (reads.take (target + 1 - expected)).map fun r => (r.position, r.entry)) := by
  intro reads
  induction reads with
  | nil =>
    intro expected out due _
    have count : target + 1 - expected = (target - expected) + 1 := by omega
    simp [scan, count, List.range'_succ]
  | cons r rest ih =>
    intro expected out due backed
    have count : target + 1 - expected = (target + 1 - (expected + 1)) + 1 := by omega
    rw [count, List.take_succ_cons] at backed
    obtain ⟨positive, retained, committed, _⟩ := (backed r (by simp)).exact
    have admitted : admitsPagePosition r.floor r.head target expected r.position = true ↔
        r.position = expected := by
      rw [admits_iff]
      omega
    rw [scan_cons, admitted, count, List.take_succ_cons, List.range'_succ]
    simp only [List.map_cons, List.cons.injEq, and_assoc]
    by_cases same : r.position = expected
    · rw [same]
      by_cases done : expected = target
      · simp [done]
      · have tail : ∀ x ∈ rest.take (target + 1 - (expected + 1)), Backed log x :=
          fun x m => backed x (List.mem_cons_of_mem _ m)
        simp only [true_and, ite_eq_right done, ih (expected + 1) _ (by omega) tail]
        constructor
        · rintro ⟨more, ⟨positions, rfl⟩, rfl⟩
          exact ⟨positions, rfl⟩
        · rintro ⟨positions, rfl⟩
          exact ⟨_, ⟨positions, rfl⟩, rfl⟩
    · simp [same]

/-- An accepted position delivered to the fold reader at one epoch. -/
def deliver (epoch : Nat) (p : Nat × E) : Delivery E := ⟨p.1, epoch, p.2⟩

theorem inOrder_cons {log : List E} {epoch start : Nat} {e : E} (k : Nat)
    (found : log[start - 1]? = some e) :
    inOrder log epoch start (k + 1) = ⟨start, epoch, e⟩ :: inOrder log epoch (start + 1) k := by
  simp [inOrder, found]

/-- Exact entries: the accepted tail is the in-order delivery of the log
from `expected`, which the log therefore reaches. -/
theorem scan_inOrder (log : List E) (epoch target : Nat) :
    ∀ (reads : List (Read E)) (expected : Nat) (out : List (Nat × E)),
      Authentic log reads → scan target expected reads = .ok out →
      target ≤ log.length ∧
        out.map (deliver epoch) = inOrder log epoch expected (target + 1 - expected) := by
  intro reads
  induction reads with
  | nil => intro expected out _ h; simp [scan] at h
  | cons r rest ih =>
    intro expected out auth h
    obtain ⟨adm, accepted⟩ := (scan_cons ..).mp h
    obtain ⟨floor0, floorLe, _, upper, same⟩ := admits_iff.mp adm
    have found : log[expected - 1]? = some r.entry := by
      have stored := auth r (by simp)
      rwa [same] at stored
    split at accepted
    · have within : expected - 1 < log.length := (List.getElem?_eq_some_iff.mp found).1
      refine ⟨by omega, ?_⟩
      have one : target + 1 - expected = 0 + 1 := by omega
      rw [accepted, one, inOrder_cons 0 found] <;> rfl
    · obtain ⟨more, tail, rfl⟩ := accepted
      obtain ⟨fits, delivered⟩ :=
        ih (expected + 1) more (fun r' m => auth r' (List.mem_cons_of_mem _ m)) tail
      refine ⟨fits, ?_⟩
      have count : target + 1 - expected = (target + 1 - (expected + 1)) + 1 := by omega
      simp only [List.map_cons]
      rw [delivered, count, inOrder_cons _ found] <;> rfl

/-- A successful tail derives the admission of the checkpoint it continues:
the first page's retained floor reaches no further than `through + 1`.
`replay_order::admits_checkpoint` is therefore a consequence of the page
check at the first tail position, not an extra premise of the tail. -/
theorem admitted (target through : Nat) (first : Read E) (rest : List (Read E))
    (out : List (Nat × E)) (scanned : scan target (through + 1) (first :: rest) = .ok out) :
    Cover.admitsCheckpoint (first.floor - 1) through = true ∧ 0 < first.floor := by
  obtain ⟨floor0, floorLe, _, _, same⟩ := admits_iff.mp ((scan_cons ..).mp scanned).1
  refine ⟨?_, floor0⟩
  simp only [Cover.admitsCheckpoint, decide_eq_true_eq]
  omega

/-- A target at the checkpoint reads no tail; an accepted tail is never empty. -/
theorem nonempty (target expected : Nat) (reads : List (Read E)) (out : List (Nat × E))
    (scanned : scan target expected reads = .ok out) : out ≠ [] := by
  obtain ⟨_, le, positions⟩ := scan_positions target reads expected out scanned
  intro empty
  subst empty
  have count := congrArg List.length positions
  simp only [List.map_nil, List.length_nil, List.length_range'] at count
  omega

/-- **Checkpoint and tail.** A reader holding the fold of the log through its
checkpoint, given an accepted tail of authenticated records, holds exactly the
fold of the log through the target. -/
theorem restored {M : Type} (F : Fold E M) (log : List E) (r : Reader M) (epoch target : Nat)
    (reads : List (Read E)) (out : List (Nat × E))
    (holds : Holds F log r) (fresh : r.epoch ≤ epoch) (auth : Authentic log reads)
    (scanned : scan target (r.applied + 1) reads = .ok out) :
    (replay F r (out.map (deliver epoch))).applied = target ∧
      Holds F log (replay F r (out.map (deliver epoch))) ∧
      (replay F r (out.map (deliver epoch))).summary = F.run (log.take target) := by
  obtain ⟨_, below, _⟩ := scan_positions target reads (r.applied + 1) out scanned
  obtain ⟨fits, same⟩ := scan_inOrder log epoch target reads (r.applied + 1) out auth scanned
  obtain ⟨reached, held⟩ :=
    _root_.Logkeeper.Fold.Fold.replay_complete F log r (target + 1 - (r.applied + 1)) epoch holds fresh (by omega)
  have reach : (replay F r (out.map (deliver epoch))).applied = target := by
    rw [same, reached]
    omega
  have holdsTail : Holds F log (replay F r (out.map (deliver epoch))) := by
    rw [same]
    exact held
  refine ⟨reach, holdsTail, ?_⟩
  rw [holdsTail.2, reach]

/-- An accepted tail carries exactly the log's entries after the checkpoint, through the target. -/
theorem scan_entries (log : List E) (target : Nat) :
    ∀ (reads : List (Read E)) (through : Nat) (out : List (Nat × E)),
      Authentic log reads → scan target (through + 1) reads = .ok out →
      out.map Prod.snd = (log.take target).drop through := by
  intro reads
  induction reads with
  | nil => intro through out _ h; simp [scan] at h
  | cons r rest ih =>
    intro through out auth h
    obtain ⟨adm, accepted⟩ := (scan_cons ..).mp h
    obtain ⟨_, _, _, upper, same⟩ := admits_iff.mp adm
    have found : log[through]? = some r.entry := by
      simpa only [same, Nat.add_sub_cancel] using auth r (by simp)
    obtain ⟨present, entry⟩ := List.getElem?_eq_some_iff.mp found
    have within : through < (log.take target).length := by
      rw [List.length_take]
      omega
    have head := List.drop_eq_getElem_cons within
    rw [List.getElem_take, entry] at head
    split at accepted
    · have past : (log.take target).length ≤ through + 1 := by
        rw [List.length_take]
        omega
      rw [accepted, head, List.drop_eq_nil_of_le past] <;> rfl
    · obtain ⟨more, tail, rfl⟩ := accepted
      have later := ih (through + 1) more (fun r' m => auth r' (List.mem_cons_of_mem _ m)) tail
      rw [head, List.map_cons, later] <;> rfl

/-- **Checkpoint and tail, for a checkpoint that stores less than the state.** `restored` asks that the reader hold the
fold itself. A checkpoint that only stands for it, such as one without the rows its floor expired, stands for the log
through the target after the same tail. An empty tail is `held` itself, because a scan never accepts one. -/
theorem resumed {S : Type} (machine : Resumable E S) (log : List E) (target through : Nat) (reads : List (Read E))
    (out : List (Nat × E)) (state : S) (held : machine.Covers state (log.take through))
    (auth : Authentic log reads) (scanned : scan target (through + 1) reads = .ok out) :
    machine.Covers ((out.map Prod.snd).foldl machine.step state) (log.take target) := by
  obtain ⟨_, below, _⟩ := scan_positions target reads (through + 1) out scanned
  rw [scan_entries log target reads through out auth scanned]
  exact held.to_cut (Nat.le_of_succ_le below)

/-- The answers a positional decision gives over a tail: a customer receipt
is a function of the ordinal and the entry at it. -/
def receipts {R : Type} (answer : Nat → E → Option R) (tail : List (Nat × E)) : List R :=
  tail.filterMap (fun p => answer p.1 p.2)

/-- Receipts survive restoration at their original ordinals. -/
theorem receipts_preserved {R : Type} (answer : Nat → E → Option R) (log : List E)
    (epoch target expected : Nat) (reads : List (Read E)) (out : List (Nat × E))
    (auth : Authentic log reads) (scanned : scan target expected reads = .ok out) :
    receipts answer out =
      (inOrder log epoch expected (target + 1 - expected)).filterMap
        (fun d => answer d.position d.entry) := by
  rw [← (scan_inOrder log epoch target reads expected out auth scanned).2, List.filterMap_map] <;> rfl

/-! ## Constructing a replay from page intervals -/

/-- A nonempty reply of the logical port. Its page supplies the entries.
The only common evidence is that each view names a prefix of one log. -/
structure Reply (log : List E) where
  view : Log.View E
  page : Log.Page view
  prefixOf : view.history <+: log
  progress : page.after < page.through

variable {log : List E}

def Reply.reads (p : Reply log) : List (Read E) :=
  (p.page.records.zipIdx (p.page.after + 1)).map fun pair =>
    ⟨p.view.floor + 1, p.view.head, pair.2, pair.1⟩

theorem Reply.backed (p : Reply log) (r : Read E) (member : r ∈ p.reads) : Backed log r := by
  obtain ⟨⟨entry, position⟩, mem, rfl⟩ := List.mem_map.mp member
  obtain ⟨lo, stored⟩ := List.mk_mem_zipIdx_iff_le_and_getElem?_sub.mp mem
  have size := (List.getElem?_eq_some_iff.mp stored).1
  rw [Log.page_length] at size
  refine ⟨p.view, p.page, p.prefixOf, rfl, rfl, lo, ?_, ?_⟩
  · change position ≤ p.page.through
    omega
  · rw [Nat.sub_sub]
    exact stored

theorem Reply.positions (p : Reply log) :
    p.reads.map Read.position = List.range' (p.page.after + 1) (p.page.through - p.page.after) := by
  unfold reads
  rw [List.map_map, ← Log.page_length]
  exact List.zipIdx_map_snd _ _

/-- The first page starts at the checkpoint successor, each subsequent page
starts at the previous successor, and the final one ends at the target. -/
def covers (through target : Nat) : List (Reply log) → Prop
  | [] => through = target
  | p :: rest => p.page.after = through ∧ covers p.page.through target rest

/-- Exact fold work and bounds on the number of successful page replies.
The per-page bound is explicit because it depends on the read provider. -/
theorem covered_range (through target limit : Nat) (pages : List (Reply log))
    (covered : covers through target pages)
    (bounded : ∀ p ∈ pages, p.page.through - p.page.after ≤ limit) :
    through ≤ target ∧
      (pages.flatMap Reply.reads).map Read.position = List.range' (through + 1) (target - through) ∧
      pages.length ≤ target - through ∧ target - through ≤ pages.length * limit := by
  induction pages generalizing through with
  | nil =>
    change through = target at covered
    simp [covered]
  | cons p rest ih =>
    obtain ⟨rfl, tail⟩ := covered
    obtain ⟨within, positions, least, most⟩ :=
      ih p.page.through tail (fun q mem => bounded q (List.mem_cons_of_mem _ mem))
    have advances := p.progress
    have cap := bounded p (by simp)
    refine ⟨by omega, ?_, ?_⟩
    · rw [List.flatMap_cons, List.map_append, p.positions, positions]
      have span : target - p.page.after =
          p.page.through - p.page.after + (target - p.page.through) := by omega
      rw [span, ← List.range'_append_1,
        show p.page.after + 1 + (p.page.through - p.page.after) = p.page.through + 1 by omega]
    · rw [List.length_cons, Nat.succ_mul]
      omega

/-! ## Retained reads across trim retries -/

/-- Reaching a bound issues no further request. An empty reply supplies
the floor, quorum head and active segment base of the stand serving it.
A trim carries a replacement floor instead. -/
inductive PassEnd where
  | drained
  | empty (floor head servingBase : Nat)
  | trimmed (floor : Nat)
  | extension (position : Nat)

/-- The caller samples the newest segment once per attempt. A later
stand can serve the page after a writer change. -/
structure PassReply (log : List E) where
  pages : List (Reply log)
  newest : Option Nat
  stop : PassEnd

def PassReply.trimmed (b : PassReply log) : Option Nat :=
  match b.stop with
  | .trimmed floor => some floor
  | _ => none

def PassReply.extension (b : PassReply log) : Option Nat :=
  match b.stop with
  | .extension position => some position
  | _ => none

/-- A scheduled probe becomes mandatory if a successor now seals the
requested position. A previously captured promise stays mandatory. -/
def emptyAnswer (pass : Log.Retained.Pass) (expected : Nat) (newest : Option Nat)
    (floor head servingBase : Nat) : Log.Page.Start :=
  let probe := decide (Log.Retained.span pass expected newest = .probe)
  Log.Page.start floor head expected (probe && decide (servingBase ≤ expected)) true

theorem active_probe_iff (pass : Log.Retained.Pass) (expected : Nat) (newest : Option Nat)
    (floor head servingBase : Nat) :
    emptyAnswer pass expected newest floor head servingBase = .probeEnd ↔
      0 < floor ∧ floor - 1 ≤ head ∧ floor ≤ expected ∧ pass = .probe ∧
      (∃ base, newest = some base ∧ base ≤ expected) ∧ servingBase ≤ expected ∧ head < expected := by
  simp [emptyAnswer, Log.Page.probe_end_iff, Log.Retained.span_probe, and_assoc]

def PassReply.accepts (b : PassReply log) (pass : Log.Retained.Pass) (expected limit : Nat) : Bool :=
  match b.stop with
  | .trimmed _ => true
  | .extension _ => decide (0 < limit)
  | .drained => !(pass == .probe && b.pages.isEmpty)
  | .empty floor head servingBase =>
    b.pages.isEmpty && decide (0 < limit) &&
      decide (emptyAnswer pass expected b.newest floor head servingBase = .probeEnd)

/-- Consume adjacent nonempty pages within both the pass and per-reply bounds.
Only a delivered page contributes a head to the running maximum. -/
def readPass (limit bound prior : Nat) (head : Option Nat) :
    List (Reply log) → Option (Nat × Option Nat)
  | [] => some (prior, head)
  | p :: rest =>
    if p.page.after = prior ∧ p.page.through - prior ≤ limit ∧ p.page.through ≤ bound then
      readPass limit bound p.page.through (some (Log.Page.observedHead head p.view.head)) rest
    else none

/-- The scan requests only the portion of the inclusive range that
fits in the per-page capacity. Empty ranges issue no request. -/
def pageLimit (expected target capacity : Nat) : Nat :=
  min capacity (target + 1 - expected)

theorem page_limit_pos {expected target capacity : Nat} :
    0 < pageLimit expected target capacity ↔ expected ≤ target ∧ 0 < capacity := by
  unfold pageLimit
  omega

/-- An empty reply from a selected segment can stop the active probe.
The provider may return an empty page on a zero-sized request or past
the segment head. Neither a zero limit nor a later segment base can
justify emptiness at an otherwise promised position. -/
theorem empty_response {base floor head expected target capacity : Nat}
    (selected : base ≤ expected) (requested : expected ≤ target) (positive : 0 < capacity)
    (header : 0 < floor ∧ floor - 1 ≤ head ∧ floor ≤ expected)
    (empty : pageLimit expected target capacity = 0 ∨ head < max expected base) :
    head < expected ∧ Log.Page.start floor head expected true true = .probeEnd ∧
      Log.Page.start floor head expected false true = .gap := by
  have room := page_limit_pos.mpr ⟨requested, positive⟩
  have low : head < expected := by omega
  exact ⟨low, (Log.Page.probe_end_iff ..).mpr
    ⟨header.1, header.2.1, header.2.2, rfl, rfl, low⟩,
    Log.Page.promised_empty _ _ _ header.1 header.2.1 header.2.2⟩

/-- The two admission bounds on a nonempty response are exactly the
single limit passed to the provider by the native cursor. -/
theorem readPass_cons {capacity target prior : Nat} {initial : Option Nat}
    {p : Reply log} {rest : List (Reply log)} {result : Nat × Option Nat} :
    readPass capacity target prior initial (p :: rest) = some result ↔
      p.page.after = prior ∧ p.reads.length ≤ pageLimit (prior + 1) target capacity ∧
        readPass capacity target p.page.through
          (some (Log.Page.observedHead initial p.view.head)) rest = some result := by
  have width := congrArg List.length p.positions
  simp only [List.length_map, List.length_range'] at width
  have progress := p.progress
  rw [readPass]
  unfold pageLimit
  split
  · rename_i valid
    exact ⟨fun h => ⟨valid.1, by omega, h⟩, fun h => h.2.2⟩
  · constructor
    · intro impossible
      cases impossible
    · rintro ⟨same, fits, _⟩
      omega

/-- Only heads from delivered replies enter the fold, in read order. -/
theorem readPass_observed {limit bound prior last : Nat} {initial seen : Option Nat}
    {pages : List (Reply log)} (read : readPass limit bound prior initial pages = some (last, seen)) :
    seen = (pages.map (fun p => p.view.head)).foldl
      (fun saved h => some (Log.Page.observedHead saved h)) initial := by
  induction pages generalizing prior initial with
  | nil =>
    simp only [readPass, Option.some.injEq, Prod.mk.injEq] at read
    exact read.2.symm
  | cons p rest ih =>
    rw [List.map_cons, List.foldl_cons]
    exact ih (readPass_cons.mp read).2.2

/-- The retained reader consumes a finite sequence of passes. On a
trim it restarts from the new floor with an empty vector and the
obligation computed from the partially consumed pass. -/
def readRetained (target limit floor prior : Nat) (pass : Log.Retained.Pass)
    (kept : List (Reply log)) : List (PassReply log) → Option (Nat × Nat × List (Reply log) × Option Nat)
  | [] => none
  | b :: rest =>
    if b.accepts pass (prior + 1) limit then
      match readPass limit (Log.Retained.promise pass (prior + 1)) prior none b.pages with
      | none => none
      | some (last, seen) =>
        match b.extension with
        | some position =>
          if rest.isEmpty ∧ position = last + 1 ∧ position ≤ Log.Retained.promise pass (prior + 1) then
            some (floor, last, kept ++ b.pages, some position)
          else none
        | none =>
          match b.trimmed with
          | some trimmed =>
            match Log.Retained.retry pass last target trimmed seen with
            | none => none
            | some required =>
              readRetained target limit trimmed (trimmed - 1) (.target required) [] rest
          | none =>
            match Log.Retained.advance pass (prior + 1) last seen b.newest with
            | .gap => none
            | .complete => if rest.isEmpty then some (floor, last, kept ++ b.pages, none) else none
            | .next next => readRetained target limit floor last next (kept ++ b.pages) rest
    else none

/-- A bare end of iteration cannot certify an absent record. Both
samples must place the same first unread position in the active segment. -/
theorem empty_pass_iff (target limit floor prior : Nat) (pass : Log.Retained.Pass)
    (kept : List (Reply log)) (newest : Option Nat) (first head servingBase : Nat) :
    readRetained target limit floor prior pass kept [⟨[], newest, .empty first head servingBase⟩] =
      some (floor, prior, kept, none) ↔
    0 < limit ∧ 0 < first ∧ first - 1 ≤ head ∧ first ≤ prior + 1 ∧ pass = .probe ∧
      (∃ base, newest = some base ∧ base ≤ prior + 1) ∧ servingBase ≤ prior + 1 ∧ head < prior + 1 := by
  simp only [readRetained, PassReply.accepts, List.isEmpty_nil, Bool.and_eq_true, true_and,
    decide_eq_true_eq, active_probe_iff]
  split
  · rename_i valid
    obtain ⟨_, _, _, _, rfl, ⟨base, rfl, held⟩, _⟩ := valid
    simp [readPass, PassReply.extension, PassReply.trimmed, Log.Retained.advance, Log.Retained.span, *]
  · rename_i invalid
    constructor
    · intro h
      cases h
    · exact fun h => (invalid h).elim

/-- Under weak quorum evidence the same empty header can be a valid
end or a hole. Neither the old nor the serving stand alone decides.
Ending without a reply loses the distinction entirely. -/
theorem serving_stand_necessary :
    let read := fun (base : Nat) (stop : PassEnd) =>
      readRetained (log := [1, 2, 3, 4]) 3 1 1 3 .probe [] [⟨[], some base, stop⟩]
    read 1 (.empty 1 3 1) = some (1, 3, [], none) ∧ read 1 (.empty 1 3 5) = none ∧
      read 5 (.empty 1 3 1) = none ∧ read 1 .drained = none := by
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem readPass_range {limit bound prior last : Nat} {initial seen : Option Nat} {pages : List (Reply log)}
    (read : readPass limit bound prior initial pages = some (last, seen)) :
    covers prior last pages ∧
      (∀ p ∈ pages, p.page.through - p.page.after ≤ limit) ∧
      initial.getD 0 ≤ seen.getD 0 ∧ last ≤ max prior (seen.getD 0) := by
  induction pages generalizing prior initial with
  | nil =>
    simp only [readPass, Option.some.injEq, Prod.mk.injEq] at read
    obtain ⟨rfl, rfl⟩ := read
    simp [covers]
    exact Nat.le_max_left _ _
  | cons p rest ih =>
    rw [readPass] at read
    split at read
    · rename_i valid
      obtain ⟨range, bounded, maximum, through⟩ := ih read
      simp only [Option.getD_some, Log.Page.observedHead] at maximum
      have available := p.page.available
      refine ⟨⟨valid.1, range⟩, ?_, by omega, by omega⟩
      intro q mem
      rcases List.mem_cons.mp mem with rfl | tail
      · omega
      · exact bounded _ tail
    · contradiction

private theorem append_cover {start middle last : Nat} {xs ys : List (Reply log)}
    (left : covers start middle xs) (right : covers middle last ys) :
    covers start last (xs ++ ys) := by
  induction xs generalizing start with
  | nil =>
    change start = middle at left
    exact left.symm ▸ right
  | cons p rest ih => exact ⟨left.1, ih left.2⟩

/-- Decoding work includes every frame discarded by a later trim. -/
def decoded (passes : List (PassReply log)) : Nat :=
  ((passes.flatMap PassReply.pages).flatMap Reply.reads).length

private theorem passBound {limit : Nat} {b : PassReply log} {rest : List (PassReply log)}
    (here : ∀ p ∈ b.pages, p.page.through - p.page.after ≤ limit)
    (later : ∀ p ∈ rest.flatMap PassReply.pages, p.page.through - p.page.after ≤ limit) :
    ∀ p ∈ (b :: rest).flatMap PassReply.pages, p.page.through - p.page.after ≤ limit := by
  intro p mem
  rw [List.flatMap_cons] at mem
  exact (List.mem_append.mp mem).elim (here p) (later p)

/-- Every reply carries work even when a trim discards its frames.
The capacity bound applies to each nonempty delivered page. -/
theorem reply_work {limit : Nat} (pages : List (Reply log))
    (bounded : ∀ p ∈ pages, p.page.through - p.page.after ≤ limit) :
    pages.length ≤ (pages.flatMap Reply.reads).length ∧
      (pages.flatMap Reply.reads).length ≤ pages.length * limit := by
  induction pages with
  | nil => simp
  | cons p rest ih =>
    obtain ⟨lo, hi⟩ := ih (fun q mem => bounded q (List.mem_cons_of_mem _ mem))
    have cap := bounded p (by simp)
    have width := congrArg List.length p.positions
    simp only [List.length_map, List.length_range'] at width
    have nonempty := p.progress
    rw [List.flatMap_cons, List.length_append, List.length_cons, Nat.succ_mul]
    omega

private theorem prepend_positions {prior last resume finalCut : Nat} {xs ys : List Nat}
    (lo : prior ≤ last) (gap : last ≤ resume) (hi : resume ≤ finalCut)
    (first : xs = List.range' (prior + 1) (last - prior))
    (rest : List.Sublist ys (List.range' (resume + 1) (finalCut - resume))) :
    List.Sublist (xs ++ ys) (List.range' (prior + 1) (finalCut - prior)) := by
  rw [first, show finalCut - prior = last - prior + ((resume - last) + (finalCut - resume)) by omega,
    ← List.range'_append_1, show prior + 1 + (last - prior) = last + 1 by omega,
    ← List.range'_append_1, show last + 1 + (resume - last) = resume + 1 by omega]
  exact (List.sublist_append_of_sublist_right rest).append_left _

private theorem readRetained_bound {target limit floor prior finalFloor finalCut : Nat}
    {pass : Log.Retained.Pass} {kept pages : List (Reply log)} {passes : List (PassReply log)} {stop : Option Nat}
    (loaded : readRetained target limit floor prior pass kept passes = some (finalFloor, finalCut, pages, stop))
    (prefixPages : covers (floor - 1) prior kept)
    (prefixBound : ∀ p ∈ kept, p.page.through - p.page.after ≤ limit) :
    ∃ charges, Log.Retained.Drain target floor prior pass finalFloor finalCut charges stop ∧
      passes.length = charges.length ∧ covers (finalFloor - 1) finalCut pages ∧
      (∀ p ∈ pages, p.page.through - p.page.after ≤ limit) ∧
      (∀ p ∈ passes.flatMap PassReply.pages, p.page.through - p.page.after ≤ limit) ∧
      (∃ discarded, kept ++ passes.flatMap PassReply.pages = discarded ++ pages) ∧
      List.Sublist (((passes.flatMap PassReply.pages).flatMap Reply.reads).map Read.position)
        (List.range' (prior + 1) (finalCut - prior)) ∧
      decoded passes + (passes.filterMap PassReply.trimmed).length + prior ≤ finalCut := by
  induction passes generalizing floor prior pass kept with
  | nil => simp [readRetained] at loaded
  | cons b rest ih =>
    rw [readRetained] at loaded
    split at loaded
    case isFalse => contradiction
    cases read : readPass limit (Log.Retained.promise pass (prior + 1)) prior none b.pages with
    | none => simp [read] at loaded
    | some pair =>
      obtain ⟨last, seen⟩ := pair
      rw [read] at loaded
      obtain ⟨range, bounded, _, _⟩ := readPass_range read
      obtain ⟨progress, positions, _, _⟩ := covered_range prior last limit b.pages range bounded
      have volume : decoded (b :: rest) = last - prior + decoded rest := by
        have size := congrArg List.length positions
        simp only [List.length_map, List.length_range'] at size
        simp only [decoded, List.flatMap_cons, List.flatMap_append, List.length_append, size]
      have joined := append_cover prefixPages range
      have cap : ∀ p ∈ kept ++ b.pages, p.page.through - p.page.after ≤ limit := by
        intro p mem
        exact (List.mem_append.mp mem).elim (prefixBound p) (bounded p)
      cases extension : b.extension
      case some position =>
        simp only [extension] at loaded
        split at loaded
        case isFalse => contradiction
        rename_i accepted
        obtain ⟨done, rfl, requested⟩ := accepted
        have noTrim : b.trimmed = none := by
          cases ended : b.stop <;> simp [PassReply.extension, PassReply.trimmed, ended] at extension ⊢
        simp only [List.isEmpty_iff] at done
        subst rest
        simp only [Option.some.injEq, Prod.mk.injEq] at loaded
        obtain ⟨rfl, rfl, rfl, rfl⟩ := loaded
        refine ⟨_, .extension (head := seen) progress requested, rfl, joined, cap, by simpa using bounded,
          ⟨[], by simp⟩, ?_, ?_⟩
        · simp [positions]
        have empty : decoded ([] : List (PassReply log)) = 0 := rfl
        simp only [List.filterMap_cons, noTrim, List.filterMap_nil, List.length_nil]
        omega
      rw [extension] at loaded
      cases trim : b.trimmed with
      | some trimmed =>
        cases retry : Log.Retained.retry pass last target trimmed seen with
        | none => simp [trim, retry] at loaded
        | some required =>
          simp only [trim, retry] at loaded
          obtain ⟨_, _, passed, _, _⟩ := Log.Retained.retry_iff.mp retry
          obtain ⟨charges, run, count, served, bound, allBound, ⟨discarded, parts⟩, order, cost⟩ :=
            ih loaded rfl (by simp)
          simp only [List.nil_append] at parts
          refine ⟨_, .trim progress retry run, by simp only [List.length_cons, count], served, bound,
            passBound bounded allBound, ⟨kept ++ b.pages ++ discarded, ?_⟩, ?_, ?_⟩
          · simp only [List.flatMap_cons, parts, List.append_assoc]
          · rw [List.flatMap_cons, List.flatMap_append, List.map_append]
            exact prepend_positions progress (by omega) (by omega) positions order
          simp only [List.filterMap_cons, trim, List.length_cons]
          omega
      | none =>
        cases step : Log.Retained.advance pass (prior + 1) last seen b.newest with
        | gap => simp [trim, step] at loaded
        | complete =>
          cases rest with
          | cons x xs => simp [trim, step] at loaded
          | nil =>
            simp only [trim, step, List.isEmpty_nil, ↓reduceIte, Option.some.injEq,
              Prod.mk.injEq] at loaded
            obtain ⟨rfl, rfl, rfl, rfl⟩ := loaded
            refine ⟨_, .complete step, rfl, joined, cap, by simpa using bounded, ⟨[], by simp⟩, ?_, ?_⟩
            · simp [positions]
            have empty : decoded ([] : List (PassReply log)) = 0 := rfl
            simp only [List.filterMap_cons, trim, List.filterMap_nil, List.length_nil]
            omega
        | next next =>
          simp only [trim, step] at loaded
          obtain ⟨charges, run, count, served, bound, allBound, parts, order, cost⟩ :=
            ih loaded joined cap
          refine ⟨_, .more step run, by simp only [List.length_cons, count], served, bound,
            passBound bounded allBound, by simpa only [List.flatMap_cons, List.append_assoc] using parts,
            ?_, by simp only [List.filterMap_cons, trim]; omega⟩
          rw [List.flatMap_cons, List.flatMap_append, List.map_append]
          exact prepend_positions progress (Nat.le_refl _) (by omega) positions order

theorem retained_range {target limit floor last : Nat} {pages : List (Reply log)}
    {passes : List (PassReply log)} {stop : Option Nat}
    (loaded : readRetained target limit 1 0 (.target target) [] passes = some (floor, last, pages, stop)) :
    1 ≤ floor ∧ floor ≤ target + 1 ∧
      ((stop = none ∧ target ≤ last) ∨ stop = some (last + 1)) ∧
      covers (floor - 1) last pages ∧
      (∀ p ∈ pages, p.page.through - p.page.after ≤ limit) ∧
      passes.length ≤ last + 2 ∧ decoded passes + (passes.filterMap PassReply.trimmed).length ≤ last ∧
      (passes.flatMap PassReply.pages).length ≤ decoded passes ∧
      decoded passes ≤ (passes.flatMap PassReply.pages).length * limit ∧
      ∃ discarded, passes.flatMap PassReply.pages = discarded ++ pages ∧
        decoded passes = (discarded.flatMap Reply.reads).length + (last - (floor - 1)) := by
  obtain ⟨charges, run, count, served, bound, allBound, ⟨discarded, parts⟩, _, cost⟩ :=
    readRetained_bound loaded rfl (by simp)
  obtain ⟨lo, hi, finished, extension, work⟩ :=
    Log.Retained.drain_bound run (by omega) (by omega) (Nat.le_refl _)
  have cut : (stop = none ∧ target ≤ last) ∨ stop = some (last + 1) := by
    cases stop with
    | none => exact .inl ⟨rfl, (finished rfl).1⟩
    | some position => exact .inr (congrArg some (extension position rfl))
  simp only [Log.Retained.credit] at work
  obtain ⟨minPages, maxWork⟩ := reply_work _ allBound
  simp only [List.nil_append] at parts
  refine ⟨lo, hi, cut, served, bound, by omega, by omega, minPages, maxWork,
    discarded, parts, ?_⟩
  obtain ⟨_, positions, _, _⟩ := covered_range _ _ _ pages served bound
  have size := congrArg List.length positions
  simp only [List.length_map, List.length_range'] at size
  rw [decoded, parts, List.flatMap_append, List.length_append, size]

private theorem readPass_covers {limit bound top : Nat} (pages : List (Reply log)) :
    ∀ (prior last : Nat) (head : Option Nat), covers prior last pages →
      (∀ p ∈ pages, p.page.through - p.page.after ≤ limit) → last ≤ bound →
      (∀ p ∈ pages, p.view.head ≤ top) → (∀ h, head = some h → h ≤ top) → pages ≠ [] →
      ∃ seen, readPass limit bound prior head pages = some (last, some seen) ∧ last ≤ seen ∧ seen ≤ top := by
  induction pages with
  | nil => intro _ _ _ _ _ _ _ _ some; exact absurd rfl some
  | cons p rest ih =>
    intro prior last head cover bounded within heads capped _
    obtain ⟨rfl, tail⟩ := cover
    have cap := bounded p (by simp)
    have available : p.page.through ≤ p.view.head := p.page.available
    have reach := (covered_range _ _ limit rest tail
      (fun q mem => bounded q (List.mem_cons_of_mem _ mem))).1
    have capped' : Log.Page.observedHead head p.view.head ≤ top := by
      unfold Log.Page.observedHead
      refine Nat.max_le.mpr ⟨?_, heads p (by simp)⟩
      cases head with
      | none => exact Nat.zero_le _
      | some old => exact capped old rfl
    rw [readPass, ite_eq_left ⟨rfl, cap, by omega⟩]
    cases rest with
    | nil =>
      have same : p.page.through = last := tail
      subst same
      exact ⟨Log.Page.observedHead head p.view.head, rfl,
        Nat.le_trans available (Nat.le_max_right _ _), capped'⟩
    | cons q more =>
      exact ih _ _ _ tail (fun a mem => bounded a (List.mem_cons_of_mem _ mem)) within
        (fun a mem => heads a (List.mem_cons_of_mem _ mem))
        (fun h same => by cases same; exact capped') (by simp)

/-- What the production read proves is enough. `Reading` (Verus area `fold`, `journal_pages::any_answers`) ends with an
unbroken range from a floor at most one past the target through the target. Every such range at the head of the log is
the answer of some run of the retained reader, so `loaded` is not a separate assumption about production. -/
theorem loaded_of_covers {target limit floor : Nat} {pages : List (Reply log)}
    (positive : 0 < limit) (low : 1 ≤ floor) (serves : floor ≤ target + 1) (whole : log.length ≤ target)
    (cover : covers (floor - 1) target pages)
    (bounded : ∀ p ∈ pages, p.page.through - p.page.after ≤ limit) :
    ∃ passes, readRetained target limit 1 0 (.target target) [] passes = some (floor, target, pages, none) := by
  have heads : ∀ p ∈ pages, p.view.head ≤ target := fun p _ => Nat.le_trans p.prefixOf.length_le whole
  obtain ⟨finish, done⟩ : ∃ finish,
      readRetained target limit floor (floor - 1) (.target target) [] finish = some (floor, target, pages, none) := by
    cases pages with
    | nil =>
      have same : floor - 1 = target := cover
      have rest := (empty_pass_iff (log := log) target limit floor target .probe [] (some 0) 1 0 0).mpr
        ⟨positive, by omega, by omega, by omega, rfl, ⟨0, rfl, by omega⟩, by omega, by omega⟩
      refine ⟨[⟨[], some 0, .drained⟩, ⟨[], some 0, .empty 1 0 0⟩], ?_⟩
      rw [same, readRetained]
      simpa [PassReply.accepts, PassReply.extension, PassReply.trimmed, readPass, Log.Retained.advance] using rest
    | cons p tail =>
      have advances := p.progress
      have start : p.page.after = floor - 1 := cover.1
      have reach := (covered_range _ _ limit tail cover.2
        (fun q mem => bounded q (List.mem_cons_of_mem _ mem))).1
      obtain ⟨seen, read, atLeast, atMost⟩ := readPass_covers (bound := target) (p :: tail) _ _ none cover
        bounded (Nat.le_refl _) heads (by simp) (by simp)
      have exactly : seen = target := by omega
      rw [exactly] at read
      have step : Log.Retained.advance (.target target) (floor - 1 + 1) target (some target) (some 0) = .complete := by
        have order : floor - 1 + 1 ≤ target := by omega
        simp [Log.Retained.advance, Log.Retained.promise, order]
      refine ⟨[⟨p :: tail, some 0, .drained⟩], ?_⟩
      rw [readRetained]
      simp [PassReply.accepts, PassReply.extension, PassReply.trimmed, Log.Retained.promise, read, step]
  rcases Nat.eq_or_lt_of_le low with first | above
  · subst first
    exact ⟨finish, done⟩
  · have restart : Log.Retained.retry (.target target) 0 target floor none = some target :=
      Log.Retained.retry_iff.mpr ⟨target, rfl, by omega, serves, by simp⟩
    refine ⟨⟨[], some 0, .trimmed floor⟩ :: finish, ?_⟩
    rw [readRetained]
    simpa [PassReply.accepts, PassReply.extension, PassReply.trimmed, readPass, restart] using done

/-- From any retained floor, the read at the head of the log delivers each remaining record at its own position. -/
theorem retained_at_head (log : List E) {floor : Nat} (low : 1 ≤ floor) (serves : floor ≤ log.length + 1) :
    ∃ (pages : List (Reply log)) (passes : List (PassReply log)),
      readRetained log.length (log.length + 1) 1 0 (.target log.length) [] passes =
        some (floor, log.length, pages, none) ∧
      (pages.flatMap Reply.reads).map (fun r => (r.position, r.entry)) =
        ((log.drop (floor - 1)).zipIdx floor).map Prod.swap := by
  rcases Nat.eq_or_lt_of_le serves with done | due
  · obtain ⟨passes, loaded⟩ := loaded_of_covers (log := log) (target := log.length) (limit := log.length + 1)
      (pages := []) (by omega) low serves (Nat.le_refl _) (show floor - 1 = log.length by omega) (by simp)
    have none : log.drop (floor - 1) = [] := List.drop_eq_nil_of_le (by omega)
    exact ⟨[], passes, loaded, by simp [none]⟩
  · let view : Log.View E := ⟨log, floor - 1, by omega⟩
    let page : Reply log := ⟨view, ⟨floor - 1, log.length, Nat.le_refl _, by omega, Nat.le_refl _⟩,
      List.prefix_refl _, by change floor - 1 < log.length; omega⟩
    obtain ⟨passes, loaded⟩ := loaded_of_covers (log := log) (target := log.length) (limit := log.length + 1)
      (pages := [page]) (by omega) low serves (Nat.le_refl _) ⟨rfl, rfl⟩ (by
        intro p mem
        obtain rfl := List.mem_singleton.mp mem
        change log.length - (floor - 1) ≤ log.length + 1
        omega)
    have records : page.page.records = log.drop (floor - 1) := by
      change (log.drop (floor - 1)).take (log.length - (floor - 1)) = _
      exact List.take_of_length_le (by simp)
    have start : page.page.after + 1 = floor := by change floor - 1 + 1 = floor; omega
    refine ⟨[page], passes, loaded, ?_⟩
    simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil, Reply.reads, records, start, List.map_map]
    rfl

/-- A reported extension is always adjacent to the retained prefix.
It can hide required input or only unused lookahead. The same read
determines both clipping and whether a partial state can be resumed. -/
theorem retained_extent {target limit floor last : Nat} {pages : List (Reply log)} {stop : Option Nat}
    {passes : List (PassReply log)}
    (loaded : readRetained target limit 1 0 (.target target) [] passes = some (floor, last, pages, stop))
    (representable : last < 2 ^ 64) :
    let rows := pages.flatMap Reply.reads
    (target ≤ last ↔ ∀ position, stop = some position → target < position) ∧
      extent (floor - 1) target rows.length stop =
        (if target ≤ last then .complete (target - (floor - 1)) else .interrupted) ∧
      (last < target → stop = some (last + 1) ∧
        ∀ anchor, resumable last (last + 1) target anchor = true ↔ anchor.getD 0 ≤ last) := by
  intro rows
  obtain ⟨_, serves, endPoint, pagesCover, bounded, _⟩ := retained_range loaded
  obtain ⟨retained, positions, _, _⟩ := covered_range _ _ _ pages pagesCover bounded
  have size : rows.length = last - (floor - 1) := by
    simpa only [List.length_map, List.length_range'] using congrArg List.length positions
  have exactCut : floor - 1 + rows.length = last := by omega
  have available : floor - 1 ≤ target := by omega
  rcases endPoint with ⟨rfl, reached⟩ | rfl
  · simp [extent, exactCut, available, representable, reached, Nat.not_lt.mpr reached]
  · refine ⟨by simp [Nat.lt_succ_iff], ?_, ?_⟩
    · simp [extent, exactCut, available, representable, Nat.lt_succ_iff]
    · intro before
      refine ⟨rfl, fun anchor => ?_⟩
      simp [resumable, show last + 1 ≤ target by omega]

/-- Even the discarded attempts decode each position at most once.
Different quorums may supply the replies. Across a writer handoff the
same positions still name the same entries in every extending history. -/
theorem decoded_once {target limit floor last : Nat} {pages : List (Reply log)} {stop : Option Nat}
    {passes : List (PassReply log)} {future : List E} (extendsLog : log <+: future)
    (loaded : readRetained target limit 1 0 (.target target) [] passes = some (floor, last, pages, stop)) :
    let rows := (passes.flatMap PassReply.pages).flatMap Reply.reads
    let positions := rows.map Read.position
    List.Sublist positions (List.range' 1 last) ∧ positions.Pairwise (· < ·) ∧
      positions.map (fun p => future[p - 1]?) = rows.map (fun r => some r.entry) := by
  intro rows positions
  obtain ⟨_, _, _, _, _, _, _, order, _⟩ := readRetained_bound loaded rfl (by simp)
  refine ⟨order, List.Pairwise.sublist order (List.pairwise_lt_range' 1), ?_⟩
  unfold positions
  rw [List.map_map]
  apply List.map_congr_left
  intro r mem
  obtain ⟨p, _, read⟩ := List.mem_flatMap.mp mem
  have point := (p.backed r read).exact.2.2.2
  obtain ⟨suffix, same⟩ := extendsLog
  change future[r.position - 1]? = some r.entry
  rw [← same, List.getElem?_append_left (List.getElem?_eq_some_iff.mp point).1, point]

/-- Observable responses of the retained reader. Empty target passes
issue no request. Count a terminal extension separately even when a
local decoder found it in the last nonempty response. -/
inductive Response (log : List E) where
  | page (p : Reply log)
  | trimmed (floor : Nat)
  | probeEnd (floor head servingBase : Nat)
  | extension (position : Nat)

def responses : List (PassReply log) → List (Response log)
  | [] => []
  | b :: rest =>
    b.pages.map Response.page ++
      match b.stop with
      | .trimmed floor => Response.trimmed floor :: responses rest
      | .drained => responses rest
      | .empty floor head servingBase => [.probeEnd floor head servingBase]
      | .extension position => [.extension position]

private theorem response_count (passes : List (PassReply log)) :
    (responses passes).length ≤ (passes.flatMap PassReply.pages).length +
      (passes.filterMap PassReply.trimmed).length + 1 := by
  induction passes with
  | nil => simp [responses]
  | cons b rest ih =>
    cases stop : b.stop <;>
      simp only [responses, PassReply.trimmed, stop, List.length_append, List.length_map,
        List.length_cons, List.length_nil, List.flatMap_cons, List.filterMap_cons] <;> omega

private theorem count_losses (attempts : List (Option (Response log))) :
    attempts.length = (attempts.filterMap id).length + (attempts.filter Option.isNone).length := by
  induction attempts with
  | nil => rfl
  | cons result rest ih => cases result <;> simp [ih] <;> omega

/-- In a transport that retries a lost reply without advancing the
reader, `none` counts one lost attempt. Each visible response spends a
distinct position or is the terminal empty probe or extension. A bound
on visible work alone can never bound the number of attempts. -/
theorem work_under_loss {target limit floor last : Nat} {pages : List (Reply log)} {stop : Option Nat}
    {passes : List (PassReply log)} (attempts : List (Option (Response log)))
    (visible : attempts.filterMap id = responses passes)
    (loaded : readRetained target limit 1 0 (.target target) [] passes = some (floor, last, pages, stop)) :
    let lost := (attempts.filter Option.isNone).length
    attempts.length = (responses passes).length + lost ∧
      (responses passes).length ≤ last + 1 ∧ attempts.length ≤ last + 1 + lost ∧
      ∀ budget, ∃ more : List (Option (Response log)),
        more.filterMap id = responses passes ∧ budget < more.length := by
  intro lost
  have total := count_losses attempts
  rw [visible] at total
  obtain ⟨_, _, _, _, _, _, work, paid, _⟩ := retained_range loaded
  have cost := response_count passes
  refine ⟨total, by omega, by unfold lost; omega, ?_⟩
  intro budget
  refine ⟨List.replicate (budget + 1) none ++ attempts, ?_, ?_⟩
  · simp [visible]
  · rw [List.length_append, List.length_replicate]
    omega

private theorem prepend_trims {target : Nat} {last : Reply log} {finish : List (PassReply log)} {stop : Option Nat}
    (done : readRetained target 1 (target + 1) target (.target target) [] finish =
        some (target + 1, target + 1, [last], stop))
    (prior remaining : Nat) (room : prior + remaining = target) :
    ∃ passes, readRetained target 1 (prior + 1) prior (.target target) [] passes =
        some (target + 1, target + 1, [last], stop) ∧
      passes.length = remaining + finish.length ∧
      (responses passes).length = remaining + (responses finish).length ∧
      (passes.filterMap PassReply.trimmed).length =
        remaining + (finish.filterMap PassReply.trimmed).length ∧
      decoded passes = decoded finish := by
  induction remaining generalizing prior with
  | zero =>
    have same : prior = target := by omega
    subst prior
    exact ⟨finish, done, by simp, by simp, by simp, rfl⟩
  | succ n ih =>
    obtain ⟨steps, run, count, served, trims, frames⟩ := ih (prior + 1) (by omega)
    let b : PassReply log := ⟨[], some (target + 2), .trimmed (prior + 2)⟩
    have restart : Log.Retained.retry (.target target) prior target (prior + 2) none =
        some target := Log.Retained.retry_iff.mpr ⟨target, rfl, by omega, by omega, by simp⟩
    refine ⟨b :: steps, ?_, by rw [List.length_cons]; omega, ?_, ?_, ?_⟩
    · simpa only [readRetained, PassReply.accepts, PassReply.extension, PassReply.trimmed, ↓reduceIte, readPass,
        b, restart, show prior + 2 - 1 = prior + 1 by omega] using run
    · simp [responses, b, served, Nat.succ_add]
    · simp [b, show b.trimmed = some (prior + 2) by rfl, trims, Nat.succ_add]
    · simpa [decoded, b] using frames

/-- Every nonzero final cut attains all three bounds in the same run.
Trim one position per attempt, probe a sealed segment for the last
publication and end at an empty active segment or the first unsupported
position of an arbitrary suffix. The single delivered record can name
the checkpoint of the entire requested prefix. -/
theorem retained_sharp (priorLog : List E) (beacon : E) (losses : Nat) (hidden : List E) :
    let target := priorLog.length
    let history := (priorLog ++ [beacon]) ++ hidden
    let stop := if hidden.isEmpty then none else some (target + 2)
    ∃ (passes : List (PassReply history)) (last : Reply history)
      (attempts : List (Option (Response history))),
      readRetained target 1 1 0 (.target target) [] passes =
        some (target + 1, target + 1, [last], stop) ∧
      last.reads = [⟨target + 1, target + 1, target + 1, beacon⟩] ∧
      decoded passes + (passes.filterMap PassReply.trimmed).length = target + 1 ∧
      passes.length = (target + 1) + 2 ∧
      attempts.filterMap id = responses passes ∧
      (attempts.filter Option.isNone).length = losses ∧
      attempts.length = (target + 1) + 1 + losses := by
  intro target history stop
  let view : Log.View E := ⟨priorLog ++ [beacon], target, by simp [target]⟩
  have seen : view.head = target + 1 := by simp [Log.View.head, view, target]
  let last : Reply history := ⟨view, ⟨target, target + 1, Nat.le_refl _, by omega, by omega⟩,
    ⟨hidden, rfl⟩, Nat.lt_succ_self _⟩
  let empty : PassReply history := ⟨[], some (target + 2), .drained⟩
  let one : PassReply history := ⟨[last], some (target + 2), .drained⟩
  let final : PassReply history := ⟨[], some (target + 2),
    if hidden.isEmpty then .empty (target + 1) (target + 1) (target + 2) else .extension (target + 2)⟩
  let finish := [empty, one, final]
  have record : last.reads = [⟨target + 1, target + 1, target + 1, beacon⟩] := by
    simp [last, Reply.reads, Log.Page.records, view, target, Log.View.head]
  have done : readRetained target 1 (target + 1) target (.target target) [] finish =
      some (target + 1, target + 1, [last], stop) := by
    have read : readPass 1 (target + 1) target none [last] =
        some (target + 1, some (target + 1)) := by
      simp [readPass, last, Log.Page.observedHead, seen]
    cases endOfLog : hidden.isEmpty <;>
      simp [finish, empty, one, final, stop, endOfLog, readRetained, PassReply.accepts,
        PassReply.extension, PassReply.trimmed, active_probe_iff, read, readPass.eq_1,
        Log.Retained.advance, Log.Retained.promise, Log.Retained.span]
  obtain ⟨passes, loaded, count, served, trims, frames⟩ := prepend_trims done 0 target (by simp)
  have lengths : finish.length = 3 ∧ (responses finish).length = 2 ∧
      (finish.filterMap PassReply.trimmed).length = 0 := by
    cases endOfLog : hidden.isEmpty <;>
      simp [finish, empty, one, final, endOfLog, responses, PassReply.trimmed]
  have size : decoded finish = 1 := by simp [decoded, finish, empty, one, final, record]
  let attempts := List.replicate losses none ++ (responses passes).map some
  have visible : attempts.filterMap id = responses passes := by simp [attempts]
  have issued : attempts.length = losses + (responses passes).length := by simp [attempts]
  have total := count_losses attempts
  rw [visible] at total
  exact ⟨passes, last, attempts, loaded, record, by omega, by omega, visible, by omega, by omega⟩

/-- The first page carries evidence through position four. A trim at
the second position discards its record but keeps that obligation.
Restarting to the original target of three alone cannot complete. -/
theorem trimmed_restart :
    let history := [1, 2, 3, 4]
    let early : Reply history :=
      ⟨⟨history, 0, by decide⟩, ⟨0, 1, by decide, by decide, by decide⟩, List.prefix_refl _, by decide⟩
    let fresh : Reply history :=
      ⟨⟨history, 2, by decide⟩, ⟨2, 4, by decide, by decide, by decide⟩, List.prefix_refl _, by decide⟩
    let short : Reply history :=
      ⟨⟨history, 2, by decide⟩, ⟨2, 3, by decide, by decide, by decide⟩, List.prefix_refl _, by decide⟩
    let attempt : PassReply history := ⟨[early], some 1, .trimmed 3⟩
    let passes := [attempt, ⟨[fresh], some 3, .drained⟩]
    readRetained 3 2 1 0 (.target 3) [] passes = some (3, 4, [fresh], none) ∧
      decoded passes = 3 ∧ readRetained 3 2 1 0 (.target 3) []
        [attempt, ⟨[short], some 3, .drained⟩] = none ∧
      Log.Retained.retry (.target 3) 1 3 2 (some 4) = none := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- The first pass captured six before a trim. The replacement supplies
three then reports an unsupported fourth record. A read at three can
finish, a read at four must interrupt, and no skipped position can
authorize either outcome. -/
theorem extension_boundary :
    let history := [1, 2, 3, 4, 5, 6]
    let early : Reply history :=
      ⟨⟨history, 0, by decide⟩, ⟨0, 1, by decide, by decide, by decide⟩, List.prefix_refl _, by decide⟩
    let fresh : Reply history :=
      ⟨⟨history, 2, by decide⟩, ⟨2, 3, by decide, by decide, by decide⟩, List.prefix_refl _, by decide⟩
    let read := fun (target position : Nat) => readRetained target 1 1 0 (.target target) []
      [⟨[early], some 1, .trimmed 3⟩, ⟨[fresh], some 3, .extension position⟩]
    read 3 4 = some (3, 3, [fresh], some 4) ∧ extent 2 3 1 (some 4) = .complete 1 ∧
      read 4 4 = some (3, 3, [fresh], some 4) ∧ extent 2 4 1 (some 4) = .interrupted ∧
      resumable 3 4 4 (some 3) = true ∧ resumable 3 4 4 (some 4) = false ∧
      read 3 3 = none ∧ read 3 5 = none := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem covered_restore {M R : Type} (F : Fold E M) (answer : Nat → E → Option R)
    (r : Reader M) (epoch target limit : Nat) (pages : List (Reply log))
    (holds : Holds F log r) (fresh : r.epoch ≤ epoch) (due : r.applied < target)
    (covered : covers r.applied target pages)
    (bounded : ∀ p ∈ pages, p.page.through - p.page.after ≤ limit) :
    ∃ out, scan target (r.applied + 1) (pages.flatMap Reply.reads) = .ok out ∧
      pages.length ≤ out.length ∧ out.length = target - r.applied ∧ out.length ≤ pages.length * limit ∧
      (replay F r (out.map (deliver epoch))).applied = target ∧
      Holds F log (replay F r (out.map (deliver epoch))) ∧
      (replay F r (out.map (deliver epoch))).summary = F.run (log.take target) ∧
      receipts answer out = (inOrder log epoch (r.applied + 1) (target - r.applied)).filterMap
        (fun d => answer d.position d.entry) := by
  let reads := pages.flatMap Reply.reads
  have backed : ∀ a ∈ reads, Backed log a := by
    intro a mem
    obtain ⟨p, _, found⟩ := List.mem_flatMap.mp mem
    exact p.backed a found
  have auth : Authentic log reads := fun a mem => (backed a mem).exact.2.2.2
  obtain ⟨_, positions, least, most⟩ := covered_range _ _ _ pages covered bounded
  have size : reads.length = target - r.applied := by
    simpa only [List.length_map, List.length_range'] using congrArg List.length positions
  let out := reads.map (fun x => (x.position, x.entry))
  have scanned : scan target (r.applied + 1) reads = .ok out := by
    apply (scan_range log target reads _ _ due
      (fun a mem => backed a (List.mem_of_mem_take mem))).mpr
    rw [Nat.add_sub_add_right, ← size, List.take_length, size]
    exact ⟨positions, rfl⟩
  have work : out.length = target - r.applied := by simp only [out, List.length_map, size]
  obtain ⟨reached, held, summary⟩ := restored F log r epoch target reads out holds fresh auth scanned
  refine ⟨out, scanned, by omega, work, by omega, reached, held, summary, ?_⟩
  rw [receipts_preserved answer log epoch target _ reads out auth scanned, Nat.add_sub_add_right]

/-- Warm replay, including an empty suffix at the applied cut. A retained
anchor is compared once and contributes neither an application nor a
receipt. The resource bound counts suffix replies only. -/
theorem warm_restore {M R : Type} (F : Fold E M) (answer : Nat → E → Option R)
    (r : Reader M) (epoch target limit : Nat) (pages : List (Reply log)) (agrees : E → Bool)
    (holds : Holds F log r) (fresh : r.epoch ≤ epoch)
    (covered : covers r.applied target pages)
    (bounded : ∀ p ∈ pages, p.page.through - p.page.after ≤ limit) :
    ∃ out, warm r.applied target false agrees (pages.flatMap Reply.reads) = .ok out ∧
      (∀ a : Read E, admitsPagePosition a.floor a.head target r.applied a.position = true →
        warm r.applied target true agrees (a :: pages.flatMap Reply.reads) =
          if agrees a.entry then .ok out else .error .regressed) ∧
      pages.length ≤ out.length ∧ out.length = target - r.applied ∧ out.length ≤ pages.length * limit ∧
      (replay F r (out.map (deliver epoch))).applied = target ∧
      Holds F log (replay F r (out.map (deliver epoch))) ∧
      (replay F r (out.map (deliver epoch))).summary = F.run (log.take target) ∧
      receipts answer out = (inOrder log epoch (r.applied + 1) (target - r.applied)).filterMap
        (fun d => answer d.position d.entry) := by
  have anchor (out : List (Nat × E))
      (read : warm r.applied target false agrees (pages.flatMap Reply.reads) = .ok out)
      (a : Read E) (adm : admitsPagePosition a.floor a.head target r.applied a.position = true) :
      warm r.applied target true agrees (a :: pages.flatMap Reply.reads) =
        if agrees a.entry then .ok out else .error .regressed := by
    rw [warm_anchor _ _ _ a _ adm, read]
  obtain ⟨within, _, least, _⟩ := covered_range _ _ _ pages covered bounded
  rcases Nat.eq_or_lt_of_le within with same | due
  · subst target
    have read : warm r.applied r.applied false agrees (pages.flatMap Reply.reads) = .ok [] := by
      simp [warm, resume]
    rw [Nat.sub_self] at least ⊢
    exact ⟨[], read, anchor [] read, least, rfl, Nat.zero_le _, rfl, holds, holds.2, rfl⟩
  · obtain ⟨out, scanOk, rest⟩ := covered_restore F answer r epoch target limit pages holds fresh due covered bounded
    have read : warm r.applied target false agrees (pages.flatMap Reply.reads) = .ok out := by
      simpa only [warm, resume, Nat.not_lt_of_ge within, Bool.false_eq_true, Nat.ne_of_gt due, ↓reduceIte]
        using scanOk
    exact ⟨out, read, anchor out read, rest⟩

/-! ## A tail with controls and customer decisions -/

/-- Controls and customer decisions as they occupy ordinals of one stream. -/
inductive Item where
  | settle
  | own
  | debit (amount : Nat)
  | decline (requested available : Nat)
  | publish
  deriving DecidableEq, Repr

/-- A accepted, B declined, the pending control settled at 3, then Own,
C accepted, D declined and a publication. -/
def history : List Item :=
  [.debit 7, .decline 6 3, .settle, .own, .debit 2, .decline 2 1, .publish]

/-- The receipt at an ordinal: accepted or declined, nothing for a control. -/
def outcome : Nat → Item → Option (Nat × Bool)
  | n, .debit _ => some (n, true)
  | n, .decline _ _ => some (n, false)
  | _, _ => none

/-- The first quorum sees position 7. The second sees only through 6,
after reclamation has removed positions 4 and 5 from its read window. -/
def replies : List (Reply history) :=
  [⟨⟨history, 2, by decide⟩, ⟨3, 5, by decide, by decide, by decide⟩,
      List.prefix_refl _, by decide⟩,
   ⟨⟨history.take 6, 5, by decide⟩, ⟨5, 6, by decide, by decide, by decide⟩,
      List.take_prefix _ _, by decide⟩,
   ⟨⟨history, 6, by decide⟩, ⟨6, 7, by decide, by decide, by decide⟩,
      List.prefix_refl _, by decide⟩]

def pages : List (Read Item) := replies.flatMap Reply.reads

theorem pages_authentic : Authentic history pages := by
  intro r member
  obtain ⟨p, _, found⟩ := List.mem_flatMap.mp member
  exact (p.backed r found).exact.2.2.2

theorem replies_cover : covers 3 7 replies ∧ pages.length = 4 ∧ replies.length = 3 := by
  exact ⟨⟨rfl, rfl, rfl, rfl⟩, rfl, rfl⟩

theorem restoredTail :
    scan 7 4 pages = .ok [(4, .own), (5, .debit 2), (6, .decline 2 1), (7, Item.publish)] ∧
      receipts outcome [(4, .own), (5, .debit 2), (6, .decline 2 1), (7, Item.publish)] =
        [(5, true), (6, false)] ∧
      Cover.admitsCheckpoint (3 - 1) 3 = true := by
  refine ⟨rfl, rfl, rfl⟩

/-- Restoring the checkpoint at 3 with this tail is the fold of all seven ordinals. -/
theorem exact_restores {M : Type} (F : Fold Item M) (r : Reader M) (epoch : Nat)
    (holds : Holds F history r) (at3 : r.applied = 3) (fresh : r.epoch ≤ epoch) :
    (replay F r (([(4, .own), (5, .debit 2), (6, .decline 2 1), (7, .publish)] : List (Nat × Item)).map
      (deliver epoch))).summary = F.run history := by
  have scanned : scan 7 (r.applied + 1) pages =
      .ok [(4, .own), (5, .debit 2), (6, .decline 2 1), (7, Item.publish)] := by
    rw [at3]
    exact restoredTail.1
  have := (restored F history r epoch 7 pages _ holds fresh pages_authentic scanned).2.2
  rw [this] <;> rfl

/-- A target at the checkpoint has no tail to accept: replay reads nothing there. -/
theorem at_checkpoint (target : Nat) (reads : List (Read E)) (out : List (Nat × E)) :
    scan target (target + 1) reads ≠ .ok out := by
  intro scanned
  have := (scan_positions target reads (target + 1) out scanned).2.1
  omega

theorem exhausted_checkpoint :
    let last := 2 ^ 64 - 1
    warm (E := Item) last last false (fun _ => false) [] = .ok [] ∧
    warm last last true (fun _ => false) [⟨last, last, last, Item.publish⟩] = .error .regressed ∧
    warm last last true (fun _ => true) [⟨last, last, last, Item.publish⟩] = .ok [] ∧
    warm (E := Item) last (last - 1) true (fun _ => true) [] = .error .regressed := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- At the same requested position a malformed page takes precedence over
both trim and ordinal comparison. The actual first retained slot still trims. -/
theorem malformed_precedes_trim :
    scan (E := Item) 7 4 [⟨5, 3, 5, .debit 2⟩] = .error .torn ∧
    scan (E := Item) 7 4 [⟨5, 4, 5, .debit 2⟩] = .error .trimmed ∧
    scan (E := Item) 7 4 [⟨4, 2, 3, .settle⟩] = .error .torn ∧
    scan (E := Item) 7 4 [⟨4, 3, 3, .settle⟩] = .error .regressed := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Separating histories over the same checkpoint and target. -/
theorem separating :
    -- position 6 is missing
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩, ⟨3, 7, 7, .publish⟩] = .error .gap ∧
    -- the second page presents 7 above its own commit evidence 6
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩, ⟨3, 6, 6, .decline 2 1⟩,
      ⟨3, 6, 7, .publish⟩] = .error .torn ∧
    -- the second page repeats 5
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩, ⟨3, 7, 5, .debit 2⟩] = .error .regressed ∧
    -- the floor overtook the scan before 6
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩, ⟨7, 7, 7, .publish⟩] = .error .trimmed ∧
    -- the reads end below the target
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩] = .error .gap ∧
    -- a floor above the checkpoint's successor is refused at the first record
    scan (E := Item) 7 4 [⟨5, 7, 5, .debit 2⟩] = .error .trimmed ∧
      Cover.admitsCheckpoint (5 - 1) 3 = false := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

end RTDB.Recovery.Tail
