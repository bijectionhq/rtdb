import Std

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log

/-- The complete logical history still names positions below the physical trim floor. -/
structure View (Slot : Type) where
  history : List Slot
  floor : Nat
  floor_le_head : floor ≤ history.length

def View.head {Slot : Type} (view : View Slot) : Nat := view.history.length

def View.Grows {Slot : Type} (first last : View Slot) : Prop :=
  first.history <+: last.history ∧ first.floor ≤ last.floor

structure Page {Slot : Type} (view : View Slot) where
  after : Nat
  through : Nat
  retained : view.floor ≤ after
  ordered : after ≤ through
  available : through ≤ view.head

def Page.records {Slot : Type} {view : View Slot} (page : Page view) : List Slot :=
  (view.history.drop page.after).take (page.through - page.after)

theorem page_length {Slot : Type} {view : View Slot} (page : Page view) :
    page.records.length = page.through - page.after := by
  have available := page.available
  unfold View.head at available
  simp only [Page.records, List.length_take, List.length_drop]
  omega

theorem page_stable {Slot : Type} {first last : View Slot}
    (growth : first.Grows last) (page : Page first) :
    (last.history.drop page.after).take (page.through - page.after) = page.records := by
  obtain ⟨suffix, same⟩ := growth.1
  have within := page.available
  unfold View.head at within
  rw [← same, List.drop_append_of_le_length (Nat.le_trans page.ordered within),
    List.take_append_of_le_length]
  · rfl
  · rw [List.length_drop]
    omega

namespace Page

variable {Slot : Type} {first last : View Slot} {p : Nat}

inductive Start where
  | read
  | probeEnd
  | trimmed
  | gap
  | corrupted
  deriving DecidableEq, Repr

/-- The native floor is the first retained position. A page may carry no
records even though a previous quorum evidenced the next position. -/
def start (floor head expected : Nat) (probe empty : Bool) : Start :=
  if floor = 0 ∨ head < floor - 1 then .corrupted
  else if expected < floor then .trimmed
  else if empty then
    if probe ∧ head < expected then .probeEnd else .gap
  else .read

theorem probe_end_iff (floor head expected : Nat) (probe empty : Bool) :
    start floor head expected probe empty = .probeEnd ↔
      0 < floor ∧ floor - 1 ≤ head ∧ floor ≤ expected ∧
      empty = true ∧ probe = true ∧ head < expected := by
  cases empty <;> cases probe <;> simp [start] <;>
    split <;> (try split) <;> (try split) <;> simp_all <;> omega

theorem promised_empty (floor head expected : Nat) (positive : 0 < floor)
    (wellFormed : floor - 1 ≤ head) (retained : floor ≤ expected) :
    start floor head expected false true = .gap := by
  simp [start, Nat.ne_of_gt positive, Nat.not_lt.mpr wellFormed, Nat.not_lt.mpr retained]

theorem start_read (page : Page first) (nonempty : page.after < page.through) (probe : Bool) :
    start (first.floor + 1) first.head (page.after + 1) probe page.records.isEmpty = .read := by
  have available := page.available
  have retained := page.retained
  have populated : page.records.isEmpty = false := by
    rw [List.isEmpty_eq_false_iff]
    intro empty
    have size := page_length page
    rw [empty, List.length_nil] at size
    omega
  simp [start, populated, Nat.not_lt.mpr (show first.floor ≤ first.head by omega),
    Nat.not_lt.mpr retained]

def observedHead (previous : Option Nat) (head : Nat) : Nat :=
  max (previous.getD 0) head

/-- The scan carries one actual observation. In particular its evidence
need never be assembled from replies to different polls. -/
theorem observed_witness (heads : List Nat) (prior : Option Nat) (evidence : Nat → Prop)
    (initial : evidence (prior.getD 0)) (each : ∀ h ∈ heads, evidence h) :
    evidence ((heads.foldl (fun saved h => some (observedHead saved h)) prior).getD 0) := by
  induction heads generalizing prior with
  | nil => exact initial
  | cons h heads ih =>
    rw [List.foldl_cons]
    apply ih
    · change evidence (max (prior.getD 0) h)
      rcases Nat.le_total (prior.getD 0) h with le | le
      · rw [Nat.max_eq_right le]
        exact each h List.mem_cons_self
      · rw [Nat.max_eq_left le]
        exact initial
    · exact fun k member => each k (List.mem_cons_of_mem _ member)

/-- The last quorum may report a lower committed head. The carried promise
is the least bound of all pages that supplied a record in this scan. -/
theorem observed_bound (heads : List Nat) (prior : Option Nat) (bound : Nat) :
    (heads.foldl (fun saved h => some (observedHead saved h)) prior).getD 0 ≤ bound ↔
      prior.getD 0 ≤ bound ∧ ∀ h ∈ heads, h ≤ bound := by
  induction heads generalizing prior with
  | nil => simp
  | cons h heads ih =>
    rw [List.foldl_cons, ih]
    simp [observedHead, Nat.max_le, and_assoc]

theorem lower_evidence_cannot_erase_a_promise :
    start 1 4 5 true true = .probeEnd ∧ start 1 4 5 false true = .gap ∧
      observedHead (some 6) 4 = 6 := by decide

theorem at_position (page : Page first) (lo : page.after < p) (hi : p ≤ page.through) :
    page.records[p - page.after - 1]? = first.history[p - 1]? := by
  unfold records
  have index : p - page.after - 1 < page.through - page.after := by omega
  rw [List.getElem?_take_of_lt index, List.getElem?_drop,
    show page.after + (p - page.after - 1) = p - 1 by omega]

/-- Logical restriction remains available even when the new floor excludes a read. -/
theorem shared_prefix (growth : first.Grows last) (bound : p ≤ first.head) :
    first.history.take p = last.history.take p := by
  obtain ⟨suffix, same⟩ := growth.1
  unfold View.head at bound
  rw [← same, List.take_append_of_le_length bound]

/-- Only agreement through the occurrence is needed. The two tails may diverge. -/
theorem overlap_of_prefix (a : Page first) (b : Page last)
    (alo : a.after < p) (ahi : p ≤ a.through) (blo : b.after < p) (bhi : p ≤ b.through)
    (same : first.history.take p = last.history.take p) :
    a.records[p - a.after - 1]? = b.records[p - b.after - 1]? := by
  rw [a.at_position alo ahi, b.at_position blo bhi]
  have lt : p - 1 < p := by omega
  simpa only [List.getElem?_take_of_lt lt] using
    congrArg (fun xs : List Slot => xs[p - 1]?) same

theorem overlap (growth : first.Grows last) (a : Page first) (b : Page last)
    (alo : a.after < p) (ahi : p ≤ a.through) (blo : b.after < p) (bhi : p ≤ b.through) :
    a.records[p - a.after - 1]? = b.records[p - b.after - 1]? :=
  a.overlap_of_prefix b alo ahi blo bhi (shared_prefix growth (Nat.le_trans ahi a.available))

end Page

namespace Retained

inductive Pass where
  | target (through : Nat)
  | probe
  | head (through : Nat)
  deriving DecidableEq, Repr

inductive Span where
  | through (last : Nat)
  | probe
  deriving DecidableEq, Repr

inductive Continuation where
  | complete
  | gap
  | next (pass : Pass)
  deriving DecidableEq, Repr

/-- Every closed segment owes its sealed prefix. Only an identified active
segment can turn a request into an optional read. -/
def span (pass : Pass) (start : Nat) (newest : Option Nat) : Span :=
  match pass with
  | .target n | .head n => .through n
  | .probe =>
    match newest with
    | some base => if base ≤ start then .probe else .through start
    | none => .through start

/-- A probe inherits the previous pass's end. It owes no record in
advance at the next position, although a seal can still require one. -/
def promise (pass : Pass) (prior : Nat) : Nat :=
  match pass with
  | .target n | .head n => n
  | .probe => prior

def advance (pass : Pass) (start last : Nat) (head newest : Option Nat) : Continuation :=
  match head with
  | none =>
    if last + 1 = start then
      match pass with
      | .target n => if last = n then .next .probe else .gap
      | .head _ => .gap
      | .probe => if span pass start newest = .probe then .complete else .gap
    else .gap
  | some seen =>
    if 0 < start ∧ start ≤ last ∧ last = promise pass start ∧ last ≤ seen then
      if pass ≠ .head last ∧ last < seen then .next (.head seen)
      else if last < newest.getD 0 then .next .probe
      else .complete
    else .gap

/-- A trim must pass the first unread position of the actual partial
read. Only a target pass can encounter such a trim and still recover
the requested cut. The replacement keeps every earlier obligation. -/
def retry (pass : Pass) (last target trimmed : Nat) (head : Option Nat) : Option Nat :=
  if last + 1 < trimmed ∧ trimmed ≤ target + 1 then
    match pass with
    | .target promised => some (max promised (head.getD 0))
    | _ => none
  else none

theorem retry_iff {pass : Pass} {last target trimmed required : Nat} {head : Option Nat} :
    retry pass last target trimmed head = some required ↔
      ∃ promised, pass = .target promised ∧ last + 1 < trimmed ∧ trimmed ≤ target + 1 ∧
        max promised (head.getD 0) = required := by
  cases pass <;> unfold retry <;> split <;> simp_all <;> omega

/-- A completed head pass discharges its captured bound. It never follows
a moving tip. An interrupted read carries its evidence into the retry. -/
def capture (pass : Pass) (head : Option Nat) : Nat :=
  match pass with
  | .head _ => 0
  | _ => head.getD 0

/-- Every attempt can require a terminal probe. A target at the floor
predecessor can also need an initial pass with no records. -/
def credit : Pass → Nat
  | .target _ => 2
  | _ => 1

theorem span_probe (pass : Pass) (start : Nat) (base : Option Nat) :
    span pass start base = .probe ↔ pass = .probe ∧ ∃ n, base = some n ∧ n ≤ start := by
  cases pass <;> cases base <;> simp [span] <;> split <;> simp_all

theorem covers (pass : Pass) (prior last : Nat) (head newest : Option Nat)
    (accepted : advance pass (prior + 1) last head newest ≠ .gap) :
    prior ≤ last ∧ promise pass prior ≤ last ∧
      match advance pass (prior + 1) last head newest with
      | .complete => capture pass head ≤ last ∧ newest.getD 0 ≤ last + 1
      | .next p => last ≤ promise p last ∧ capture pass head ≤ promise p last ∧ credit p = 1 ∧
          (prior < last ∨ credit p < credit pass)
      | .gap => False := by
  cases head with
  | none =>
    cases pass <;> cases newest <;>
      simp [advance, promise, span, credit, capture] at accepted ⊢ <;>
      obtain ⟨rfl, h⟩ := accepted <;> simp [h] <;> omega
  | some seen =>
    have reached : 0 < prior + 1 ∧ prior + 1 ≤ last ∧ last = promise pass (prior + 1) ∧ last ≤ seen := by
      apply Classical.byContradiction
      intro miss
      simp only [advance, ite_eq_right miss, ne_eq, not_true_eq_false] at accepted
    simp only [advance, ite_eq_left reached]
    have priorBound : promise pass prior ≤ last := by
      cases pass <;> simp [promise] at * <;> omega
    refine ⟨by omega, priorBound, ?_⟩
    by_cases beyond : pass ≠ .head last ∧ last < seen
    · rw [ite_eq_left beyond]
      cases pass <;> simp [capture, promise, credit] <;> omega
    · have covered : capture pass (some seen) ≤ last := by
        cases pass <;> simp [capture] at * <;> omega
      rw [ite_eq_right beyond]
      by_cases sealed : last < newest.getD 0 <;> simp [sealed, promise, covered, credit] <;> omega

/-- Each pass contributes one entry to the charge list, including
discarded attempts. An unsupported position can stop a pass at its
first unread record without discharging the remaining obligations. -/
inductive Drain (target : Nat) : Nat → Nat → Pass → Nat → Nat → List Nat → Option Nat → Prop where
  | complete {floor prior pass last head newest}
      (done : advance pass (prior + 1) last head newest = .complete) :
      Drain target floor prior pass floor last [capture pass head] none
  | extension {floor prior pass last head}
      (read : prior ≤ last) (requested : last < promise pass (prior + 1)) :
      Drain target floor prior pass floor last [capture pass head] (some (last + 1))
  | more {floor prior pass last head newest next finalFloor finalCut charges stop}
      (step : advance pass (prior + 1) last head newest = .next next)
      (suffix : Drain target floor last next finalFloor finalCut charges stop) :
      Drain target floor prior pass finalFloor finalCut (capture pass head :: charges) stop
  | trim {floor prior pass last trimmed head required finalFloor finalCut charges stop}
      (read : prior ≤ last)
      (restart : retry pass last target trimmed head = some required)
      (suffix : Drain target trimmed (trimmed - 1) (.target required) finalFloor finalCut charges stop) :
      Drain target floor prior pass finalFloor finalCut (head.getD 0 :: charges) stop

theorem credit_positive (pass : Pass) : 0 < credit pass := by cases pass <;> simp [credit]

/-- Each continuing nonempty pass pays for itself with a new position.
A trim pays for its pass by skipping at least the first unread position.
Only the final empty target and active probe can cost extra passes. -/
theorem drain_bound {target floor prior finalFloor finalCut : Nat} {pass : Pass} {charges : List Nat}
    {stop : Option Nat} (run : Drain target floor prior pass finalFloor finalCut charges stop)
    (inside : floor ≤ prior + 1) (serves : floor ≤ target + 1) (held : target ≤ promise pass prior) :
    floor ≤ finalFloor ∧ finalFloor ≤ target + 1 ∧
    (stop = none → promise pass prior ≤ finalCut ∧ ∀ n ∈ charges, n ≤ finalCut) ∧
    (∀ atPos, stop = some atPos → atPos = finalCut + 1) ∧
    charges.length + prior ≤ finalCut + credit pass := by
  induction run with
  | @complete floor prior pass last head newest done =>
    have h := covers pass prior last head newest (by rw [done]; decide)
    rw [done] at h
    have := credit_positive pass
    simp only [List.mem_singleton, List.length_singleton]
    exact ⟨Nat.le_refl _, serves, fun _ => ⟨h.2.1, fun _ e => e ▸ h.2.2.1⟩, by simp, by omega⟩
  | @extension floor prior pass last head read requested =>
    have := credit_positive pass
    exact ⟨Nat.le_refl _, serves, by simp, by simp [eq_comm], by simp only [List.length_singleton]; omega⟩
  | @more floor prior pass last head newest next finalFloor finalCut charges stop step _ ih =>
    have h := covers pass prior last head newest (by simp [step])
    rw [step] at h
    obtain ⟨progress, priorBound, nextBound, headBound, cost, paid⟩ := h
    obtain ⟨lo, hi, finished, extension, length⟩ := ih (by omega) serves (by omega)
    refine ⟨lo, hi, ?_, extension, ?_⟩
    · intro complete
      obtain ⟨cut, observed⟩ := finished complete
      refine ⟨by omega, ?_⟩
      intro n mem
      rcases List.mem_cons.mp mem with rfl | tail
      · omega
      · exact observed _ tail
    · have := credit_positive pass
      rw [List.length_cons]
      omega
  | @trim floor prior pass last trimmed head required finalFloor finalCut charges stop read restart _ ih =>
    obtain ⟨promised, rfl, passed, live, issued⟩ := retry_iff.mp restart
    simp only [promise] at held
    obtain ⟨lo, hi, finished, extension, length⟩ := ih (by omega) live (by simp only [promise]; omega)
    simp only [promise, credit, List.length_cons] at finished length ⊢
    refine ⟨by omega, hi, ?_, extension, by omega⟩
    intro complete
    obtain ⟨cut, observed⟩ := finished complete
    refine ⟨by omega, ?_⟩
    intro n mem
    rcases List.mem_cons.mp mem with rfl | tail
    · omega
    · exact observed _ tail

theorem completed {target finalFloor finalCut : Nat} {charges : List Nat}
    (run : Drain target 1 0 (.target target) finalFloor finalCut charges none) :
    1 ≤ finalFloor ∧ finalFloor ≤ target + 1 ∧ target ≤ finalCut ∧
    (∀ n ∈ charges, n ≤ finalCut) ∧ charges.length ≤ finalCut + 2 := by
  obtain ⟨lo, hi, complete, _, length⟩ := drain_bound run (by omega) (by omega) (Nat.le_refl _)
  exact ⟨lo, hi, (complete rfl).1, (complete rfl).2, length⟩

end Retained

/-- A completed linearizable head call covers all positions acknowledged at invocation. -/
structure Head (Slot : Type) (acknowledged : Nat → Prop) where
  view : View Slot
  covers : ∀ position, acknowledged position → position ≤ view.head

/-- Substrates interpret physical reads and head calls as observations of one history. -/
structure Port (Slot : Type) where
  view : Nat → View Slot
  grows : ∀ {earlier later}, earlier ≤ later → (view earlier).Grows (view later)

def Port.Read {Slot : Type} (port : Port Slot) (observation : Nat) :=
  Page (port.view observation)

end RTDB.Log
