import Logkeeper.Fold
import RTDB.System.Multi.SeatRecovery

/-!
# Writer succession tokens and the receipt they let a writer answer

`rust/crates/writer/src/pipeline/writer/recovery/cursor.rs` carries two decisions of a recovering writer as tokens.
The definitions here restate their Verus contracts. Link area `writer_recovery` proves that the production guards
`admits` and `serves` are the conditions under which these tokens form. The contracts of `kept`, `Kept::serving` and
`Serving::captures` themselves hold tokens, which the emitter does not translate, so their match is by reading.

- `Claim` (`claimed_some`): one fresh round answered this writer's epoch, with a head at or past the end the segment before
  it was sealed at.
- `Kept` (`kept_ok`, `kept_lost`): the fresh head loses neither the acknowledged end nor a settled installation.
- `Serving` (`serving_some`): the replay reached exactly that head, under no newer epoch, and its floor is not above
  the first unacknowledged position.
- `recovered_iff`: both together are `SeatRecovery.Recovery.admits` with the replay at the head, and nothing more.

- `Replay.state`, `serving_state`: a replay that opens an image and then takes only the next position, under no older
  epoch, stands at the fold of the whole log. `gap_refused` and `below_refused` are what it refuses. A record that does not
  open is `none` in the log, so it forms no step. That the image is the fold of the log through its cut, and that each step
  folds the log's own record (`Committed::fold_entry`), are premises: they are the shape of `Replay`.

In production the claim and the settlement are the log's own answers (`log/src/ends.rs`), which no caller can form. The
model keeps their numbers. That the fresh head is the end of the log (`whole`) stays a premise where it is used.

The second half is the evidence `ReceiptsNow` (`writer/src/pipeline/receipt_evidence.rs`), which every stored
receipt needs to answer. `Evidence` has its three grounds, and `evidence_answer` says what each gives. A `Seat` is one
log, the epoch its register names, and how far one writer sent and applied. A retry reads the writer's applied prefix,
which is a `Logkeeper.Fold` read at a cut, and the check reads the register afterwards.

- `checked_answer`: after the check passes, the answer is the one the whole log gives. A writer that no successor
  replaced, and a successor that recovers from this log (`retry_equal`), give the same one.
- `replaced`: without the check, a replaced writer returns a receipt that its successor has undone.
- `unsettled`: the check alone is not enough. The writer must also have applied every row of its own that the log
  holds. A recovering or withdrawn writer may not have, so production asks it for more: its seat knows of no stored row
  above the prefix (`checked_answer`), or a fresh read finds the log ending at the prefix (`answer_whole`).
- `burst_answer`: a serving writer may owe rows, if each of them keeps the receipt. That a burst holds only such rows
  (`Work::batchable`) is a premise. A row that lapses a receipt is outside it: a lapse turns an answer into a refusal.
- `serving_answer`: with rows that may also lapse it, the whole log gives the same answer or an unknown. Every row can
  raise the retry floor, so this is what production has. `lapses` is a burst after which the two differ.
- `never_absent`: a key the log holds is never answered absent. The evidence is the same for a miss as for a receipt, and
  the serving writer's burst holds no row of the key (it is pending). `unseen` is the stale writer that would say absent.
- `owes_settled`: the seat's own counts (`log/src/seat/owed.rs`) give the premise that the writer applied its rows. That
  the counts track the rows is Verus area `receipt_evidence`.
- `stale_lease`: a head lease that outlives the claim passes the check. `leased` is therefore a premise (clocks).

`Step` assumes the keeper's fencing: only the epoch in the register extends the log, and a claim raises that epoch.

`fresh_iff` gives the decision owed by a writer that starts at its own head. A writer that opens a seat
(`SeatLifecycle::open_writer`) forms the token through `Claim::opens`, which keeps the claimed head itself, and
`own_head_serves` says its floor check never refuses: the floor of a prefix never lies above the position after its head
(`floor_bound`). The local reset (`Writes::begin_write_recovery`) appended nothing, so it stays on the token it had.
-/

set_option autoImplicit false

namespace RTDB.System.Multi.SuccessionTokens

open Logkeeper.Fold (Fold)

/-! ## The claim and the replay -/

/-- `cursor::Claim`. Only `claimed` forms it. -/
structure Claim where
  private mk ::
  epoch : Nat
  fenced : Nat
  head : Nat

/-- `cursor::claimed`: `held` is the epoch and the head that a fresh round answered on the seat's own segment. -/
def claimed (epoch : Nat) (held : Option (Nat × Nat)) (fenced : Nat) : Option Claim :=
  match held with
  | some (tenure, head) => if tenure = epoch ∧ fenced ≤ head then some ⟨epoch, fenced, head⟩ else none
  | none => none

/-- The contract of `claimed`. -/
theorem claimed_some {epoch fenced : Nat} {held : Option (Nat × Nat)} {c : Claim} :
    claimed epoch held fenced = some c ↔
      held = some (epoch, c.head) ∧ fenced ≤ c.head ∧ c.epoch = epoch ∧ c.fenced = fenced := by
  cases held with
  | none =>
    constructor
    · intro same
      cases same
    · rintro ⟨same, _⟩
      cases same
  | some answer =>
    rcases answer with ⟨tenure, head⟩
    change (if tenure = epoch ∧ fenced ≤ head then some (⟨epoch, fenced, head⟩ : Claim) else none) = some c ↔ _
    by_cases ok : tenure = epoch ∧ fenced ≤ head
    · rw [ite_eq_left ok]
      constructor
      · intro same
        cases same
        exact ⟨congrArg (fun t => some (t, head)) ok.1, ok.2, rfl, rfl⟩
      · rintro ⟨same, _, first, second⟩
        rcases c with ⟨ce, cf, ch⟩
        change ce = epoch at first
        change cf = fenced at second
        have pair := Option.some.inj same
        have top : head = ch := congrArg Prod.snd pair
        rw [first, second, top]
    · rw [ite_eq_right ok]
      constructor
      · intro same
        cases same
      · rintro ⟨same, le, _, _⟩
        have pair := Option.some.inj same
        have low : tenure = epoch := congrArg Prod.fst pair
        have top : head = c.head := congrArg Prod.snd pair
        exact (ok ⟨low, by omega⟩).elim

/-- `replay/visit.rs` `Visited`, without its covered root: where a replay started, the cut of the image it opened, the
last position it took and that record's epoch. -/
structure Visited where
  start : Nat
  image : Nat
  head : Nat
  epoch : Nat

/-- `Visited::opened`. -/
def Visited.opened (start image : Nat) : Option Visited :=
  if start ≤ image then some ⟨start, image, start, 0⟩ else none

/-- `Visited::next`. -/
def Visited.next (v : Visited) (position epoch : Nat) : Option Visited :=
  if position = v.head + 1 ∧ v.epoch ≤ epoch then some ⟨v.start, v.image, position, epoch⟩ else none

theorem Visited.opened_some {start image : Nat} {v : Visited} (formed : Visited.opened start image = some v) :
    start ≤ image ∧ v = ⟨start, image, start, 0⟩ := by
  unfold Visited.opened at formed
  by_cases ok : start ≤ image
  · rw [ite_eq_left ok] at formed
    exact ⟨ok, (Option.some.inj formed).symm⟩
  · rw [ite_eq_right ok] at formed
    cases formed

theorem Visited.next_some {v w : Visited} {position epoch : Nat} (formed : v.next position epoch = some w) :
    (position = v.head + 1 ∧ v.epoch ≤ epoch) ∧ w = ⟨v.start, v.image, position, epoch⟩ := by
  unfold Visited.next at formed
  by_cases ok : position = v.head + 1 ∧ v.epoch ≤ epoch
  · rw [ite_eq_left ok] at formed
    exact ⟨ok, (Option.some.inj formed).symm⟩
  · rw [ite_eq_right ok] at formed
    cases formed

/-- A position other than the next one is refused, never passed over. -/
theorem gap_refused {v : Visited} {position epoch : Nat} (gap : position ≠ v.head + 1) :
    v.next position epoch = none := by
  unfold Visited.next
  exact ite_eq_right (fun ok => gap ok.1)

/-- An image that ends before the replay starts is refused: the positions between are in neither. -/
theorem below_refused {start image : Nat} (below : image < start) : Visited.opened start image = none := by
  unfold Visited.opened
  exact ite_eq_right (fun ok => Nat.not_le_of_lt below ok)

/-- A run of `Committed` over `log`, whose record at position `p` is `log[p - 1]`. It opens the image that folds the log
through its cut. Each step takes the log's record at a position `Visited.next` admits, and changes nothing at a position the
image holds. -/
inductive Replay {S R : Type} (log : List R) (step : S → R → S) (init : S) (start image : Nat) : Visited → S → Prop
  | opened {v : Visited} (formed : Visited.opened start image = some v) :
      Replay log step init start image v ((log.take image).foldl step init)
  | next {v w : Visited} {s : S} {position epoch : Nat} {record : R}
      (before : Replay log step init start image v s) (found : log[position - 1]? = some record)
      (formed : v.next position epoch = some w) :
      Replay log step init start image w (if position ≤ image then s else step s record)

/-- A replay stands at the fold of the log through the later of its image's cut and its head. -/
theorem Replay.state {S R : Type} {log : List R} {step : S → R → S} {init : S} {start image : Nat} {v : Visited} {s : S}
    (run : Replay log step init start image v s) : s = (log.take (max image v.head)).foldl step init := by
  induction run with
  | opened formed =>
    have facts := Visited.opened_some formed
    rw [facts.2]
    change _ = (log.take (max image start)).foldl step init
    rw [Nat.max_eq_left facts.1]
  | @next v w s position epoch record before found formed held =>
    have facts := Visited.next_some formed
    have place : position = v.head + 1 := facts.1.1
    rw [facts.2]
    change _ = (log.take (max image position)).foldl step init
    by_cases low : position ≤ image
    · have under : v.head ≤ image := by omega
      rw [ite_eq_left low, held, Nat.max_eq_left low, Nat.max_eq_left under]
    · have over : image ≤ v.head := by omega
      have above : image ≤ position := by omega
      have current : log[v.head]? = some record := by
        have same : position - 1 = v.head := by omega
        rw [← same]
        exact found
      rw [ite_eq_right low, held, Nat.max_eq_right over, Nat.max_eq_right above, place, List.take_add_one, current,
        Option.toList_some, Logkeeper.Fold.machine_checkpoint]
      rfl

/-! ## The tokens -/

/-- `cursor::Kept`. Only `kept` forms it. -/
structure Kept where
  private mk ::
  acknowledged : Nat
  head : Nat

/-- `cursor::Serving`. Only `Kept.serving` forms it. -/
structure Serving where
  private mk ::
  acknowledged : Nat
  head : Nat

/-- `cursor::kept`: the kept head, or the end it lost. -/
def kept (acknowledged : Nat) (installed : Option Nat) (head : Nat) : Except Nat Kept :=
  if Schedule.recoveryAdmits acknowledged installed head = true then .ok ⟨acknowledged, head⟩
  else .error (match installed with
    | some last => max last acknowledged
    | none => acknowledged)

/-- `Kept::serving`. -/
def Kept.serving (k : Kept) (writerEpoch prefixEpoch prefixHead floor : Nat) : Option Serving :=
  if prefixHead = k.head ∧ SeatRecovery.Recovery.prefixAdmits
      ⟨k.acknowledged, none, k.head, writerEpoch, prefixEpoch, floor⟩ = true then
    some ⟨k.acknowledged, k.head⟩
  else none

/-- `Serving::captures`. -/
def Serving.captures (s : Serving) (prefixHead : Nat) : Bool := decide (prefixHead = s.head)

/-- The contract of `kept` when it keeps the head. -/
theorem kept_ok {a : Nat} {i : Option Nat} {h : Nat} {k : Kept} :
    kept a i h = .ok k ↔
      (a ≤ h ∧ ∀ last, i = some last → last ≤ h) ∧ k.acknowledged = a ∧ k.head = h := by
  unfold kept
  by_cases ok : Schedule.recoveryAdmits a i h = true
  · rw [ite_eq_left ok]
    constructor
    · intro same
      cases same
      exact ⟨(Schedule.recovery_bounds a i h).1 ok, rfl, rfl⟩
    · rintro ⟨_, first, second⟩
      rcases k with ⟨ka, kh⟩
      change ka = a at first
      change kh = h at second
      rw [first, second]
  · rw [ite_eq_right ok]
    constructor
    · intro same
      cases same
    · rintro ⟨bounds, _, _⟩
      exact (ok ((Schedule.recovery_bounds a i h).2 bounds)).elim

/-- When a kept head exists. -/
theorem kept_forms {a : Nat} {i : Option Nat} {h : Nat} :
    (∃ k, kept a i h = .ok k) ↔ a ≤ h ∧ ∀ last, i = some last → last ≤ h := by
  constructor
  · rintro ⟨_, formed⟩
    exact (kept_ok.1 formed).1
  · intro bounds
    exact ⟨⟨a, h⟩, kept_ok.2 ⟨bounds, rfl, rfl⟩⟩

/-- The contract of `kept` when it loses an end. -/
theorem kept_lost {a : Nat} {i : Option Nat} {h p : Nat} (lost : kept a i h = .error p) :
    h < p ∧ (p = a ∨ i = some p) ∧ a ≤ p ∧ ∀ last, i = some last → last ≤ p := by
  unfold kept at lost
  by_cases ok : Schedule.recoveryAdmits a i h = true
  · rw [ite_eq_left ok] at lost
    cases lost
  · rw [ite_eq_right ok] at lost
    cases i with
    | none =>
      have same : a = p := Except.error.inj lost
      have low : h < a := Nat.lt_of_not_le fun le =>
        ok ((Schedule.recovery_bounds a none h).2 ⟨le, fun _ found => by cases found⟩)
      rw [← same]
      exact ⟨low, .inl rfl, Nat.le_refl a, fun _ found => by cases found⟩
    | some last =>
      have same : max last a = p := Except.error.inj lost
      have low : h < p := Nat.lt_of_not_le fun le =>
        ok ((Schedule.recovery_bounds a (some last) h).2 ⟨by omega, fun other found => by
          have equal : last = other := Option.some.inj found
          omega⟩)
      refine ⟨low, ?_, by omega, fun other found => ?_⟩
      · rcases Nat.le_total last a with le | le
        · exact .inl (by omega)
        · have equal : last = p := by omega
          exact .inr (congrArg some equal)
      · have equal : last = other := Option.some.inj found
        omega

/-- The contract of `Kept::serving`. -/
theorem serving_some {k : Kept} {writerEpoch prefixEpoch prefixHead floor : Nat} {s : Serving} :
    k.serving writerEpoch prefixEpoch prefixHead floor = some s ↔
      (prefixHead = k.head ∧ prefixEpoch ≤ writerEpoch ∧ floor ≤ k.acknowledged + 1) ∧
        s.acknowledged = k.acknowledged ∧ s.head = k.head := by
  unfold Kept.serving
  by_cases ok : prefixHead = k.head ∧ SeatRecovery.Recovery.prefixAdmits
      ⟨k.acknowledged, none, k.head, writerEpoch, prefixEpoch, floor⟩ = true
  · rw [ite_eq_left ok]
    constructor
    · intro same
      cases same
      exact ⟨⟨ok.1, (SeatRecovery.prefix_iff _).1 ok.2⟩, rfl, rfl⟩
    · rintro ⟨_, first, second⟩
      rcases s with ⟨sa, sh⟩
      change sa = k.acknowledged at first
      change sh = k.head at second
      rw [first, second]
  · rw [ite_eq_right ok]
    constructor
    · intro same
      cases same
    · rintro ⟨⟨reached, bounds⟩, _, _⟩
      exact (ok ⟨reached, (SeatRecovery.prefix_iff _).2 bounds⟩).elim

/-- The state a serving token admits is the fold of the log through its head. `reached` is the guard of
`Visited::replayed`: the replay is at or past the image it opened. -/
theorem serving_state {S R : Type} {log : List R} {step : S → R → S} {init : S} {start image : Nat} {v : Visited}
    {m : S} (run : Replay log step init start image v m) (reached : image ≤ v.head) {k : Kept} {writerEpoch floor : Nat}
    {s : Serving} (formed : k.serving writerEpoch v.epoch v.head floor = some s) :
    m = (log.take s.head).foldl step init := by
  have facts := serving_some.1 formed
  have top : s.head = v.head := by rw [facts.2.2, facts.1.1]
  rw [run.state, top, Nat.max_eq_right reached]

/-- When a kept head serves. -/
theorem serving_forms {k : Kept} {writerEpoch prefixEpoch prefixHead floor : Nat} :
    (∃ s, k.serving writerEpoch prefixEpoch prefixHead floor = some s) ↔
      prefixHead = k.head ∧ prefixEpoch ≤ writerEpoch ∧ floor ≤ k.acknowledged + 1 := by
  constructor
  · rintro ⟨_, formed⟩
    exact (serving_some.1 formed).1
  · intro bounds
    exact ⟨⟨k.acknowledged, k.head⟩, serving_some.2 ⟨bounds, rfl, rfl⟩⟩

/-- The contract of `Serving::captures`. -/
theorem captures_iff {s : Serving} {prefixHead : Nat} :
    s.captures prefixHead = true ↔ prefixHead = s.head := by
  unfold Serving.captures
  exact decide_eq_true_iff

/-- `s` is the token `recover_prefix` forms from the values `r` when its replay ended at `prefixHead`. -/
def Recovered (r : SeatRecovery.Recovery) (prefixHead : Nat) (s : Serving) : Prop :=
  ∃ k, kept r.acknowledged r.installed r.head = .ok k ∧
    k.serving r.writerEpoch r.prefixEpoch prefixHead r.floor = some s

/-- **What a serving token means.** It forms exactly when the recovery admits and the replay ended at the head, and
it holds the two ends of that recovery. -/
theorem recovered_iff {r : SeatRecovery.Recovery} {prefixHead : Nat} {s : Serving} :
    Recovered r prefixHead s ↔
      (r.admits = true ∧ prefixHead = r.head) ∧ s.acknowledged = r.acknowledged ∧ s.head = r.head := by
  constructor
  · rintro ⟨k, first, second⟩
    obtain ⟨bounds, ka, kh⟩ := kept_ok.1 first
    obtain ⟨⟨reached, epoch, floor⟩, sa, sh⟩ := serving_some.1 second
    rw [ka] at floor
    exact ⟨⟨(SeatRecovery.admits_iff r).2 ⟨bounds, epoch, floor⟩, reached.trans kh⟩, sa.trans ka, sh.trans kh⟩
  · rintro ⟨⟨admits, reached⟩, sa, sh⟩
    obtain ⟨bounds, epoch, floor⟩ := (SeatRecovery.admits_iff r).1 admits
    exact ⟨⟨r.acknowledged, r.head⟩, kept_ok.2 ⟨bounds, rfl, rfl⟩,
      serving_some.2 ⟨⟨reached, epoch, floor⟩, sa, sh⟩⟩

/-- No acknowledged or installed position is above the head a successor serves from. -/
theorem Recovered.covers {r : SeatRecovery.Recovery} {prefixHead : Nat} {s : Serving}
    (token : Recovered r prefixHead s) :
    r.acknowledged ≤ s.head ∧ ∀ last, r.installed = some last → last ≤ s.head := by
  obtain ⟨⟨admits, _⟩, _, head⟩ := recovered_iff.1 token
  rw [head]
  exact ((SeatRecovery.admits_iff r).1 admits).1

/-- **The decision a writer owes that starts at its own head**, as the first seat and the local reset do. The loss
check is empty there. The epoch and the floor remain. -/
theorem fresh_iff {head writerEpoch prefixEpoch prefixHead floor : Nat} :
    (∃ s, Recovered ⟨head, none, head, writerEpoch, prefixEpoch, floor⟩ prefixHead s) ↔
      prefixHead = head ∧ prefixEpoch ≤ writerEpoch ∧ floor ≤ head + 1 := by
  constructor
  · rintro ⟨_, token⟩
    obtain ⟨⟨admits, reached⟩, _⟩ := recovered_iff.1 token
    obtain ⟨_, epoch, bound⟩ := (SeatRecovery.admits_iff _).1 admits
    exact ⟨reached, epoch, bound⟩
  · rintro ⟨reached, epoch, bound⟩
    have empty : ∀ last, (none : Option Nat) = some last → last ≤ head := fun _ found => by cases found
    exact ⟨⟨head, head⟩, recovered_iff.2
      ⟨⟨(SeatRecovery.admits_iff _).2 ⟨⟨Nat.le_refl head, empty⟩, epoch, bound⟩, reached⟩, rfl, rfl⟩⟩

/-- The floor and the head of a `Committed` prefix (`tx/src/replay.rs`). -/
structure Prefix where
  floor : Nat
  head : Nat

/-- What moves them. A trim takes the floor the log reported on a read at or below the next position:
`admits_page_position` bounds it by the position delivered, and `after_trim` keeps the prefix only at `head + 1`. -/
inductive Prefix.Step (p : Prefix) : Prefix → Prop where
  | record : Prefix.Step p ⟨p.floor, p.head + 1⟩
  | trim (floor : Nat) (reported : floor ≤ p.head + 1) : Prefix.Step p ⟨floor, p.head⟩

/-- A prefix opened at `start` by `Committed::over`, and what replay made of it. -/
inductive Prefix.Run (start : Nat) : Prefix → Prop where
  | opened : Prefix.Run start ⟨start, start - 1⟩
  | step {p q : Prefix} : Prefix.Run start p → Prefix.Step p q → Prefix.Run start q

/-- The floor of a prefix is at most the position after its head. -/
theorem floor_bound {start : Nat} {p : Prefix} (run : Prefix.Run start p) : p.floor ≤ p.head + 1 := by
  induction run with
  | opened =>
    show start ≤ start - 1 + 1
    omega
  | step _ last ih =>
    cases last with
    | record => exact Nat.le_succ_of_le ih
    | trim _ reported => exact reported

/-- **A writer that starts at its own head owes only the epoch.** The first seat and the local reset check it. -/
theorem own_head_serves {start writerEpoch prefixEpoch : Nat} {p : Prefix} (run : Prefix.Run start p)
    (epoch : prefixEpoch ≤ writerEpoch) :
    ∃ s, Recovered ⟨p.head, none, p.head, writerEpoch, prefixEpoch, p.floor⟩ p.head s :=
  fresh_iff.2 ⟨rfl, epoch, floor_bound run⟩

/-! ## One log, its register and one writer -/

/-- The log, the epoch its register names, and one writer: its rows end at `sent`, and it applied through
`applied`. Positions count rows from one. -/
structure Seat (E : Type) where
  register : Nat
  log : List E
  sent : Nat
  applied : Nat

/-- The writer `me` just after `recover_prefix`, on the log its token was formed on. -/
def seated {E : Type} (me : Nat) (token : Serving) (log : List E) : Seat E :=
  ⟨me, log, token.head, token.head⟩

/-- Moves of the writer `me` and of everybody else. A claim raises the epoch, and only the epoch in the register
extends the log. -/
inductive Step {E : Type} (me : Nat) (s : Seat E) : Seat E → Prop where
  | send (e : E) (owns : s.register = me) :
      Step me s { s with log := s.log ++ [e], sent := s.log.length + 1 }
  | apply (more : s.applied < s.sent) : Step me s { s with applied := s.applied + 1 }
  | claim (n : Nat) (above : s.register < n) : Step me s { s with register := n }
  | other (e : E) (away : s.register ≠ me) : Step me s { s with log := s.log ++ [e] }

inductive Run {E : Type} (me : Nat) (a : Seat E) : Seat E → Prop where
  | refl : Run me a a
  | step {b c : Seat E} : Run me a b → Step me b c → Run me a c

/-- While the register names the writer, the log ends with its rows. -/
structure Sound {E : Type} (me : Nat) (s : Seat E) : Prop where
  applied : s.applied ≤ s.sent
  sent : s.sent ≤ s.log.length
  rises : me ≤ s.register
  owned : s.register = me → s.sent = s.log.length

section Laws

variable {E M A : Type} {me : Nat} {a b s : Seat E}

theorem seated_sound {token : Serving} {log : List E} (whole : log.length = token.head) :
    Sound me (seated me token log) :=
  ⟨Nat.le_refl _, Nat.le_of_eq whole.symm, Nat.le_refl _, fun _ => whole.symm⟩

theorem Step.sound (step : Step me a b) (h : Sound me a) : Sound me b := by
  cases step with
  | send e owns =>
    have grows : (a.log ++ [e]).length = a.log.length + 1 := by simp
    exact ⟨Nat.le_succ_of_le (Nat.le_trans h.applied h.sent), Nat.le_of_eq grows.symm, h.rises,
      fun _ => grows.symm⟩
  | apply more => exact ⟨more, h.sent, h.rises, h.owned⟩
  | claim n above =>
    have higher : me < n := Nat.lt_of_le_of_lt h.rises above
    exact ⟨h.applied, h.sent, Nat.le_of_lt higher,
      fun same => absurd higher (Nat.not_lt_of_le (Nat.le_of_eq same))⟩
  | other e away =>
    have grows : (a.log ++ [e]).length = a.log.length + 1 := by simp
    exact ⟨h.applied, Nat.le_trans h.sent (Nat.le_trans (Nat.le_succ _) (Nat.le_of_eq grows.symm)), h.rises,
      fun same => absurd same away⟩

theorem Run.sound (run : Run me a b) : Sound me a → Sound me b := by
  induction run with
  | refl => exact fun h => h
  | step _ last ih => exact fun h => last.sound (ih h)

theorem Step.keeps (step : Step me a b) : a.applied ≤ b.applied ∧ ∃ rest, b.log = a.log ++ rest := by
  cases step with
  | send e _ => exact ⟨Nat.le_refl _, [e], rfl⟩
  | apply _ => exact ⟨Nat.le_succ _, [], (List.append_nil _).symm⟩
  | claim _ _ => exact ⟨Nat.le_refl _, [], (List.append_nil _).symm⟩
  | other e _ => exact ⟨Nat.le_refl _, [e], rfl⟩

/-- The log only grows and the writer never moves back. -/
theorem Run.keeps (run : Run me a b) : a.applied ≤ b.applied ∧ ∃ rest, b.log = a.log ++ rest := by
  induction run with
  | refl => exact ⟨Nat.le_refl _, [], (List.append_nil _).symm⟩
  | step _ last ih =>
    obtain ⟨before, rest, log⟩ := ih
    obtain ⟨after, more, longer⟩ := last.keeps
    refine ⟨Nat.le_trans before after, rest ++ more, ?_⟩
    rw [longer, log, List.append_assoc]

/-! ## The receipt check -/

/-- What a retry reads: `look` in the fold of the writer's applied prefix. -/
def answer (F : Fold E M) (look : M → A) (s : Seat E) : Option A := (F.readLog s.log s.applied).map look

/-- What the whole log gives. -/
def current (F : Fold E M) (look : M → A) (s : Seat E) : Option A := (F.readLog s.log s.log.length).map look

/-- `SeatedLog::head_epoch`: the head lease, or a register that still names the writer. -/
def passes (lease : Bool) (register me : Nat) : Bool := lease || decide (register = me)

theorem answer_whole (F : Fold E M) (look : M → A) (all : s.applied = s.log.length) :
    answer F look s = current F look s := by
  unfold answer current
  rw [all]

theorem passes_owns {lease : Bool} {register : Nat} (leased : lease = true → register = me)
    (checked : passes lease register me = true) : register = me := by
  cases lease with
  | true => exact leased rfl
  | false =>
    have named : decide (register = me) = true := checked
    exact of_decide_eq_true named

variable {token : Serving} {log : List E} {lease : Bool}

/-- What the check gives by itself: the log above the writer's token holds only the writer's rows, and the writer
has applied at least what the token covers. -/
theorem checked_rows (whole : log.length = token.head) (run : Run me (seated me token log) s)
    (leased : lease = true → s.register = me) (checked : passes lease s.register me = true) :
    s.sent = s.log.length ∧ token.head ≤ s.applied :=
  ⟨(run.sound (seated_sound whole)).owned (passes_owns leased checked), run.keeps.1⟩

/-- **A checked receipt is current.** A writer that began from its token, passes the check, and has applied its own
rows answers what the whole log gives. The lookup may come before the check: the writer applies nothing between
them. -/
theorem checked_answer (F : Fold E M) (look : M → A) (whole : log.length = token.head)
    (run : Run me (seated me token log) s) (leased : lease = true → s.register = me)
    (checked : passes lease s.register me = true) (settled : s.applied = s.sent) :
    answer F look s = current F look s :=
  answer_whole F look (settled.trans (checked_rows whole run leased checked).1)

/-- Rows that each keep `look` keep it together. -/
theorem foldl_keeps (step : M → E → M) (look : M → A) (rows : List E)
    (quiet : ∀ e ∈ rows, ∀ state, look (step state e) = look state) :
    ∀ state, look (rows.foldl step state) = look state := by
  induction rows with
  | nil => exact fun _ => rfl
  | cons e rest ih =>
    intro state
    have tail : look (rest.foldl step (step state e)) = look (step state e) :=
      ih (fun x inside => quiet x (by simp [inside])) (step state e)
    exact tail.trans (quiet e (by simp) state)

/-- **A serving writer may owe rows that keep the receipt.** The check leaves only its own rows above what it applied.
If each of those keeps `look` in every state, the answer is current without waiting for them. -/
theorem burst_answer (step : M → E → M) (init : M) (look : M → A) (whole : log.length = token.head)
    (run : Run me (seated me token log) s) (leased : lease = true → s.register = me)
    (checked : passes lease s.register me = true)
    (quiet : ∀ e ∈ (s.log.take s.sent).drop s.applied, ∀ state, look (step state e) = look state) :
    answer (Logkeeper.Fold.machine step) (fun f => look (f init)) s =
      current (Logkeeper.Fold.machine step) (fun f => look (f init)) s := by
  have sound : Sound me s := run.sound (seated_sound whole)
  have owned : s.sent = s.log.length := (checked_rows whole run leased checked).1
  have within : s.applied ≤ s.log.length := Nat.le_trans sound.applied sound.sent
  rw [List.take_of_length_le (Nat.le_of_eq owned.symm)] at quiet
  have same : look (s.log.foldl step init) = look ((s.log.take s.applied).foldl step init) := by
    have parts := Logkeeper.Fold.machine_checkpoint step init (s.log.take s.applied) (s.log.drop s.applied)
    rw [List.take_append_drop] at parts
    rw [parts]
    exact foldl_keeps step look _ quiet _
  unfold answer current Logkeeper.Fold.Fold.readLog
  rw [ite_eq_left within, ite_eq_left (Nat.le_refl _), List.take_of_length_le (Nat.le_refl _)]
  exact congrArg some same.symm

/-- A successor that recovers from the log reads all of it. -/
theorem successor_answer (F : Fold E M) (look : M → A) (n : Nat) (whole : log.length = token.head) :
    answer F look (seated n token log) = current F look (seated n token log) :=
  answer_whole F look whole.symm

/-- **The answer does not depend on who gives it.** The checked writer and a successor that recovers from the same
log answer alike. -/
theorem retry_equal (F : Fold E M) (look : M → A) {next : Serving} (n : Nat)
    (whole : log.length = token.head) (run : Run me (seated me token log) s)
    (leased : lease = true → s.register = me) (checked : passes lease s.register me = true)
    (settled : s.applied = s.sent) (after : s.log.length = next.head) :
    answer F look s = answer F look (seated n next s.log) := by
  have mine : answer F look s = current F look s := checked_answer F look whole run leased checked settled
  have theirs : answer F look (seated n next s.log) = current F look s := successor_answer F look n after
  exact mine.trans theirs.symm

/-- `WriterCore::opened_root_receipts`: a reader with no seat answers from a settled root while the register
settles the database at the reader's position. `ends` is the premise that a settled log ends there. -/
theorem settled_answer (F : Fold E M) (look : M → A) {through : Nat} (ends : through = s.log.length)
    (checked : through = s.applied) : answer F look s = current F look s :=
  answer_whole F look (checked.symm.trans ends)

/-! ## The evidence production forms -/

/-- `receipt_evidence::reads_log`: the prefix holds a log read to its end. -/
def readsLog (ending applied : Nat) : Bool := decide (ending ≤ applied)

/-- `receipt_evidence::reads_settled`: the register settles the database at this prefix. -/
def readsSettled (through applied : Nat) : Bool := decide (through = applied)

/-- `receipt_evidence::reads_owned`: the owner of the head serves, or its seat owes no row above the prefix. -/
def readsOwned (owner serves covered : Bool) : Bool := owner && (serves || covered)

/-- `owed::owes_none`: no append of the seat is in flight or lost, and none ends above `head`. -/
def owesNone (stored sending : Nat) (unsettled : Bool) (head : Nat) : Bool :=
  !unsettled && decide (sending = 0) && decide (stored ≤ head)

theorem readsOwned_iff {owner serves covered : Bool} :
    readsOwned owner serves covered = true ↔ owner = true ∧ (serves = true ∨ covered = true) := by
  cases owner <;> cases serves <;> cases covered <;> decide

theorem owesNone_iff {stored sending head : Nat} {unsettled : Bool} :
    owesNone stored sending unsettled head = true ↔ unsettled = false ∧ sending = 0 ∧ stored ≤ head := by
  cases unsettled <;> simp [owesNone]

/-- A seat that owes nothing above the applied prefix has applied its rows. `tracks` is the meaning of the counts. -/
theorem owes_settled {stored sending : Nat} {unsettled : Bool} (sound : Sound me s)
    (tracks : unsettled = false → sending = 0 → s.sent ≤ stored)
    (covered : owesNone stored sending unsettled s.applied = true) : s.applied = s.sent := by
  obtain ⟨known, idle, below⟩ := owesNone_iff.1 covered
  exact Nat.le_antisymm sound.applied (Nat.le_trans (tracks known idle) below)

/-- Rows that each keep `look` or leave an unknown leave together what was there or an unknown. -/
theorem foldl_lapses (step : M → E → M) (look : M → A) (unknown : A → Prop) (rows : List E)
    (tolerant : ∀ e ∈ rows, ∀ state, look (step state e) = look state ∨ unknown (look (step state e))) :
    ∀ state, look (rows.foldl step state) = look state ∨ unknown (look (rows.foldl step state)) := by
  induction rows with
  | nil => exact fun _ => .inl rfl
  | cons e rest ih =>
    intro state
    have tail : look (rest.foldl step (step state e)) = look (step state e) ∨
        unknown (look (rest.foldl step (step state e))) :=
      ih (fun x inside => tolerant x (by simp [inside])) (step state e)
    change look (rest.foldl step (step state e)) = look state ∨ unknown (look (rest.foldl step (step state e)))
    rcases tail with same | lapsed
    · rcases tolerant e (by simp) state with kept | lapsed
      · exact .inl (same.trans kept)
      · exact .inr (by rw [same]; exact lapsed)
    · exact .inr lapsed

/-- **A serving writer's answer stands, or the log no longer tells.** Its open burst may lapse the receipt. Then the
whole log gives an unknown, never another answer. -/
theorem serving_answer (step : M → E → M) (init : M) (look : M → A) (unknown : A → Prop)
    (whole : log.length = token.head) (run : Run me (seated me token log) s)
    (leased : lease = true → s.register = me) (checked : passes lease s.register me = true)
    (tolerant : ∀ e ∈ (s.log.take s.sent).drop s.applied, ∀ state,
      look (step state e) = look state ∨ unknown (look (step state e))) :
    current (Logkeeper.Fold.machine step) (fun f => look (f init)) s =
        answer (Logkeeper.Fold.machine step) (fun f => look (f init)) s ∨
      ∃ told, current (Logkeeper.Fold.machine step) (fun f => look (f init)) s = some told ∧ unknown told := by
  have sound : Sound me s := run.sound (seated_sound whole)
  have owned : s.sent = s.log.length := (checked_rows whole run leased checked).1
  have within : s.applied ≤ s.log.length := Nat.le_trans sound.applied sound.sent
  rw [List.take_of_length_le (Nat.le_of_eq owned.symm)] at tolerant
  have parts := Logkeeper.Fold.machine_checkpoint step init (s.log.take s.applied) (s.log.drop s.applied)
  rw [List.take_append_drop] at parts
  have mine : answer (Logkeeper.Fold.machine step) (fun f => look (f init)) s =
      some (look ((s.log.take s.applied).foldl step init)) := by
    unfold answer Logkeeper.Fold.Fold.readLog
    rw [ite_eq_left within] <;> rfl
  have all : current (Logkeeper.Fold.machine step) (fun f => look (f init)) s =
      some (look (s.log.foldl step init)) := by
    unfold current Logkeeper.Fold.Fold.readLog
    rw [ite_eq_left (Nat.le_refl _), List.take_of_length_le (Nat.le_refl _)] <;> rfl
  have told := foldl_lapses step look unknown (s.log.drop s.applied) tolerant ((s.log.take s.applied).foldl step init)
  rw [← parts] at told
  rcases told with same | lapsed
  · exact .inl (all.trans ((congrArg some same).trans mine.symm))
  · exact .inr ⟨_, all, lapsed⟩

/-- The three grounds of `ReceiptsNow`, each with what its numbers are. `ends` and `whole` say who read them,
`leased` is the clocks, `tracks` the seat's counts, and `owes` the rows a serving writer has not applied. -/
inductive Evidence (me : Nat) (s : Seat E) (burst : E → Prop) : Prop where
  | read (ending : Nat) (ends : ending = s.log.length) (within : s.applied ≤ s.log.length)
      (reads : readsLog ending s.applied = true) : Evidence me s burst
  | settled (through : Nat) (ends : through = s.log.length) (reads : readsSettled through s.applied = true) :
      Evidence me s burst
  | owner (token : Serving) (log : List E) (lease serves unsettled : Bool) (stored sending : Nat)
      (whole : log.length = token.head) (run : Run me (seated me token log) s)
      (leased : lease = true → s.register = me)
      (tracks : unsettled = false → sending = 0 → s.sent ≤ stored)
      (owes : serves = true → ∀ e ∈ (s.log.take s.sent).drop s.applied, burst e)
      (reads : readsOwned (passes lease s.register me) serves (owesNone stored sending unsettled s.applied) = true) :
      Evidence me s burst

/-- **What the evidence gives.** A receipt that opens is the one the whole log gives, or the log has since lapsed it and
tells nobody. It is never another answer. -/
theorem evidence_answer (step : M → E → M) (init : M) (look : M → A) (unknown : A → Prop) {burst : E → Prop}
    (tolerant : ∀ e, burst e → ∀ state, look (step state e) = look state ∨ unknown (look (step state e)))
    (evidence : Evidence me s burst) :
    current (Logkeeper.Fold.machine step) (fun f => look (f init)) s =
        answer (Logkeeper.Fold.machine step) (fun f => look (f init)) s ∨
      ∃ told, current (Logkeeper.Fold.machine step) (fun f => look (f init)) s = some told ∧ unknown told := by
  cases evidence with
  | read ending ends within reads =>
    have reached : ending ≤ s.applied := of_decide_eq_true reads
    rw [ends] at reached
    exact .inl (answer_whole _ _ (Nat.le_antisymm within reached)).symm
  | settled through ends reads =>
    have named : through = s.applied := of_decide_eq_true reads
    exact .inl (settled_answer _ _ ends named).symm
  | owner token log lease serves unsettled stored sending whole run leased tracks owes reads =>
    obtain ⟨checked, ground⟩ := readsOwned_iff.1 reads
    rcases ground with serving | covered
    · exact serving_answer step init look unknown whole run leased checked
        (fun e inside => tolerant e (owes serving e inside))
    · exact .inl (checked_answer _ _ whole run leased checked
        (owes_settled (run.sound (seated_sound whole)) tracks covered)).symm

/-- **A recorded key is never answered absent.** `held` is what the whole log tells of it: some answer that is neither
`absent` nor an unknown. `burst` holds no row of the key, which a serving writer reports as pending instead. -/
theorem never_absent (step : M → E → M) (init : M) (look : M → A) (unknown : A → Prop) {burst : E → Prop}
    (tolerant : ∀ e, burst e → ∀ state, look (step state e) = look state ∨ unknown (look (step state e)))
    (evidence : Evidence me s burst) {absent held : A}
    (holds : current (Logkeeper.Fold.machine step) (fun f => look (f init)) s = some held)
    (told : held ≠ absent) (known : ¬ unknown held) :
    answer (Logkeeper.Fold.machine step) (fun f => look (f init)) s ≠ some absent := by
  intro missed
  rcases evidence_answer step init look unknown tolerant evidence with same | ⟨lapsed, all, gone⟩
  · exact told (Option.some.inj (holds.symm.trans (same.trans missed)))
  · exact known (Option.some.inj (holds.symm.trans all) ▸ gone)

end Laws

/-! ## Separating histories -/

/-- One key: its receipt is recorded, or undone by a restore. -/
inductive Entry where
  | record (receipt : Nat)
  | undo

def note : Option Nat → Entry → Option Nat
  | _, .record receipt => some receipt
  | _, .undo => none

abbrev receipts : Fold Entry (Option Nat → Option Nat) := Logkeeper.Fold.machine note

/-- The receipt after the log, from an empty database. -/
def held (state : Option Nat → Option Nat) : Option Nat := state none

private def opened : Seat Entry := ⟨1, [], 0, 0⟩
private def stored : Seat Entry := ⟨1, [.record 7], 1, 0⟩
private def answered : Seat Entry := ⟨1, [.record 7], 1, 1⟩
private def claimedSeat : Seat Entry := ⟨2, [.record 7], 1, 1⟩

/-- Writer one recorded receipt 7. Writer two claimed the register and undid it. -/
def deposed : Seat Entry := ⟨2, [.record 7, .undo], 1, 1⟩

/-- Writer one recorded receipt 7 and stored the undo itself, without learning so. -/
def unresolved : Seat Entry := ⟨1, [.record 7, .undo], 2, 1⟩

private theorem toAnswered : Run 1 opened answered :=
  .step (.step .refl (show Step 1 opened stored from Step.send (s := opened) (.record 7) rfl))
    (show Step 1 stored answered from Step.apply (s := stored) (Nat.lt_succ_self 0))

private theorem toDeposed : Run 1 opened deposed :=
  .step (.step toAnswered
    (show Step 1 answered claimedSeat from Step.claim (s := answered) 2 (Nat.lt_succ_self 1)))
    (show Step 1 claimedSeat deposed from Step.other (s := claimedSeat) .undo (Nat.succ_ne_self 1))

private theorem toUnresolved : Run 1 opened unresolved :=
  .step toAnswered (show Step 1 answered unresolved from Step.send (s := answered) .undo rfl)

/-- **The history the check excludes.** Writer one holds a token, has applied all its rows, and still looks seated.
Its successor recovered with a token of its own, over a log that ends with the undo. Without the check writer one
returns receipt 7. The successor has none. The check fails. -/
theorem replaced : ∃ first next : Serving,
    Recovered ⟨0, none, 0, 1, 1, 1⟩ 0 first ∧ Recovered ⟨2, none, 2, 2, 2, 1⟩ 2 next ∧
    Run 1 (seated 1 first []) deposed ∧ deposed.applied = deposed.sent ∧
    deposed.log.length = next.head ∧ passes false deposed.register 1 = false ∧
    answer receipts held deposed = some (some 7) ∧
    answer receipts held (seated 2 next deposed.log) = some none :=
  ⟨⟨0, 0⟩, ⟨2, 2⟩, recovered_iff.2 ⟨⟨by decide, rfl⟩, rfl, rfl⟩,
    recovered_iff.2 ⟨⟨by decide, rfl⟩, rfl, rfl⟩, toDeposed, rfl, rfl, rfl, rfl, rfl⟩

/-- **The check does not cover the writer's own unresolved rows.** The register still names writer one, whose undo is
in the log and not applied. It returns receipt 7, and the log holds none. -/
theorem unsettled : ∃ first : Serving, Recovered ⟨0, none, 0, 1, 1, 1⟩ 0 first ∧
    Run 1 (seated 1 first []) unresolved ∧ passes false unresolved.register 1 = true ∧
    unresolved.applied ≠ unresolved.sent ∧
    answer receipts held unresolved = some (some 7) ∧ current receipts held unresolved = some none :=
  ⟨⟨0, 0⟩, recovered_iff.2 ⟨⟨by decide, rfl⟩, rfl, rfl⟩, toUnresolved, rfl, by decide, rfl, rfl⟩

/-- Rows of one bounded key and of the clock: a receipt, or a witness that takes the retry floor past its horizon. -/
inductive Timed where
  | record (receipt : Nat)
  | witness

def stamp : Option Nat × Bool → Timed → Option Nat × Bool
  | (_, lapsed), .record receipt => (some receipt, lapsed)
  | (held, _), .witness => (held, true)

/-- `find_receipt_at`: the floor first. A lapsed key is refused, not absent. -/
def shown : Option Nat × Bool → Except Unit (Option Nat)
  | (_, true) => .error ()
  | (held, false) => .ok held

/-- **Why the claim is not equality.** A serving writer has not applied its last row, a plain witness. It returns receipt
7, and the whole log refuses the key as lapsed. The answer was true when the request arrived. -/
theorem lapses :
    answer (Logkeeper.Fold.machine stamp) (fun f => shown (f (none, false)))
        (⟨1, [.record 7, .witness], 2, 1⟩ : Seat Timed) = some (.ok (some 7)) ∧
      current (Logkeeper.Fold.machine stamp) (fun f => shown (f (none, false)))
        (⟨1, [.record 7, .witness], 2, 1⟩ : Seat Timed) = some (.error ()) :=
  ⟨rfl, rfl⟩

/-- **Why a miss needs the evidence too.** Epoch 2 owns the head and recorded receipt 7. The writer of epoch 1 applied
nothing of it, so its lookup says absent. -/
theorem unseen :
    answer (Logkeeper.Fold.machine stamp) (fun f => shown (f (none, false)))
        (⟨2, [.record 7], 0, 0⟩ : Seat Timed) = some (.ok none) ∧
      current (Logkeeper.Fold.machine stamp) (fun f => shown (f (none, false)))
        (⟨2, [.record 7], 0, 0⟩ : Seat Timed) = some (.ok (some 7)) :=
  ⟨rfl, rfl⟩

/-- A lease still held after the claim passes the check on the excluded history. -/
theorem stale_lease : passes true deposed.register 1 = true ∧ deposed.register ≠ 1 :=
  ⟨rfl, by decide⟩

end RTDB.System.Multi.SuccessionTokens
