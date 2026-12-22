import RTDB.Writer.Sequencer

/-!
The local observations of a resumed Home writer. A reader sees the applied
or staged frontier and the last decision clock. A wave returns its first key,
the exact ordering predecessor recorded in the grant and the time/position
test for rebinding its first prepared decision. The remaining keys follow
from the length. A successful wave may stage any prefix. An intervening
control advances the frontier and can raise a durable clock bound.

This language excludes withdrawal, raw witness inspection, clock refusal
details, read-set validation and publication. Controls describe their
effects on the writer view, without judging which control records are legal.
-/

set_option autoImplicit false

namespace RTDB.Writer.Frontier

open RTDB.Core RTDB.Core.History.Time RTDB.Writer.Sequencer

abbrev Tick := { t : Int // tMin ≤ t ∧ t ≤ tMax }

structure View where
  cut : Sequencer.Cut
  applied : Nat
  witness : Option Int
  restore : Option Int

def View.head (s : View) := (max s.cut.position s.applied, previousOf s.cut)
def View.clock (s : View) := grantPredecessor s.cut s.witness s.restore

/-- Only the active predecessor needs a lower bound for successful raw
    predecessor recovery. Exhaustion also covers values above the clock. -/
def View.Signed (s : View) := ∀ t, s.clock = some t → tMin ≤ t

theorem signed_of_bounds {s : View} (decision : tMin ≤ s.cut.time)
    (witness : ∀ t, s.witness = some t → tMin ≤ t)
    (restore : ∀ t, s.restore = some t → tMin ≤ t) : s.Signed := by
  intro t h
  cases hw : s.witness <;> cases hr : s.restore <;>
    simp [View.clock, grantPredecessor, previousOf, hw, hr, max, Option.max] at * <;> grind

structure Query where
  floor : Tick
  more : Nat
  snapshot : Tick
  before : Option Tick

def Query.fits (q : Query) (t : Int) : Bool :=
  decide (q.snapshot.val ≤ t) && q.before.all (fun endAt => decide (t < endAt.val))

structure Award where
  first : Nat
  time : Int
  predecessor : Option Int
  reusable : Bool
  deriving DecidableEq, Repr

/-- Positive length `more + 1`. The two endpoint tests correspond to
    passing every key to `Grant.transactionKey`. -/
def View.wave (s : View) (q : Query) : Option Award :=
  let v := s.head.1 + 1
  match assign none s.clock (.observed q.floor.val) with
  | .error _ => none
  | .ok t =>
    if v + q.more < 2 ^ 63 ∧ t + q.more < tMax then
      some ⟨v, t, s.clock, decide (s.cut.position + 1 = v) && q.fits t⟩
    else none

/-- The gate for a wave is precisely the one for the sequencer at an
    aligned resume position. The whole returned list is determined. -/
theorem wave_iff {s : View} {q : Query} {basis : StreamBasis} {next : Nat}
    (aligned : next + basis.offset = s.head.1 + 1) {out : List (Nat × Int)} :
    (∃ grants, grant s.head.1 basis ⟨next, s.clock⟩ .owner
        (List.replicate (q.more + 1) (.observed q.floor.val false)) = .ok grants ∧
        grants.mapM Grant.transactionKey = some out) ↔
      ∃ a, s.wave q = some a ∧ out = parallelKeys a.first a.time (q.more + 1) := by
  simp only [parallel_iff, aligned, Nat.succ_ne_zero, false_or, Nat.lt_succ_self,
    true_and, and_assoc]
  simp only [View.wave, assign, finish]
  split <;> simp <;> grind

/-- No ordering clock or adjacency bit survives exhaustion. -/
structure Code where
  head : Nat × Option Int
  ready : Option (Int × Bool)
  deriving DecidableEq, Repr

def encode (head : Nat × Option Int) (tick : Int) (adjacent : Bool) : Code :=
  ⟨head, if head.1 + 1 < 2 ^ 63 ∧ tick < tMax then some (tick, adjacent) else none⟩

def View.code (s : View) : Code :=
  encode s.head (earliest s.clock) (decide (s.cut.position = s.head.1))

def Code.wave (c : Code) (q : Query) : Option Award :=
  match c.ready with
  | none => none
  | some (tick, adjacent) =>
    let t := max q.floor.val tick
    let v := c.head.1 + 1
    if v + q.more < 2 ^ 63 ∧ t + q.more < tMax then
      some ⟨v, t, representative (tick - tMin).toNat, adjacent && q.fits t⟩
    else none

theorem wave_correct {s : View} (signed : s.Signed) (q : Query) :
    s.code.wave q = s.wave q := by
  have low := q.floor.property.1
  have raw := recover_assigned_predecessor (r := .observed q.floor.val) (lead := none)
    (t := max q.floor.val (earliest s.clock)) signed
  simp only [View.wave, Code.wave, View.code, encode, assign, finish_step low] at *
  have ready := earliest_range s.clock
  unfold finish at *
  grind

/-- Stage through index `i` of a wave. Earlier witnesses and restore
    markers stay on the durable side of the view. -/
def View.stage (s : View) (a : Award) (i : Nat) : View :=
  { s with cut := ⟨a.first + i, a.time + i⟩ }

def Award.stage (a : Award) (i : Nat) : Code :=
  let clock := some (a.time + i)
  encode (a.first + i, clock) (earliest clock) true

private theorem later_clock (s : View) {v : Nat} {t : Int} (pos : 0 < v)
    (later : ∀ u, s.clock = some u → u < t) :
    grantPredecessor ⟨v, t⟩ s.witness s.restore = some t := by
  unfold View.clock grantPredecessor at later
  simp only [grantPredecessor, previousOf, pos, ite_true]
  cases h : previousOf s.cut <;> cases hw : s.witness <;> cases hr : s.restore <;>
    simp [h, hw, hr, max, Option.max] at * <;> grind

/-- Each nonempty staged prefix forgets all the earlier clock bounds. -/
theorem stage_correct {s : View} {q : Query} {a : Award} (issued : s.wave q = some a)
    {i : Nat} (inside : i ≤ q.more) :
    (s.stage a i).Signed ∧ (s.stage a i).code = a.stage i ∧
    a.first + i < 2 ^ 63 ∧ a.time + i < tMax := by
  unfold View.wave at issued
  dsimp only at issued
  split at issued
  · contradiction
  next t assigned =>
    split at issued
    · next room =>
      cases issued
      have low := (never_open assigned).1
      have fresh : ∀ u, s.clock = some u → u < t + i := by
        intro u hu
        rw [hu] at assigned
        have := assign_strict assigned
        omega
      have pos : 0 < s.head.1 + 1 + i := by omega
      have clock := later_clock s pos fresh
      have ahead : s.applied ≤ s.head.1 + 1 + i := by unfold View.head; simp; omega
      unfold View.head at clock ahead pos room
      simp [View.Signed, View.code, Award.stage, View.clock, View.stage, View.head,
        clock, Nat.max_eq_left ahead, previousOf, pos]
      grind
    · contradiction

/-- An applied control can add a witness without changing the last
    decision. Joining into a different durable clock has the same effect. -/
def View.control (s : View) (w : Option Tick) : View :=
  { s with applied := s.head.1 + 1, witness := max s.witness (w.map Subtype.val) }

def Code.control (c : Code) (w : Option Tick) : Code :=
  let head := (c.head.1 + 1, c.head.2)
  match c.ready with
  | none => ⟨head, none⟩
  | some (tick, _) => encode head (max tick (earliest (w.map Subtype.val))) false

private theorem join_clock (s : View) (w : Option Tick) :
    (s.control w).clock = max s.clock (w.map Subtype.val) := by
  simp only [View.control, View.clock, grantPredecessor]
  cases previousOf s.cut <;> cases s.witness <;> cases s.restore <;> cases w <;>
    simp [max, Option.max] <;> grind

theorem control_correct {s : View} (signed : s.Signed) (w : Option Tick) :
    (s.control w).Signed ∧ (s.control w).code = s.code.control w := by
  constructor
  · intro t h
    rw [join_clock] at h
    cases hc : s.clock with
    | none =>
      rw [hc] at h
      cases w with
      | none => cases h
      | some v => cases h; exact v.property.1
    | some u =>
      have lo := signed u hc
      rw [hc] at h
      cases w with
      | none => cases h; exact lo
      | some v =>
        cases h
        exact Int.le_trans lo (Int.le_max_left ..)
  · have below : s.cut.position < s.head.1 + 1 := Nat.lt_succ_of_le (Nat.le_max_left ..)
    have head : (s.control w).head = (s.head.1 + 1, s.head.2) := by
      exact Prod.ext (Nat.max_eq_right (Nat.le_of_lt below)) rfl
    simp only [View.code, Code.control, head, join_clock, earliest_max]
    simp [View.control, encode, Nat.ne_of_lt below]
    grind

inductive Action where
  | read
  | control (w : Option Tick)
  | reserve (q : Query) (through : Option (Fin (q.more + 1)))

inductive Answer where
  | head (value : Nat × Option Int)
  | applied
  | reservation (grant : Option Award)
  deriving DecidableEq, Repr

def step {S : Type} (head : S → Nat × Option Int) (control : S → Option Tick → S)
    (wave : S → Query → Option Award) (stage : S → Award → Nat → S) (s : S) :
    Action → Answer × S
  | .read => (.head (head s), s)
  | .control w => (.applied, control s w)
  | .reserve q through =>
    let grant := wave s q
    (.reservation grant, match grant, through with
      | some a, some i => stage s a i.val
      | _, _ => s)

def View.step := Frontier.step View.head View.control View.wave View.stage
def Code.step := Frontier.step Code.head Code.control Code.wave (fun _ => Award.stage)

/-- Commutation includes the residual state even on a refusal or a probe
    that takes none of a successful reservation. -/
theorem step_correct {s : View} (signed : s.Signed) (action : Action) :
    (s.step action).2.Signed ∧
    s.code.step action = ((s.step action).1, (s.step action).2.code) := by
  cases action with
  | read => exact ⟨signed, rfl⟩
  | control w =>
    have h := control_correct signed w
    exact ⟨h.1, congrArg (Prod.mk Answer.applied) h.2.symm⟩
  | reserve q through =>
    simp only [View.step, Code.step, step, wave_correct signed]
    cases issued : s.wave q <;> cases through <;> try exact ⟨signed, rfl⟩
    next a i =>
      have h := stage_correct issued (Nat.le_of_lt_succ i.isLt)
      exact ⟨h.1, congrArg (Prod.mk (Answer.reservation (some a))) h.2.1.symm⟩

def run {S : Type} (next : S → Action → Answer × S) (s : S) :
    List Action → List Answer
  | [] => []
  | action :: rest =>
    let reply := next s action
    reply.1 :: run next reply.2 rest

def View.run := Frontier.run View.step
def Code.run := Frontier.run Code.step

theorem run_correct {s : View} (signed : s.Signed) (actions : List Action) :
    s.code.run actions = s.run actions := by
  unfold Code.run View.run
  induction actions generalizing s with
  | nil => rfl
  | cons action rest ih =>
    have h := step_correct signed action
    simp only [run, h.2, ih h.1]

def probe : Query :=
  let minimum : Tick := ⟨tMin, by decide⟩
  ⟨minimum, 0, minimum, none⟩

/-- One read and a one-slot, non-staging request reconstruct the code. -/
def probes : List Action := [.read, .reserve probe none]

def reconstruct : List Answer → Option Code
  | [.head head, .reservation reply] => some ⟨head, reply.map (fun a => (a.time, a.reusable))⟩
  | _ => none

theorem probe_decodes (s : View) : reconstruct (s.run probes) = some s.code := by
  have bounds := earliest_range s.clock
  simp only [probes, View.run, View.step, run, step, reconstruct, View.wave, probe,
    assign, finish_step (Int.le_refl tMin), Int.max_eq_right bounds.1, Query.fits, View.code, encode]
  simp [finish, bounds.1]
  grind

/-- Equality of these two answers is sufficient for all future commands. -/
theorem futures_iff {s t : View} (hs : s.Signed) (ht : t.Signed) :
    (∀ actions, s.run actions = t.run actions) ↔ s.code = t.code := by
  constructor
  · intro same
    exact Option.some.inj ((probe_decodes s).symm.trans
      ((congrArg reconstruct (same probes)).trans (probe_decodes t)))
  · intro eq actions
    rw [← run_correct hs, ← run_correct ht, eq]

/-- Every sufficient representation must recover this code. Its write
    function sees the whole view, its reader only the retained state. -/
theorem necessary {S : Type} (write : View → S) (read : S → List Action → List Answer)
    (correct : ∀ s, s.Signed → ∀ actions, read (write s) actions = s.run actions) :
    ∃ recover : S → Option Code, ∀ s, s.Signed → recover (write s) = some s.code := by
  refine ⟨fun x => reconstruct (read x probes), ?_⟩
  intro s signed
  simp only [correct s signed, probe_decodes]

/-- A trailing control affects reuse even at the same observed head and
    ordering clock. Once a gap exists its length is immaterial here. -/
theorem trailing_controls :
    let view := fun v => (⟨⟨v, 7⟩, 4, none, none⟩ : View)
    (view 2).head = (view 4).head ∧ (view 2).clock = (view 4).clock ∧
    (view 2).wave probe = some ⟨5, 8, some 7, false⟩ ∧
    (view 4).wave probe = some ⟨5, 8, some 7, true⟩ ∧
    ∀ actions, (view 2).run actions = (view 3).run actions := by
  dsimp only
  refine ⟨rfl, rfl, rfl, rfl, (futures_iff ?_ ?_).mpr rfl⟩ <;>
    apply signed_of_bounds <;> first | decide | intro t hit; cases hit

end RTDB.Writer.Frontier
