import RTDB.Log.Contract
import Logkeeper.KeyHome
import RTDB.Reclaim.CheckpointReplayClosure
import RTDB.Reclaim.CheckpointSourceHandoff
import RTDB.Reclaim.ReplicaTrimAdmission
import RTDB.Reclaim.Safety
import RTDB.Reclaim.SwapFloor

namespace RTDB.Reclaim

def TrimSafe (s : State) (through : Position) : Prop :=
  ∀ pos, 0 < pos → pos ≤ through → ¬ s.reach (.pos pos)

private noncomputable def maxPrefix (safe : Nat → Prop) : Nat → Nat
  | 0 => 0
  | n + 1 => by
    classical
    exact if safe (n + 1) then n + 1 else maxPrefix safe n

private theorem maxPrefix_safe (safe : Nat → Prop) (zero : safe 0) (n : Nat) :
    safe (maxPrefix safe n) := by
  classical
  induction n with
  | zero => exact zero
  | succ n ih =>
    by_cases h : safe (n + 1)
    · simp [maxPrefix, h]
    · simpa [maxPrefix, h] using ih

private theorem maxPrefix_max (safe : Nat → Prop) (n t : Nat) (bounded : t ≤ n)
    (eligible : safe t) : t ≤ maxPrefix safe n := by
  classical
  induction n with
  | zero => simpa [maxPrefix] using bounded
  | succ n ih =>
    by_cases h : safe (n + 1)
    · simpa [maxPrefix, h] using bounded
    · have ne : t ≠ n + 1 := fun same => h (same ▸ eligible)
      have lo : t ≤ n := by omega
      simpa [maxPrefix, h] using ih lo

noncomputable def trimBound (s : State) : Position := maxPrefix (TrimSafe s) s.head

theorem trim_bound_safe (s : State) : TrimSafe s (trimBound s) := by
  exact maxPrefix_safe (TrimSafe s)
    (fun n positive zero => False.elim (Nat.not_lt_zero 0 (Nat.lt_of_lt_of_le positive zero))) s.head

theorem trim_bound_max {s : State} {through : Position} (applied : through ≤ s.head)
    (safe : TrimSafe s through) : through ≤ trimBound s :=
  maxPrefix_max (TrimSafe s) s.head through applied safe

def recoverySuffix (through : Position) (suffix : Option Position) : Prop :=
  suffix = some (through + 1)

structure ClosureComplete (s : State) (id : RootId) (checkpoint : Position) : Prop where
  root : ∃ value ckpt, s.live id value ∧ value.owner = .recovery ckpt ∧
    recoverySuffix checkpoint value.target.suffix ∧ s.known value.target

theorem recovery_suffix_reached {s : State} {id : RootId} {checkpoint p : Position}
    (complete : ClosureComplete s id checkpoint) (later : checkpoint < p)
    (applied : p ≤ s.head) : s.reach (.pos p) := by
  obtain ⟨root, _, live, _, suffix, _⟩ := complete.root
  apply Reach.seed
  exact Or.inr (Or.inr ⟨id, root, live, Or.inr (Or.inr ⟨checkpoint + 1, p, suffix, rfl, Nat.succ_le_of_lt later, applied⟩)⟩)

theorem recovery_not_trimmed {s : State} {id : RootId} {checkpoint p : Position}
    (complete : ClosureComplete s id checkpoint) (later : checkpoint < p) (applied : p ≤ s.head) :
    ¬ p ≤ trimBound s := by
  intro trimmed
  exact trim_bound_safe s p (Nat.lt_of_le_of_lt (Nat.zero_le checkpoint) later) trimmed (recovery_suffix_reached complete later applied)

theorem trim_bound_iff {s : State} {through : Position} (applied : through ≤ s.head) :
    through ≤ trimBound s ↔ TrimSafe s through :=
  ⟨fun bound p pos le => trim_bound_safe s p pos (Nat.le_trans le bound), trim_bound_max applied⟩

private theorem maxPrefix_le (safe : Nat → Prop) (n : Nat) : maxPrefix safe n ≤ n := by
  induction n with
  | zero => exact Nat.le_refl _
  | succ n ih =>
    rw [maxPrefix]
    split
    · exact Nat.le_refl _
    · exact Nat.le_succ_of_le ih

/-- The bound never passes the applied head. -/
theorem trim_bound_le_head (s : State) : trimBound s ≤ s.head := maxPrefix_le _ _

/-- An empty tail also has a bound. At head the limit comes from the
applied history itself. Earlier, the first suffix position witnesses it. -/
theorem replacement_bound {s : State} {id : RootId} {cut : Position}
    (complete : ClosureComplete s id cut) (applied : cut ≤ s.head) :
    trimBound s = cut ↔ TrimSafe s cut := by
  constructor
  · intro eq
    exact (trim_bound_iff applied).mp (Nat.le_of_eq eq.symm)
  · intro safe
    refine Nat.le_antisymm ?_ (trim_bound_max applied safe)
    have bound : trimBound s ≤ s.head := maxPrefix_le _ _
    exact Nat.le_of_not_gt fun later =>
      recovery_not_trimmed complete later bound (Nat.le_refl _)

theorem suffix_blocker {s : State} {id : RootId} {root : Root} {after through : Position}
    (live : s.live id root) (suffix : root.target.suffix = some (after + 1))
    (later : after < through) (applied : through ≤ s.head) : ¬ TrimSafe s through := by
  intro safe
  exact safe through (Nat.lt_of_le_of_lt (Nat.zero_le _) later) (Nat.le_refl _)
    (.seed (.inr (.inr ⟨id, root, live, .inr (.inr ⟨after + 1, through, suffix,
      rfl, Nat.succ_le_of_lt later, applied⟩)⟩)))

def replayTarget (after : Nat) : Target := ⟨[], none, some (after + 1)⟩

/-- A fresh session can acquire the recovery suffix without a new
safety premise. Every additional seed was already reached by recovery. -/
theorem reacquire {s : State} {id cut : Nat} (basis : ClosureComplete s id cut)
    (inv : s.inv) (floor : s.floor ≤ cut) (session : Incarnation) (fresh : RootId)
    (active : s.ended (.session session) = none) (unused : s.roots fresh = none)
    (free : s.released fresh = none) :
    let root : Root := ⟨.session session, replayTarget cut⟩
    let next : State := { s with roots := put fresh (some root) s.roots }
    apply s none (.retain (.session session) fresh (replayTarget cut)) = .ok next ∧
    next.live fresh root ∧ Subset next.reach s.reach := by
  intro root next
  have covered : Subset (s.expand (replayTarget cut)) s.reach := by
    intro x h
    rcases h with direct | ⟨_, _, impossible, _⟩ | ⟨first, p, start, rfl, lo, hi⟩
    · cases x <;> simp [State.explicitName, replayTarget] at direct
    · cases impossible
    · have firstEq : cut + 1 = first := Option.some.inj start
      exact recovery_suffix_reached basis (by rw [← firstEq] at lo; exact lo) hi
  have valid : (replayTarget cut).valid s := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    have eq : cut + 1 = p := Option.some.inj same
    exact eq ▸ Nat.lt_succ_of_le floor
  exact ⟨held_targets_admit s (.session session) fresh _ none inv active unused free valid
    rfl (by intro h; cases h) covered, ⟨put_here _ _ _, active, free⟩,
    retain_subset (owner := .session session) (id := fresh) covered⟩

/-- Asking for the deleted interval again fails at admission, even with
a new identifier and a live session. -/
theorem stale_reacquire {s : State} {after : Nat} (past : after < s.floor)
    (session : Incarnation) (fresh : RootId) (active : s.ended (.session session) = none)
    (unused : s.roots fresh = none) (free : s.released fresh = none) :
    apply s none (.retain (.session session) fresh (replayTarget after)) = .error .belowFloor := by
  have invalid : ¬ (replayTarget after).valid s :=
    fun valid => Nat.not_lt_of_ge (Nat.succ_le_of_lt past) (valid.1 _ rfl)
  simp [apply, Op.fenced, Op.writerOnly, draft, active, unused, free, invalid]

namespace Replacement

/-- One decoded leaf image, its exact cut and its post-cut replay range.
The competing reader starts at birth. No other roots or supplied edges. -/
def recoveryRoot (image : RTDB.Core.ObjectName) (cut : Nat) : Root :=
  ⟨.recovery cut, ⟨[.obj image], some ⟨cut, some cut⟩, some (cut + 1)⟩⟩

def reader : Root := ⟨.hold 1, ⟨[], none, some 1⟩⟩

def atHead (image : RTDB.Core.ObjectName) (cut head : Nat) : State where
  database := image.incarnation
  graph := ⟨fun x => if x = .obj image then some [] else none, fun _ _ => False⟩
  supplied := fun _ _ => False
  born := fun x => x = .obj image
  allocations := fun _ => none
  roots := fun id => if id = 0 then some (recoveryRoot image cut)
    else if id = 1 then some reader else none
  ended := fun _ => none
  released := fun _ => none
  dropped := fun _ => False
  granted := fun _ => False
  dead := fun _ => False
  head := head
  floor := 0
  cutFloor := 0
  epoch := some 1

def dropReader (s : State) : State :=
  { s with released := put 1 (some .released) s.released }

def held (image : RTDB.Core.ObjectName) (cut : Nat) := atHead image cut cut
def released (image : RTDB.Core.ObjectName) (cut : Nat) := dropReader (held image cut)
def compacted (image : RTDB.Core.ObjectName) (cut : Nat) : State :=
  { released image cut with floor := cut }

private def allowed (image : RTDB.Core.ObjectName) (cut : Nat) (x : Name) : Prop :=
  x = .obj image ∨ (∃ n, x = .cut ⟨image.incarnation, n⟩) ∨ ∃ n, x = .pos n ∧ cut < n

variable (image : RTDB.Core.ObjectName) (cut head : Nat)

private theorem follows (x y : Name) (hx : allowed image cut x)
    (edge : (atHead image cut head).edges x y) : allowed image cut y := by
  have link : chain head x y := by
    have empty : ¬ (atHead image cut head).graph.edges x y := by
      by_cases same : x = .obj image <;> simp [Graph.edges, atHead, same]
    have source : (atHead image cut head).graph.edges x y ∨ False ∨ chain head x y := by
      cases y <;> first | exact edge | exact edge.2
    exact (source.resolve_left empty).resolve_left id
  obtain ⟨n, rfl, rfl, _⟩ := link
  rcases hx with impossible | ⟨_, impossible⟩ | ⟨p, eq, lo⟩
  · cases impossible
  · cases impossible
  · cases eq
    exact .inr (.inr ⟨_, rfl, Nat.lt_succ_of_lt lo⟩)

private theorem expanded (x : Name)
    (hx : (atHead image cut head).expand (recoveryRoot image cut).target x) :
    allowed image cut x := by
  rcases hx with direct | ⟨_, n, _, rfl, _⟩ | ⟨first, n, start, rfl, lo, _⟩
  · left
    cases x <;> simp [State.explicitName, recoveryRoot] at direct
    subst direct; rfl
  · exact .inr (.inl ⟨n, rfl⟩)
  · have eq : cut + 1 = first := Option.some.inj start
    exact .inr (.inr ⟨n, rfl, by rw [← eq] at lo; exact lo⟩)

private theorem complete :
    ClosureComplete (dropReader (atHead image cut head)) 0 cut := by
  refine ⟨⟨recoveryRoot image cut, cut, ⟨rfl, rfl, rfl⟩, rfl, rfl, ?_⟩⟩
  intro x reached
  rcases closure_least (expanded image cut head) (follows image cut head) x reached with
    rfl | ⟨n, rfl⟩ | ⟨n, rfl, _⟩
  · exact .inr (.inr (.inr (by simp [dropReader, atHead])))
  · exact .inr (.inl ⟨n, rfl⟩)
  · exact .inl ⟨n, rfl⟩

private theorem cleared : TrimSafe (dropReader (atHead image cut head)) cut := by
  let s := dropReader (atHead image cut head)
  have seeds : Subset s.seeds (allowed image cut) := by
    intro x seed
    rcases seed with rfl | ⟨_, _, producer, impossible, _⟩ | ⟨id, root, live, target⟩
    · exact .inr (.inl ⟨head, rfl⟩)
    · cases impossible
    · have only : id = 0 ∧ root = recoveryRoot image cut := by
        by_cases zero : id = 0
        · subst id
          exact ⟨rfl, (Option.some.inj live.1).symm⟩
        · by_cases one : id = 1
          · subst id
            have bad := live.2.2
            cases bad
          · have bad := live.1
            simp [s, dropReader, atHead, zero, one] at bad
      rw [only.2] at target
      exact expanded image cut head x target
  intro p _ hi reached
  rcases closure_least seeds (follows image cut head) _ reached with
    impossible | ⟨_, impossible⟩ | ⟨n, eq, lo⟩
  · cases impossible
  · cases impossible
  · cases eq
    exact Nat.not_lt_of_ge hi lo

/-- The recovery root's target is known over this graph. Reader censuses
built on the same graph inherit it, so their recovery root is complete. -/
theorem recovery_known :
    (dropReader (atHead image cut head)).known (recoveryRoot image cut).target := by
  obtain ⟨r, _, live, _, _, k⟩ := (complete image cut head).root
  have same : recoveryRoot image cut = r := Option.some.inj live.1
  subst r
  exact k

/-- Release changes only the reader record. Any control records appended
after publication are still in the live recovery range. -/
theorem retirement_tail (positive : 0 < cut) (applied : cut ≤ head) :
    let before := atHead image cut head
    let after := dropReader before
    apply before none (.release 1 .released) = .ok after ∧
    ¬ TrimSafe before cut ∧ trimBound after = cut ∧
    ClosureComplete { after with floor := cut } 0 cut ∧
    ({ after with floor := cut } : State).inv := by
  intro before after
  have basis := complete image cut head
  have safe := cleared image cut head
  refine ⟨?_, suffix_blocker (s := before) (id := 1) (root := reader) (after := 0)
    ⟨rfl, rfl, rfl⟩ rfl positive applied,
    (replacement_bound basis applied).mpr safe, ⟨basis.root⟩,
    ⟨fun _ _ h => h.elim id id, safe, fun _ h => h⟩⟩
  refine apply_of_draft (s := before) (after := after) (epoch := none)
    (op := .release 1 .released) rfl ?_ ⟨fun _ _ h => h.elim id id, ?_, fun _ h => h⟩ ?_
  · simp [draft, before, after, dropReader, atHead]
  · exact fun p pos hi => (Nat.not_lt_of_ge hi pos).elim
  · intro _
    obtain ⟨root, ckpt, live, owner, _, known⟩ := basis.root
    exact ⟨0, root, ckpt, live, owner, known⟩

theorem retirement (positive : 0 < cut) :
    apply (held image cut) none (.release 1 .released) = .ok (released image cut) ∧
    ¬ TrimSafe (held image cut) cut ∧ trimBound (released image cut) = cut ∧
    ClosureComplete (compacted image cut) 0 cut ∧ (compacted image cut).inv :=
  retirement_tail image cut cut positive (Nat.le_refl _)

/-- The same compacted graph admits a new suffix reader from the cut
and rejects a new request for position one. Both use a fresh name.
The original catalog remains reached after reacquisition. -/
theorem second_reader (positive : 0 < cut) (applied : cut ≤ head) :
    let s : State := { dropReader (atHead image cut head) with floor := cut }
    let owner := Owner.session image.incarnation
    apply s none (.retain owner 2 (replayTarget 0)) = .error .belowFloor ∧
    ∃ next, apply s none (.retain owner 2 (replayTarget cut)) = .ok next ∧
      next.live 2 ⟨owner, replayTarget cut⟩ ∧ next.reach (.obj image) ∧
      ∀ p, cut < p → p ≤ head → next.reach (.pos p) := by
  intro s owner
  obtain ⟨_, _, _, basis, inv⟩ := retirement_tail image cut head positive applied
  obtain ⟨ok, live, _⟩ := reacquire basis inv (Nat.le_refl _) image.incarnation 2 rfl rfl rfl
  refine ⟨stale_reacquire (s := s) positive image.incarnation 2 rfl rfl rfl,
    _, ok, live, ?_, ?_⟩
  · exact .seed (.inr (.inr ⟨0, recoveryRoot image cut, ⟨rfl, rfl, rfl⟩,
      .inl List.mem_cons_self⟩))
  · intro p lo hi
    exact .seed (.inr (.inr ⟨2, _, live, .inr (.inr ⟨cut + 1, p, rfl, rfl, lo, hi⟩)⟩))

/-- Even deleting just the first record while the original hold remains
breaks the invariant. The same fresh session loses an enabled request.
The counterfactual floor update is deliberately not a legal Step. -/
theorem first_loss (positive : 0 < cut) (applied : cut ≤ head) :
    let s := atHead image cut head
    let early : State := { s with floor := 1 }
    let ask := Op.retain (.session image.incarnation) 2 (replayTarget 0)
    s.inv ∧ trimBound s = 0 ∧ ¬ early.inv ∧
    (∃ next, apply s none ask = .ok next) ∧ apply early none ask = .error .belowFloor := by
  intro s early ask
  have inv : s.inv :=
    ⟨fun _ _ h => h.elim id id, fun _ pos hi => (Nat.not_lt_of_ge hi pos).elim,
      fun _ h => h⟩
  have blocked : ¬ TrimSafe s 1 :=
    suffix_blocker (s := s) (id := 1) (root := reader) (after := 0)
      ⟨rfl, rfl, rfl⟩ rfl (by decide) (Nat.le_trans positive applied)
  have zero : trimBound s = 0 := by
    have none : ¬ 1 ≤ trimBound s := fun pos =>
      blocked ((trim_bound_iff (s := s) (through := 1) (Nat.le_trans positive applied)).mp pos)
    exact Nat.eq_zero_of_le_zero (Nat.le_of_lt_succ (Nat.lt_of_not_ge none))
  have covered : Subset (s.expand (replayTarget 0)) s.reach :=
    fun _ h => .seed (.inr (.inr ⟨1, reader, ⟨rfl, rfl, rfl⟩, h⟩))
  have valid : (replayTarget 0).valid s := by
    simp [Target.valid, replayTarget, s, atHead]
  exact ⟨inv, zero, fun bad => blocked bad.2.1,
    ⟨_, held_targets_admit s (.session image.incarnation) 2 _ none inv rfl rfl rfl
      valid rfl (by intro h; cases h) covered⟩,
    stale_reacquire (s := early) (after := 0) (by exact Nat.zero_lt_succ 0)
      image.incarnation 2 rfl rfl rfl⟩

/-- Inclusive replica floors. The earlier floor is itself reached by authorization
and completion, and the old reader enters before the new publication. -/
def predecessor (prior : Nat) : ReplicaTrimAdmission.State Nat :=
  ⟨prior, prior, prior, fun _ => none⟩

def waiting (prior cut : Nat) : ReplicaTrimAdmission.State Nat :=
  { ReplicaTrimAdmission.setHold (predecessor prior) 1 (some prior) with checkpoint := cut }

def unpinned (prior cut : Nat) := ReplicaTrimAdmission.setHold (waiting prior cut) 1 none

def authorized (prior cut : Nat) : ReplicaTrimAdmission.State Nat :=
  { unpinned prior cut with authorized := cut }

def finished (prior cut : Nat) : ReplicaTrimAdmission.State Nat :=
  { authorized prior cut with floor := max prior cut }

private theorem prior_reachable (prior : Nat) : ReplicaTrimAdmission.Reachable (predecessor prior) := by
  let published : ReplicaTrimAdmission.State Nat := { ReplicaTrimAdmission.initial with checkpoint := prior }
  have pub : ReplicaTrimAdmission.Reachable published :=
    .next .start (.publish _ prior (Nat.zero_le _))
  have auth := pub.next (.authorize published prior (Nat.zero_le _) (Nat.le_refl _)
    (by intro _ _ held; cases held))
  have done := auth.next (.complete _ prior (Nat.le_refl _))
  simpa [published, ReplicaTrimAdmission.initial, predecessor] using done

/-- Single decoded image projection at the applied head. Reader 1 enters
before the writer retains the checkpoint. No release is pre-recorded. -/
def staged (image : RTDB.Core.ObjectName) (prior cut head : Nat) : State :=
  { atHead image cut head with roots := fun _ => none, floor := (predecessor prior).floor }

def reading (image : RTDB.Core.ObjectName) (prior cut head : Nat) : State :=
  let s := staged image prior cut head
  { s with roots := put 1 (some ⟨.session image.incarnation, replayTarget prior⟩) s.roots }

def pinned (image : RTDB.Core.ObjectName) (prior cut head : Nat) : State :=
  let s := reading image prior cut head
  { s with roots := put 0 (some (recoveryRoot image cut)) s.roots }

def drained (image : RTDB.Core.ObjectName) (prior cut head : Nat) :=
  dropReader (pinned image prior cut head)

def installed (image : RTDB.Core.ObjectName) (prior cut head : Nat) : State :=
  { drained image prior cut head with floor := (finished prior cut).floor }

theorem pin_safe (image : RTDB.Core.ObjectName) (prior cut head : Nat)
    (advance : prior ≤ cut) : TrimSafe (pinned image prior cut head) prior := by
  let s := pinned image prior cut head
  have seeds : Subset s.seeds (allowed image prior) := by
    intro x seed
    rcases seed with rfl | ⟨_, _, producer, impossible, _⟩ | ⟨id, root, live, target⟩
    · exact .inr (.inl ⟨head, rfl⟩)
    · cases impossible
    · have value := live.1
      by_cases zero : id = 0
      · subst id
        have eq : recoveryRoot image cut = root := Option.some.inj value
        rw [← eq] at target
        rcases expanded image cut head x target with obj | c | ⟨n, same, lo⟩
        · exact .inl obj
        · exact .inr (.inl c)
        · exact .inr (.inr ⟨n, same, Nat.lt_of_le_of_lt advance lo⟩)
      · by_cases one : id = 1
        · subst id
          have eq : (⟨.session image.incarnation, replayTarget prior⟩ : Root) = root :=
            Option.some.inj value
          rw [← eq] at target
          rcases target with direct | ⟨_, _, bad, _⟩ | ⟨first, p, start, rfl, lo, _⟩
          · cases x <;> simp [State.explicitName, replayTarget] at direct
          · cases bad
          · have firstEq : prior + 1 = first := Option.some.inj start
            exact .inr (.inr ⟨p, rfl, Nat.lt_of_succ_le (by rw [← firstEq] at lo; exact lo)⟩)
        · simp [s, pinned, reading, staged, put, zero, one] at value
  intro p _ hi reached
  rcases closure_least seeds (follows image prior head) _ reached with
    impossible | ⟨_, impossible⟩ | ⟨n, eq, lo⟩
  · cases impossible
  · cases impossible
  · cases eq
    exact Nat.not_lt_of_ge hi lo

private theorem drained_safe (image : RTDB.Core.ObjectName) (prior cut head : Nat) :
    TrimSafe (drained image prior cut head) cut := by
  let s := drained image prior cut head
  have seeds : Subset s.seeds (dropReader (atHead image cut head)).seeds := by
    intro x seed
    rcases seed with h | h | ⟨id, root, live, target⟩
    · exact .inl h
    · exact .inr (.inl h)
    · by_cases zero : id = 0
      · subst id
        exact .inr (.inr ⟨0, root, live, target⟩)
      · by_cases one : id = 1
        · subst id
          have bad := live.2.2
          cases bad
        · have bad := live.1
          simp [s, drained, dropReader, pinned, reading, staged, put, zero, one] at bad
  exact fun p pos hi h => cleared image cut head p pos hi
    (closure_mono (fun _ _ edge => edge) seeds _ h)

/-- A second live suffix root, including a history hold or fork, independently
caps the bound. Its owner need not be the reader that just left. -/
theorem remaining_pin {s : State} {id : RootId} {root : Root} {first : Nat}
    (live : s.live id root) (suffix : root.target.suffix = some first)
    (positive : 0 < first) (applied : first ≤ s.head) : trimBound s < first := by
  apply Nat.lt_of_not_ge
  intro passed
  exact trim_bound_safe s first positive passed (.seed (.inr (.inr
    ⟨id, root, live, .inr (.inr ⟨first, first, suffix, rfl, Nat.le_refl _, applied⟩)⟩)))

structure Handoff (image : RTDB.Core.ObjectName) (prior cut head : Nat) : Prop where
  enter : apply (staged image prior cut head) none
    (.retain (.session image.incarnation) 1 (replayTarget prior)) = .ok (reading image prior cut head)
  retain : apply (reading image prior cut head) (some 1)
    (.retain (.recovery cut) 0 (recoveryRoot image cut).target) = .ok (pinned image prior cut head)
  heldBound : trimBound (pinned image prior cut head) = prior
  release : apply (pinned image prior cut head) none (.release 1 .released) =
    .ok (drained image prior cut head)
  releasedBound : trimBound (drained image prior cut head) = cut
  waitingReach : ReplicaTrimAdmission.Reachable (waiting prior cut)
  blocked : ¬ ReplicaTrimAdmission.mayAuthorize (waiting prior cut) cut
  leave : ReplicaTrimAdmission.Step (waiting prior cut) (unpinned prior cut)
  authorize : ReplicaTrimAdmission.Step (unpinned prior cut) (authorized prior cut)
  completeTrim : ReplicaTrimAdmission.Step (authorized prior cut) (finished prior cut)
  completed : ReplicaTrimAdmission.Reachable (finished prior cut)
  floor : (finished prior cut).floor = cut
  stale : apply (installed image prior cut head) none
    (.retain (.session image.incarnation) 2 (replayTarget prior)) = .error .belowFloor
  acquire : ∃ next, apply (installed image prior cut head) none
    (.retain (.session image.incarnation) 2 (replayTarget cut)) = .ok next ∧
    next.live 2 ⟨.session image.incarnation, replayTarget cut⟩ ∧ next.reach (.obj image) ∧
    ∀ p, cut < p → p ≤ head → next.reach (.pos p)

theorem handoff (image : RTDB.Core.ObjectName) (prior cut head : Nat)
    (advance : prior < cut) (applied : cut ≤ head) : Handoff image prior cut head := by
  let a := staged image prior cut head
  let b := reading image prior cut head
  let c := pinned image prior cut head
  let d := drained image prior cut head
  let e := installed image prior cut head
  let root := recoveryRoot image cut
  let owner := Owner.session image.incarnation
  have known : a.known root.target := by
    obtain ⟨r, _, live, _, _, k⟩ := (complete image cut head).root
    have same : root = r := Option.some.inj live.1
    subst r
    exact k
  have held := pin_safe image prior cut head (Nat.le_of_lt advance)
  have included : Subset b.seeds c.seeds := by
    intro x h
    rcases h with h | h | ⟨id, r, live, target⟩
    · exact .inl h
    · exact .inr (.inl h)
    · by_cases one : id = 1
      · subst id
        exact .inr (.inr ⟨1, r, live, target⟩)
      · have bad := live.1
        simp [b, reading, staged, put, one] at bad
  have bInv : b.inv := by
    refine ⟨fun _ _ h => h.elim id id, ?_, fun _ h => h⟩
    exact fun p pos hi h => held p pos hi (closure_mono (fun _ _ edge => edge) included _ h)
  have noRecovery : ¬ a.recovery := by
    rintro ⟨_, _, _, live, _⟩
    have bad := live.1
    cases bad
  have enter : apply a none (.retain owner 1 (replayTarget prior)) = .ok b := by
    have valid : (replayTarget prior).valid a := by
      simp [Target.valid, replayTarget, a, staged, predecessor]
    refine apply_of_draft rfl ?_ bInv (fun h => (noRecovery h).elim)
    have active : a.ended owner = none := rfl
    have fresh : a.roots 1 = none := rfl
    have free : a.released 1 = none := rfl
    have ordinary : recoveryOwner owner = false := rfl
    simp [draft, active, fresh, free, valid, ordinary] <;> rfl
  have valid : root.target.valid b := by
    refine ⟨?_, ?_, ?_⟩
    · intro p same
      have eq : cut + 1 = p := Option.some.inj same
      exact eq ▸ Nat.lt_succ_of_le (Nat.le_of_lt advance)
    · intro cs same
      have eq : (⟨cut, some cut⟩ : Cuts) = cs := Option.some.inj same
      subst cs
      exact ⟨Nat.zero_le _, applied, fun hi h => by
        have sameHi : cut = hi := Option.some.inj h
        subst hi
        exact ⟨Nat.le_refl _, applied⟩⟩
    · intro x member
      have eq : x = .obj image := List.mem_singleton.mp member
      subst x
      exact ⟨rfl, fun h => h.elim id id⟩
  have recovery : completeRecovery b root.target := ⟨known, by simp [root, recoveryRoot], cut, rfl, rfl⟩
  have cInv : c.inv := ⟨fun _ _ h => h.elim id id, held, fun _ h => h⟩
  have retain : apply b (some 1) (.retain (.recovery cut) 0 root.target) = .ok c := by
    refine apply_of_draft rfl ?_ cInv (fun _ => ⟨0, root, cut, ⟨rfl, rfl, rfl⟩, rfl, known⟩)
    have active : b.ended (.recovery cut) = none := rfl
    have fresh : b.roots 0 = none := rfl
    have free : b.released 0 = none := rfl
    simp [draft, active, fresh, free, valid, recoveryOwner, recovery] <;> rfl
  have cap : trimBound c < prior + 1 :=
    remaining_pin (s := c) (id := 1) (root := ⟨owner, replayTarget prior⟩)
      ⟨rfl, rfl, rfl⟩ rfl (Nat.zero_lt_succ _) (Nat.le_trans advance applied)
  have bound : trimBound c = prior :=
    Nat.le_antisymm (Nat.le_of_lt_succ cap) (trim_bound_max (Nat.le_trans (Nat.le_of_lt advance) applied) held)
  have safe := drained_safe image prior cut head
  have dInv : d.inv := ⟨fun _ _ h => h.elim id id,
    fun p pos hi => safe p pos (Nat.le_trans hi (Nat.le_of_lt advance)), fun _ h => h⟩
  have release : apply c none (.release 1 .released) = .ok d := by
    refine apply_of_draft rfl ?_ dInv (fun _ => ⟨0, root, cut, ⟨rfl, rfl, rfl⟩, rfl, known⟩)
    simp [draft, c, d, drained, dropReader, pinned, reading, staged, atHead, put]
  have basis : ClosureComplete d 0 cut :=
    ⟨⟨root, cut, ⟨rfl, rfl, rfl⟩, rfl, rfl, known⟩⟩
  have exactBound := (replacement_bound basis applied).mpr safe
  have waitReach : ReplicaTrimAdmission.Reachable (waiting prior cut) :=
    ((prior_reachable prior).next (.acquire _ 1 prior rfl (Nat.le_refl _) (Nat.le_refl _))).next
      (.publish _ cut (Nat.le_of_lt advance))
  have blocked : ¬ ReplicaTrimAdmission.mayAuthorize (waiting prior cut) cut :=
    fun ok => Nat.not_le_of_lt advance (ok 1 prior rfl)
  have leave : ReplicaTrimAdmission.Step (waiting prior cut) (unpinned prior cut) := .release _ 1
  have auth : ReplicaTrimAdmission.Step (unpinned prior cut) (authorized prior cut) := by
    refine .authorize _ cut (Nat.le_of_lt advance) (Nat.le_refl _) ?_
    intro reader lowest h
    by_cases same : reader = 1 <;>
      simp [unpinned, waiting, ReplicaTrimAdmission.setHold, predecessor, same] at h
  have done : ReplicaTrimAdmission.Step (authorized prior cut) (finished prior cut) :=
    .complete _ cut (Nat.le_refl _)
  have floor : e.floor = cut := Nat.max_eq_right (Nat.le_of_lt advance)
  have eInv : e.inv := by
    refine ⟨dInv.1, ?_, dInv.2.2⟩
    intro p pos hi
    rw [floor] at hi
    exact safe p pos hi
  have installedBasis : ClosureComplete e 0 cut :=
    ⟨⟨root, cut, ⟨rfl, rfl, rfl⟩, rfl, rfl, known⟩⟩
  obtain ⟨ok, live, _⟩ := reacquire installedBasis eInv (Nat.le_of_eq floor) image.incarnation 2 rfl rfl rfl
  refine ⟨enter, retain, bound, release, exactBound, waitReach, blocked, leave, auth, done,
    ((waitReach.next leave).next auth).next done, floor,
    stale_reacquire (s := e) (after := prior) (by rw [floor]; exact advance)
      image.incarnation 2 rfl rfl rfl, _, ok, live, ?_, ?_⟩
  · exact .seed (.inr (.inr ⟨0, root, ⟨rfl, rfl, rfl⟩, .inl List.mem_cons_self⟩))
  · intro p lo hi
    exact .seed (.inr (.inr ⟨2, _, live, .inr (.inr ⟨cut + 1, p, rfl, rfl, lo, hi⟩)⟩))

/-- The same reader can leave successfully while a distinct installed hold
continues to require the very first position. No second empty census. -/
theorem overlapping_hold {image : RTDB.Core.ObjectName} {prior cut head : Nat}
    (path : Handoff image prior cut head) (advance : prior < cut) (applied : cut ≤ head) :
    let s := pinned image prior cut head
    let hold : Root := ⟨.hold 3, replayTarget prior⟩
    ∃ both after, apply s (some 1) (.retain hold.owner 3 hold.target) = .ok both ∧
      apply both none (.release 1 .released) = .ok after ∧
      after.released 1 = some .released ∧ after.live 3 hold ∧ trimBound after = prior := by
  intro s hold
  let both := { s with roots := put 3 (some hold) s.roots }
  let after := dropReader both
  have inv : s.inv := (apply_sound path.retain).1
  have valid : hold.target.valid s := by
    simp [Target.valid, hold, replayTarget, s, pinned, reading, staged, predecessor]
  have covered : Subset (s.expand hold.target) s.reach :=
    fun _ h => .seed (.inr (.inr ⟨1, ⟨.session image.incarnation, replayTarget prior⟩,
      ⟨rfl, rfl, rfl⟩, h⟩))
  have takeHold : apply s (some 1) (.retain hold.owner 3 hold.target) = .ok both :=
    held_targets_admit s hold.owner 3 hold.target (some 1) inv rfl rfl rfl valid rfl
      (by intro h; cases h) covered
  have subset : Subset after.seeds both.seeds := by
    intro x h
    rcases h with h | h | ⟨id, root, live, expandedTarget⟩
    · exact .inl h
    · exact .inr (.inl h)
    · exact .inr (.inr ⟨id, root, ⟨live.1, live.2.1, rfl⟩, expandedTarget⟩)
  have bothInv := (apply_sound takeHold).1
  have safe : TrimSafe after prior :=
    fun p pos hi h => bothInv.2.1 p pos hi (closure_mono (fun _ _ edge => edge) subset _ h)
  have leave : apply both none (.release 1 .released) = .ok after := by
    refine apply_of_draft rfl ?_ ⟨fun _ _ h => h.elim id id, safe, fun _ h => h⟩ ?_
    · simp [draft, after, dropReader, both, s, pinned, reading, staged, atHead, put]
    · intro _
      obtain ⟨r, ckpt, live, own, _, known⟩ := (complete image cut head).root
      exact ⟨0, r, ckpt, ⟨live.1, live.2.1, rfl⟩, own, known⟩
  have live : after.live 3 hold := ⟨rfl, rfl, rfl⟩
  have cap := remaining_pin (first := prior + 1) live rfl (Nat.zero_lt_succ _)
    (Nat.le_trans advance applied)
  exact ⟨both, after, takeHold, leave, rfl, live, Nat.le_antisymm (Nat.le_of_lt_succ cap)
    (trim_bound_max (Nat.le_trans (Nat.le_of_lt advance) applied) safe)⟩

/-- A new session need not equal the object producer. The replica already
rejects the old start between authorization and completion. The graph
changes floor only at the projection of completion, between two Builds. -/
theorem Handoff.successor {image : RTDB.Core.ObjectName} {prior cut head : Nat}
    (path : Handoff image prior cut head) (advance : prior < cut) (session : Incarnation) :
    let s := installed image prior cut head
    let owner := Owner.session session
    Build (staged image prior cut head) (drained image prior cut head) ∧
    (authorized prior cut).floor = prior ∧
    ¬ ReplicaTrimAdmission.mayAcquire (authorized prior cut) prior ∧
    ReplicaTrimAdmission.Reachable (ReplicaTrimAdmission.setHold (finished prior cut) 2 (some cut)) ∧
    apply s none (.retain owner 2 (replayTarget prior)) = .error .belowFloor ∧
    ∃ next, apply s none (.retain owner 2 (replayTarget cut)) = .ok next ∧
      Build s next ∧ next.database = image.incarnation ∧ next.floor = cut ∧
      next.live 2 ⟨owner, replayTarget cut⟩ ∧ next.reach (.obj image) ∧
      Subset next.reach s.reach ∧ ∀ p, cut < p → p ≤ head → next.reach (.pos p) := by
  intro s owner
  let a := staged image prior cut head
  let b := reading image prior cut head
  have seeds : Subset a.seeds b.seeds := by
    intro x h
    rcases h with h | h | ⟨_, _, live, _⟩
    · exact .inl h
    · exact .inr (.inl h)
    · have impossible := live.1
      cases impossible
  have first : a.inv := by
    refine ⟨fun _ _ h => h.elim id id, ?_, fun _ h => h⟩
    intro p pos hi h
    exact (apply_sound path.enter).1.2.1 p pos hi (closure_mono (fun _ _ edge => edge) seeds _ h)
  have built : Build a (drained image prior cut head) :=
    .next (.next (.next (.start first) ⟨_, _, path.enter⟩) ⟨_, _, path.retain⟩) ⟨_, _, path.release⟩
  have floor : s.floor = cut := path.floor
  have inv : s.inv := by
    refine ⟨fun _ _ h => h.elim id id, ?_, fun _ h => h⟩
    intro p pos hi
    rw [floor, ← path.releasedBound] at hi
    exact trim_bound_safe (drained image prior cut head) p pos hi
  have basis : ClosureComplete s 0 cut := by
    obtain ⟨r, ckpt, live, own, suffix, known⟩ := (complete image cut head).root
    exact ⟨⟨r, ckpt, ⟨live.1, live.2.1, rfl⟩, own, suffix, known⟩⟩
  obtain ⟨ok, live, subset⟩ := reacquire basis inv (Nat.le_of_eq floor) session 2 rfl rfl rfl
  refine ⟨built, rfl, Nat.not_le_of_lt advance,
    path.completed.next (.acquire _ 2 cut rfl (Nat.le_refl _) (Nat.le_refl _)),
    stale_reacquire (s := s) (after := prior) (by rw [floor]; exact advance) session 2 rfl rfl rfl,
    _, ok, .next (.start inv) ⟨_, _, ok⟩, rfl, floor, live, ?_, subset, ?_⟩
  · exact .seed (.inr (.inr ⟨0, recoveryRoot image cut, ⟨rfl, rfl, rfl⟩, .inl List.mem_cons_self⟩))
  · intro p lo hi
    exact .seed (.inr (.inr ⟨2, _, live, .inr (.inr ⟨cut + 1, p, rfl, rfl, lo, hi⟩)⟩))

end Replacement

theorem authenticated_checkpoint_dependencies {s : State} {id : RootId} {root : Root}
    {image : RTDB.Core.ObjectName} {required : Names} (live : s.live id root)
    (imagePinned : .obj image ∈ root.target.names)
    (complete : ∀ name, required name → Reach s.edges (· = .obj image) name) :
    Subset required s.reach := by
  intro name member
  have pin : s.reach (.obj image) :=
    .seed (Or.inr (Or.inr ⟨id, root, live, Or.inl imagePinned⟩))
  exact closure_least
    (edges := s.edges) (closed := s.reach)
    (fun x (here : x = .obj image) => here.symm ▸ pin)
    (fun _ _ reaches edge => .edge reaches edge) name (complete name member)

theorem authenticated_replay_dependencies {s : State} {id : RootId} {root : Root}
    {checkpoint : Position} {image : RTDB.Core.ObjectName}
    {baseReads : Names} {tailReads : Position → Names}
    (complete : ClosureComplete s id checkpoint) (live : s.live id root)
    (imagePinned : .obj image ∈ root.target.names)
    (baseEdges : ∀ name, baseReads name → Reach s.edges (· = .obj image) name)
    (tailEdges : ∀ position, checkpoint < position → position ≤ s.head →
      ∀ name, tailReads position name → Reach s.edges (· = .pos position) name) :
    Subset (fun name => baseReads name ∨
      ∃ position, checkpoint < position ∧ position ≤ s.head ∧ tailReads position name) s.reach := by
  intro name required
  rcases required with inBase | ⟨position, later, applied, inTail⟩
  · exact authenticated_checkpoint_dependencies live imagePinned baseEdges name inBase
  · have retained := recovery_suffix_reached complete later applied
    exact closure_least (edges := s.edges) (closed := s.reach)
      (fun x (here : x = .pos position) => here.symm ▸ retained)
      (fun _ _ reaches edge => .edge reaches edge) name (tailEdges position later applied name inTail)

theorem active_recovery_survives_trim {s : State} {id : RootId} {checkpoint : Position}
    (complete : ClosureComplete s id checkpoint) (inv : s.inv)
    (inHistory : checkpoint < s.head) : s.floor ≤ checkpoint := by
  apply Classical.byContradiction
  intro passed
  have reached := recovery_suffix_reached (p := checkpoint + 1) complete
    (Nat.lt_succ_self checkpoint) (Nat.succ_le_of_lt inHistory)
  have past := Nat.succ_le_of_lt (Nat.lt_of_not_ge passed)
  exact inv.2.1 (checkpoint + 1) (Nat.zero_lt_succ _) past reached

def sourceCode (coord : RTDB.Core.Coord) : Nat :=
  (coord.t - RTDB.Core.tMin).toNat * 18446744073709551616 + coord.ord

private theorem mixed_radix_order {atime btime : Int} {aord bord : Nat}
    (aOrdinal : aord < 18446744073709551616) (bOrdinal : bord < 18446744073709551616) :
    atime < btime ∨ atime = btime ∧ aord < bord ↔
      atime * 18446744073709551616 + aord < btime * 18446744073709551616 + bord := by
  omega

theorem source_code_order {a b : RTDB.Core.Coord}
    (aTime : RTDB.Core.tMin ≤ a.t) (bTime : RTDB.Core.tMin ≤ b.t)
    (aOrdinal : a.ord < 18446744073709551616) (bOrdinal : b.ord < 18446744073709551616) :
    a < b ↔ sourceCode a < sourceCode b := by
  change (a.t < b.t ∨ a.t = b.t ∧ a.ord < b.ord) ↔ _
  have code (coord : RTDB.Core.Coord) (time : RTDB.Core.tMin ≤ coord.t) :
      (sourceCode coord : Int) = (coord.t - RTDB.Core.tMin) * 18446744073709551616 + coord.ord := by
    simp [sourceCode, Int.toNat_of_nonneg (Int.sub_nonneg.mpr time)]
  have timeEq : a.t - RTDB.Core.tMin = b.t - RTDB.Core.tMin ↔ a.t = b.t := by
    constructor
    · intro shifted
      simpa using congrArg (· + RTDB.Core.tMin) shifted
    · intro equal
      rw [equal]
  rw [← @Int.ofNat_lt (sourceCode a) (sourceCode b), code a aTime, code b bTime]
  simpa only [Int.sub_lt_sub_right_iff, timeEq] using
    mixed_radix_order (atime := a.t - RTDB.Core.tMin) (btime := b.t - RTDB.Core.tMin) aOrdinal bOrdinal

def trimBoundSrc (resolved firstReached : Option Nat) : Option Nat :=
  resolved.bind fun watermark =>
    match firstReached with
    | none => some watermark
    | some 0 => none
    | some (Nat.succ before) => some (min watermark before)

theorem trim_bound_src_safe {resolved firstReached : Option Nat} {through : Nat}
    (allowed : trimBoundSrc resolved firstReached = some through) :
    (∃ watermark, resolved = some watermark ∧ through ≤ watermark) ∧
      ∀ retained, firstReached = some retained → through < retained := by
  cases resolved with
  | none => simp [trimBoundSrc] at allowed
  | some watermark =>
    cases firstReached with
    | none =>
      simp [trimBoundSrc] at allowed
      subst through
      exact ⟨⟨watermark, rfl, Nat.le_refl _⟩, by simp⟩
    | some retained =>
      cases retained with
      | zero => simp [trimBoundSrc] at allowed
      | succ before =>
        simp [trimBoundSrc] at allowed
        subst through
        refine ⟨⟨watermark, rfl, Nat.min_le_left _ _⟩, ?_⟩
        intro retained same
        have eq := Option.some.inj same
        subst retained
        exact Nat.lt_succ_of_le (Nat.min_le_right _ _)


def resolvedSourceTrimBound (resolved : Nat) (firstRequired : Option Nat) : Option Nat :=
  trimBoundSrc (some resolved) firstRequired

theorem retained_trie_payload_is_reached {s : State} {id : RootId} {root : Root}
    {image : RTDB.Core.ObjectName} {tries : List (CheckpointReplayClosure.Trie Name)}
    {trie : CheckpointReplayClosure.Trie Name} (live : s.live id root)
    (imagePinned : .obj image ∈ root.target.names)
    (complete : ∀ file ∈ CheckpointReplayClosure.closure tries, Reach s.edges (· = .obj image) file)
    (recorded : trie ∈ tries) (required : CheckpointReplayClosure.payloadRequired trie) :
    s.reach trie.data ∧ s.reach trie.metadata := by
  have capturedReach : Subset (· ∈ CheckpointReplayClosure.closure tries) s.reach :=
    authenticated_checkpoint_dependencies live imagePinned complete
  have both := CheckpointReplayClosure.a_required_payload_keeps_both_files recorded required
  exact ⟨capturedReach _ both.1, capturedReach _ both.2⟩

theorem retained_trie_artefact_is_reached {s : State} {id : RootId} {root : Root}
    {image : RTDB.Core.ObjectName} {tries : List (CheckpointReplayClosure.Trie Name)}
    {trie : CheckpointReplayClosure.Trie Name} {file : Name} (live : s.live id root)
    (imagePinned : .obj image ∈ root.target.names)
    (complete : ∀ file ∈ CheckpointReplayClosure.closure tries, Reach s.edges (· = .obj image) file)
    (recorded : trie ∈ tries) (usable : trie.state ≠ .garbage) (attached : file ∈ trie.artefacts) :
    s.reach file := by
  have capturedReach : Subset (· ∈ CheckpointReplayClosure.closure tries) s.reach :=
    authenticated_checkpoint_dependencies live imagePinned complete
  exact capturedReach _ (CheckpointReplayClosure.a_usable_member_keeps_its_artefact recorded usable attached)

end RTDB.Reclaim

namespace RTDB.Reclaim.Residual

/-- A durable residual intent projects one key from the CAS-merged lease record.
A missing region, transient failure or live key supplies no tombstone. -/
inductive Wait where
  | pending
  | untilTime (deadline : Nat)
  deriving DecidableEq

open Logkeeper.KeyHome

/-- The final pair of successful reads for this path, after the keeper
answer. A fresh primary recheck may follow the secondary. An interrupted
observation, damaged replica or pre-answer sample cannot settle the probe. -/
def retirementAfter (run : Run) (answer : Nat) : Option (Nat × Nat) → Bool
  | none => false
  | some (p, s) => decide (answer ≤ p ∧ answer ≤ s ∧
      observeVerdict ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .retired)

example (run : Run) (answer : Nat) : ¬ retirementAfter run answer none := by
  simp [retirementAfter]

theorem retirement_after_read {run : Run} {answer p s : Nat}
    (seen : retirementAfter run answer (some (p, s))) :
    answer ≤ p ∧ answer ≤ s ∧ (run.h p).primary = .retired ∧
      bothBucketsRetired (run.h s) = true := by
  simp only [retirementAfter, decide_eq_true_eq] at seen
  obtain ⟨hp, hs, pair⟩ := seen
  obtain ⟨clean, primary, secondary⟩ := (observe_retired_iff_both_retired _).mp pair
  exact ⟨hp, hs, primary, (bothBucketsRetired_iff _).mpr
    ⟨clean, run.secondary_retired_implies_primary_retired s secondary, secondary⟩⟩

/-- A delayed primary refusal cannot release a still-live secondary. -/
theorem partial_probe_waits {run : Run} {answer p s : Nat}
    (partialCopy : (run.h s).secondary ≠ .retired) :
    ¬ retirementAfter run answer (some (p, s)) := by
  intro seen
  exact partialCopy ((bothBucketsRetired_iff _).mp (retirement_after_read seen).2.2.2).2.2

def reopen (run : Run) (answer : Nat) (samples : Option (Nat × Nat))
    (previous upper duration : Nat) : Wait :=
  if retirementAfter run answer samples then .untilTime (max previous (upper + duration)) else .pending

/-- The prior attempt may have lost its reply across a split. The retry
reads only this generation's primary. After a successful follow a second
restart can still fail to read a damaged secondary. A successful fresh
pair starts the lease wait, even if a different sender landed the copy. -/
theorem interrupted_reopen {run : Run} {p s retry done answer a b : Nat}
    (seen : observeVerdict ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .unsettled)
    (later : p ≤ retry) (follow : Followed run retry done)
    (restart : done ≤ answer) (first : answer ≤ a) (second : answer ≤ b)
    (previous upper duration : Nat) :
    reopen run answer (some (a, b)) previous upper duration =
      if (run.h b).damaged then .pending else .untilTime (max previous (upper + duration)) := by
  have terminalAt := run.interrupted_retirement seen later
  have primary := (follow.erased terminalAt (Nat.le_trans restart first)).1
  have secondary := (follow.erased terminalAt (Nat.le_trans restart second)).2
  cases damage : (run.h b).damaged <;>
    simp [reopen, retirementAfter, first, second, primary, secondary, damage, observeVerdict]

/-- Split the distinct pending row at a continuously registered identity.
Indices are initial predecessors, successors, final predecessors, committed
bypasses and newly introduced predecessors. The split is at the winning
CAS, even if its answer is lost. A retry in place, failed prefix match,
uncommitted write or restart leaves both lists unchanged (zero steps).
A crossing can come from an older scan or a non-Unsettled sample. Rotating
ahead ++ [target] ++ passed to the back puts exactly suffix before ahead. -/
inductive LeaseRounds : List Nat → List Nat → List Nat → Nat → Nat → Prop where
  | stop (ahead behind) : LeaseRounds ahead behind ahead 0 0
  | append {ahead behind finalAhead n debt} (id : Nat)
      (rest : LeaseRounds ahead (behind ++ [id]) finalAhead n debt) :
      LeaseRounds ahead behind finalAhead n debt
  | settle {ahead behind : List Nat} {finalAhead n debt} (keep : Nat → Bool)
      (rest : LeaseRounds (ahead.filter keep) (behind.filter keep) finalAhead n debt) :
      LeaseRounds ahead behind finalAhead n debt
  | rotate {served ahead behind finalAhead n debt} (unsettled : Nat → Bool)
      (full : (List.filter unsettled served).length = 16)
      (rest : LeaseRounds ahead (behind ++ served) finalAhead n debt) :
      LeaseRounds (served ++ ahead) behind finalAhead (n + 1) debt
  | cross {ahead passed suffix finalAhead : List Nat} {n debt}
      (rest : LeaseRounds (suffix ++ ahead) passed finalAhead n debt) :
      LeaseRounds ahead (passed ++ suffix) finalAhead n (suffix.length + debt)

theorem lease_bypass_cost {ahead behind finalAhead n debt}
    (steps : LeaseRounds ahead behind finalAhead n debt) :
    finalAhead.length + 16 * n ≤ ahead.length + debt := by
  induction steps with
  | stop => simp
  | append _ _ ih => exact ih
  | settle keep _ ih =>
    exact Nat.le_trans ih (Nat.add_le_add_right (List.length_filter_le keep _) _)
  | rotate unsettled full _ ih =>
    have spent := Nat.le_trans (Nat.le_of_eq full.symm) (List.length_filter_le unsettled _)
    rw [List.length_append]
    omega
  | cross _ ih =>
    rw [List.length_append] at ih
    omega

private theorem in_budget (ahead tail : List Nat) (target limit : Nat)
    (room : ahead.length < limit) : target ∈ (ahead ++ target :: tail).take limit := by
  induction ahead generalizing limit with
  | nil =>
    cases limit with
    | zero => omega
    | succ n => simp
  | cons x xs ih =>
    cases limit with
    | zero => omega
    | succ n =>
      simp only [List.length_cons] at room
      exact List.mem_cons.mpr (.inr (ih n (by omega)))

theorem three_bypasses_suffice {ahead behind finalAhead : List Nat}
    (capacity : ahead.length + 1 + behind.length ≤ 64)
    (steps : LeaseRounds ahead behind finalAhead 3 0) :
    finalAhead.length < 16 := by
  have := lease_bypass_cost steps
  omega

/-- The scan indexes one returned observation per distinct registration.
Missing or inaccessible probes never spend a follow slot. -/
def needsFollow (run : Run) : Option (Nat × Nat) → Bool
  | none => false
  | some (p, s) => decide (observeVerdict
      ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .unsettled)

/-- The scan's Unsettled arm polls once before spending the slot.
Neither Pending nor the eventual result is an input to the next step. -/
def firstPolls (eligible : Nat → Bool) : List Nat → Nat → List Nat
  | [], _ => []
  | id :: rest, slots =>
    if eligible id then
      match slots with
      | 0 => []
      | n + 1 => id :: firstPolls eligible rest n
    else firstPolls eligible rest slots

theorem firstPolls_eq (eligible : Nat → Bool) (ids : List Nat) (slots : Nat) :
    firstPolls eligible ids slots = (ids.filter eligible).take slots := by
  induction ids generalizing slots with
  | nil => simp [firstPolls]
  | cons id rest ih =>
    cases h : eligible id <;> cases slots <;> simp [firstPolls, h, ih]

/-- Each skipped predecessor refunds one slot. Interruptions before a
winning rotation consume turns but buy no rank. There is no bound on
tail arrivals or on the number of pending provider responses. -/
theorem lease_selection {ahead behind finalAhead rotations debt}
    (steps : LeaseRounds ahead behind finalAhead rotations debt)
    (eligible : Nat → Bool) (target : Nat) (tail : List Nat) (fresh : eligible target = true)
    (budget : ahead.length + debt < 16 * (rotations + 1) +
      (finalAhead.length - (finalAhead.filter eligible).length)) :
    target ∈ ((finalAhead ++ target :: tail).filter eligible).take 16 := by
  have cost := lease_bypass_cost steps
  have bound := List.length_filter_le eligible finalAhead
  rw [List.filter_append, List.filter_cons_of_pos fresh]
  exact in_budget _ _ _ _ (by omega)

/-- Read at a scan boundary after processing a probe and before the next
one. Unvisited names and unavailable pairs have no sample. The dispatch
equation projects the inline first poll, independent of any return or
of the number of calls observed. Cancellation inside a step earns no
such boundary for that step. -/
def LeaseRead (runs : Nat → Address → Run) (db : Nat) (key : Address)
    (row : Nat → Nat → Option (List Nat)) (samples : Nat → Nat → Nat → Option (Nat × Nat))
    (calls : Nat → Nat → List (Nat × Nat))
    (read finish : Nat) : Prop :=
  ∃ ahead behind finalAhead tail rotations debt a b,
    row db read = some (finalAhead ++ key.path :: tail) ∧
    (finalAhead ++ key.path :: tail).Nodup ∧ (finalAhead ++ key.path :: tail).length ≤ 64 ∧
    LeaseRounds ahead behind finalAhead rotations debt ∧
    samples db read key.path = some (a, b) ∧ read ≤ a ∧ read ≤ b ∧ a ≤ finish ∧ b ≤ finish ∧
    (calls db read).map Prod.fst =
      firstPolls (fun id => needsFollow (runs db ⟨key.home, id⟩) (samples db read id))
        (finalAhead ++ key.path :: tail) 16 ∧
    ahead.length + debt < 16 * (rotations + 1) +
      (finalAhead.length - (finalAhead.filter fun id =>
        needsFollow (runs db ⟨key.home, id⟩) (samples db read id)).length) ∧
    ∀ id t, (id, t) ∈ calls db read → read ≤ t ∧ t ≤ finish ∧
      (id = key.path → a ≤ t ∧ b ≤ t)

def LeaseScan (runs : Nat → Address → Run) (db : Nat) (key : Address)
    (row : Nat → Nat → Option (List Nat)) (samples : Nat → Nat → Nat → Option (Nat × Nat))
    (calls : Nat → Nat → List (Nat × Nat)) (polled : Nat → Address → Nat → Prop)
    (start finish : Nat) : Prop :=
  ∃ read, start ≤ read ∧ LeaseRead runs db key row samples calls read finish ∧
    ∀ id t, (id, t) ∈ calls db read → polled db ⟨key.home, id⟩ t

theorem LeaseScan.attempt {runs : Nat → Address → Run} {db start finish : Nat} {key : Address}
    {row : Nat → Nat → Option (List Nat)} {samples : Nat → Nat → Nat → Option (Nat × Nat)}
    {calls : Nat → Nat → List (Nat × Nat)} {polled : Nat → Address → Nat → Prop}
    (scan : LeaseScan runs db key row samples calls polled start finish)
    (fresh : ∀ a b, start ≤ a → start ≤ b → a ≤ finish → b ≤ finish →
      needsFollow (runs db key) (some (a, b)) = true) :
    ∃ t, start ≤ t ∧ t ≤ finish ∧ polled db key t := by
  obtain ⟨read, began, evidence, port⟩ := scan
  obtain ⟨ahead, behind, finalAhead, tail, rotations, debt, a, b,
    _, _, _, steps, pair, ha, hb, ea, eb, dispatch, paid, observed⟩ := evidence
  let eligible := fun id => needsFollow (runs db ⟨key.home, id⟩) (samples db read id)
  have yes : eligible key.path = true := by
    unfold eligible
    rw [pair]
    exact fresh a b (by omega) (by omega) ea eb
  have selected : key.path ∈ (calls db read).map Prod.fst := by
    rw [dispatch, firstPolls_eq]
    exact lease_selection steps eligible key.path tail yes paid
  obtain ⟨⟨id, t⟩, member, same⟩ := List.mem_map.mp selected
  change id = key.path at same
  subst id
  obtain ⟨after, last, _⟩ := observed key.path t member
  exact ⟨t, by omega, last, port key.path t member⟩

/-- A nonempty read after a move can pay one call without inheriting
a single predecessor, bypass or poll from the old pool. -/
theorem first_named_poll (runs : Nat → Address → Run) (db t : Nat) (key : Address)
    (fresh : needsFollow (runs db key) (some (t, t)) = true) :
    LeaseScan runs db key (fun _ _ => some [key.path]) (fun _ _ _ => some (t, t))
      (fun _ _ => [(key.path, t)]) (fun d k u => d = db ∧ k = key ∧ u = t) t t := by
  cases key
  refine ⟨t, Nat.le_refl _, ?_, ?_⟩
  · refine ⟨[], [], [], [], 0, 0, t, t, rfl, by simp, by simp, .stop [] [], rfl,
      Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, ?_, by simp, ?_⟩
    · simp [firstPolls_eq, fresh]
    · intro id u entry
      simp only [List.mem_singleton, Prod.mk.injEq] at entry
      rw [entry.2]
      simp
  · intro id u entry
    simp only [List.mem_singleton, Prod.mk.injEq] at entry
    simp [entry.1, entry.2]

/-- Prefix replay after cancellation, or sorting the row on each read,
leaves the seventeenth address out on every invocation. -/
example (invocations : Nat) :
    ∀ batch ∈ List.replicate invocations ((List.range 17).take 16), 16 ∉ batch := by
  intro batch selected
  induction invocations with
  | zero => simp at selected
  | succ n ih =>
    rw [List.replicate_succ] at selected
    rcases List.mem_cons.mp selected with same | tail
    · subst batch
      decide
    · exact ih tail

/-- No number of restarts with a strict prefix buys the missing call. -/
example (runs : Nat → Address → Run) (db start finish : Nat) (key : Address)
    (row : Nat → Nat → Option (List Nat)) (samples : Nat → Nat → Nat → Option (Nat × Nat))
    (polled : Nat → Address → Nat → Prop)
    (fresh : ∀ a b, start ≤ a → start ≤ b → a ≤ finish → b ≤ finish →
      needsFollow (runs db key) (some (a, b)) = true) :
    ¬ LeaseScan runs db key row samples (fun _ _ => []) polled start finish := by
  intro scan
  have empty : LeaseScan runs db key row samples (fun _ _ => []) (fun _ _ _ => False) start finish := by
    obtain ⟨read, began, evidence, _⟩ := scan
    exact ⟨read, began, evidence, by simp⟩
  obtain ⟨_, _, _, impossible⟩ := empty.attempt fresh
  exact impossible

def discharged (lower : Nat) : Wait → Prop
  | .pending => False
  | .untilTime deadline => deadline ≤ lower

theorem restart_release {run : Run} {answer previous upper duration lower : Nat}
    {samples : Option (Nat × Nat)}
    (release : discharged lower (reopen run answer samples previous upper duration)) :
    (∃ p s, samples = some (p, s) ∧ answer ≤ p ∧ answer ≤ s ∧
      (run.h p).primary = .retired ∧ bothBucketsRetired (run.h s) = true) ∧
      previous ≤ lower ∧ upper + duration ≤ lower := by
  unfold reopen at release
  split at release
  · rename_i seen
    refine ⟨?_, ?_⟩
    · cases samples with
      | none => simp [retirementAfter] at seen
      | some pair =>
        obtain ⟨p, s⟩ := pair
        exact ⟨p, s, rfl, retirement_after_read seen⟩
    · change max previous (upper + duration) ≤ lower at release
      omega
  · exact False.elim release

/-- The outstanding lease began before regional confirmation. The witnessed
upper bound is sampled after confirmation, including on a restarted pass. -/
theorem cached_key_expired {run : Run} {answer previous upper duration lower start : Nat}
    {samples : Option (Nat × Nat)} (issued : start ≤ upper)
    (release : discharged lower (reopen run answer samples previous upper duration)) :
    start + duration ≤ lower :=
  Nat.le_trans (Nat.add_le_add_right issued duration) (restart_release release).2.2

example (run : Run) : ¬ discharged 100 (reopen run 0 none 0 1 4) := by
  simp [reopen, retirementAfter, discharged]

example (run : Run) (cuts : Option (Nat × Nat)) (seen : retirementAfter run 0 cuts) :
    ¬ discharged 4 (reopen run 0 cuts 0 1 4) ∧ discharged 5 (reopen run 0 cuts 0 1 4) := by
  simp [reopen, seen, discharged]

/-- Consume the authenticated successor links in order. Segment identities
remain distinct when several predecessors contribute zero positions. -/
def reaches (predecessor : Nat → Option Nat) (parent : Nat) : Nat → List Nat → Prop
  | head, [] => head = parent
  | head, next :: rest =>
    head ≠ parent ∧ predecessor head = some next ∧ reaches predecessor parent next rest

theorem same_walk {pred : Nat → Option Nat} {parent head : Nat} {left right : List Nat}
    (a : reaches pred parent head left) (b : reaches pred parent head right) :
    left = right := by
  induction left generalizing head right with
  | nil =>
    cases right with
    | nil => rfl
    | cons y ys => exact False.elim (b.1 a)
  | cons x xs ih =>
    cases right with
    | nil => exact False.elim (a.1 b)
    | cons y ys =>
      have same : x = y := Option.some.inj (a.2.1.symm.trans b.2.1)
      subst y
      exact congrArg (List.cons x) (ih a.2.2 b.2.2)

example : reaches (fun n => some (n - 1)) 1 3 [2, 1] := by simp [reaches]
example : ¬ reaches (fun n => some (n - 1)) 1 3 [1] := by simp [reaches]

/-- A settled journal path must contain each authenticated link even when no
position distinguishes it from the next. The list excludes the head. -/
theorem journal_cannot_skip {pred : Nat → Option Nat} {parent head : Nat}
    {full journal : List Nat} (walk : reaches pred parent head full)
    (tile : reaches pred parent head journal) {id : Nat} (needed : id ∈ full) :
    id ∈ journal := by
  rw [← same_walk walk tile]
  exact needed

/-- A cold key may still be cached by any member reading an older root. -/
theorem every_reader_expired {run : Run} {answer previous upper duration lower : Nat}
    {samples : Option (Nat × Nat)}
    (readers : List Nat) (bounded : ∀ start ∈ readers, start ≤ upper)
    (release : discharged lower (reopen run answer samples previous upper duration)) :
    ∀ start ∈ readers, start + duration ≤ lower := by
  intro start member
  exact cached_key_expired (bounded start member) release

/-- Count intervening writes to this unsealed lease row, starting at zero.
Only an executed atomic store comparison records counts at GET and at
comparison. A sealed refusal, failed store or pre-send crash has no such
entry. A committed write with a lost reply still has one.
The counts are proof coordinates, never a comparison of opaque tags.
After the first match there is no obligation to issue more operations. -/
def LeaseWindow (attempt : Nat → Option (Nat × Nat)) : Prop :=
  ∀ i, i < 8 →
    (∀ j, j < i → ∃ read current, attempt j = some (read, current) ∧ read < current) →
    ∃ read current, attempt i = some (read, current) ∧ read ≤ current ∧ current < 8 ∧
      ∀ j earlier last, j < i → attempt j = some (earlier, last) → last ≤ read

theorem lease_window_match {attempt : Nat → Option (Nat × Nat)} (window : LeaseWindow attempt) :
    ∃ i < 8, (∃ tag, attempt i = some (tag, tag)) ∧
      ∀ j < i, ∃ read current, attempt j = some (read, current) ∧ read < current := by
  apply Classical.byContradiction
  intro missed
  have conflict : ∀ i, i < 8 → ∃ read current, attempt i = some (read, current) ∧
      read < current ∧ i < current ∧ current < 8 := by
    intro i
    induction i using Nat.strongRecOn with
    | ind i ih =>
      intro inside
      have prior : ∀ j < i, ∃ a b, attempt j = some (a, b) ∧ a < b := by
        intro j before
        obtain ⟨a, b, call, stale, _⟩ := ih j before (by omega)
        exact ⟨a, b, call, stale⟩
      obtain ⟨read, current, sent, ordered, bounded, serial⟩ := window i inside prior
      have stale : read < current := by
        have ne : read ≠ current := by
          intro same
          subst current
          exact missed ⟨i, inside, ⟨read, sent⟩, prior⟩
        omega
      refine ⟨read, current, sent, stale, ?_, bounded⟩
      by_cases zero : i = 0
      · omega
      obtain ⟨a, b, call, _, spent, _⟩ := ih (i-1) (by omega) (by omega)
      have := serial (i-1) a b (by omega) call
      omega
  obtain ⟨_, _, _, _, spent, bounded⟩ := conflict 7 (by decide)
  omega

/-- Sample the queue after enqueue, then independently at each FIFO pop
under the database permit. The wait may add wakes before even the first
pop. A directory bypass uses the actual LIST answer behind a different
head and consumes no FIFO rank. Times refer to the owner of the turn,
with a continuous FIFO incarnation from enqueue through the last pop. -/
def IdleWake (run : Run) (db start scan : Nat) (selected : Nat → Nat) (queued : Nat → List Nat)
    (directory : Nat → Option (Nat × Option Nat)) : Prop :=
  let fifo := fun hit =>
    ∃ (ahead behind extra : List Nat) (turn : Nat → Nat),
      queued hit = ahead ++ db :: behind ∧ (queued hit).Nodup ∧
      hit ≤ turn 0 ∧ turn ahead.length = scan ∧
      queued (turn 0) = queued hit ++ extra ∧
      (∀ i ≤ ahead.length, (queued (turn i)).Nodup ∧ (i < ahead.length → turn i < turn (i+1))) ∧
      Idle.pops (fun i => queued (turn i)) (fun i => selected (turn i)) (ahead.length + 1)
  (∃ hit, start ≤ hit ∧ hit ≤ scan ∧ fifo hit) ∨
    ∃ (n : Nat) (lower atRead : Nat → Nat) (answer : Nat → Option Nat) (keys : Nat → Nat → Prop),
      (∀ i j, i < j → j < n → atRead i < atRead j) ∧
      (∀ i < n, start ≤ atRead i ∧ atRead i ≤ scan ∧ lower i ≤ 2^128 ∧
        directory (atRead i) = some (lower i, answer i) ∧
        ((run.h (atRead i)).primary = .retired → keys i db) ∧
        Idle.firstName (keys i) (lower i) (answer i) ∧ lower (i+1) = Idle.seek (answer i)) ∧
      Idle.distance db (lower 0) < Idle.distance db (lower n) + n ∧
      (∀ i < n, answer i = some db → ∃ enqueue, atRead i ≤ enqueue ∧ enqueue ≤ scan ∧
        (fifo enqueue ∨
          ∃ front rest, queued enqueue = front :: rest ∧ (front :: rest).Nodup ∧
            front ≠ selected scan ∧ selected scan ∈ rest ∧ answer i = some (selected scan)))

theorem IdleWake.selected_db {run : Run} {db start scan : Nat} {selected : Nat → Nat} {queued : Nat → List Nat}
    {directory : Nat → Option (Nat × Option Nat)} (wake : IdleWake run db start scan selected queued directory)
    (installed : (run.h start).primary = .retired) : selected scan = db := by
  dsimp only [IdleWake] at wake
  have serve (hit : Nat) (ahead behind extra : List Nat) (turn : Nat → Nat)
      (snapshot : queued hit = ahead ++ db :: behind) (last : turn ahead.length = scan)
      (first : queued (turn 0) = queued hit ++ extra)
      (steps : Idle.pops (fun i => queued (turn i)) (fun i => selected (turn i)) (ahead.length + 1)) :
      selected scan = db := by
    rw [← last]
    exact Idle.admitted_head ahead (behind ++ extra) db (fun i => queued (turn i)) (fun i => selected (turn i))
      (by simpa [snapshot, List.append_assoc] using first) steps
  rcases wake with ⟨hit, _, _, ahead, behind, extra, turn, snapshot, _, _, last, first, _, steps⟩ |
    ⟨n, lower, atRead, answer, keys, _, reads, enough, admit⟩
  · exact serve hit ahead behind extra turn snapshot last first steps
  · by_cases hit : ∃ i < n, answer i = some db
    · obtain ⟨i, hi, found⟩ := hit
      obtain ⟨enqueue, _, _, branch⟩ := admit i hi found
      rcases branch with
        ⟨ahead, behind, extra, turn, snapshot, _, _, last, first, _, steps⟩ |
        ⟨_, _, _, _, _, _, direct⟩
      · exact serve enqueue ahead behind extra turn snapshot last first steps
      · exact Option.some.inj (direct.symm.trans found)
    have decreases : ∀ i ≤ n, Idle.distance db (lower i) + i ≤ Idle.distance db (lower 0) := by
      intro i
      induction i with
      | zero => intro _; simp
      | succ i ih =>
        intro hi
        have prev := ih (by omega)
        obtain ⟨later, _, bounded, _, physical, read, step⟩ := reads i (by omega)
        have kept := run.primary_advances later
        rw [installed] at kept
        have dec := Idle.directory_miss bounded (physical kept.retained) read
          (fun found => hit ⟨i, by omega, found⟩)
        rw [step]
        omega
    have := decreases n (Nat.le_refl _)
    omega

/-- A new wake before admission and a failing predecessor requeued
after it both stay behind the target. -/
theorem queue_at_hit :
    Idle.pops (fun i => if i = 0 then [3,7,8] else [7,8,3])
      (fun i => if i = 0 then 3 else 7) 2 := by
  intro i hi
  by_cases zero : i = 0
  · subst i
    exact ⟨[7,8], rfl, fun _ => ⟨[3], rfl⟩⟩
  · have one : i = 1 := by omega
    subst i
    exact ⟨[8,3], rfl, fun h => by omega⟩

/-- Repeated restart before the first successful directory answer leaves
an empty FIFO, even if a primary landed just after the previous LIST. -/
example (run : Run) (db start scan : Nat) (selected : Nat → Nat) :
    ¬ IdleWake run db start scan selected (fun _ => []) (fun _ => none) := by
  intro wake
  dsimp only [IdleWake] at wake
  rcases wake with ⟨_, _, _, ahead, behind, _, _, empty, _⟩ | ⟨n, lower, atRead, answer, keys, _, reads, enough, _⟩
  · simp at empty
  cases n with
  | zero => simp at enough
  | succ n => cases (reads 0 (Nat.zero_lt_succ n)).2.2.2.1

/-- A DB turn comes from this worker's FIFO, a direct discovery, or the
history of the durable directory register. In the last case count changes
in storage order, with listing and actual permit grant linked by time.
The discovery CAS follows the DB turn, even if the answer is lost. -/
def DatabaseTurn (run : Run) (db start scan : Nat) (selected : Nat → Nat)
    (queued : Nat → List Nat) (directory : Nat → Option (Nat × Option Nat)) : Prop :=
  IdleWake run db start scan selected queued directory ∨
  ∃ (n : Nat) (lower sampled listed grant fuel : Nat → Nat) (answer : Nat → Option Nat)
    (applied : Nat → Bool) (keys : Nat → Nat → Prop),
    (∀ i < n, lower (i+1) = Idle.install (lower i) (sampled i) (answer i) (fuel i) (applied i)) ∧
    (∀ i < n, lower i ≠ lower (i+1) →
      start ≤ listed i ∧ sampled i ≤ 2^128 ∧
      ((run.h (listed i)).primary = .retired → keys i db) ∧
      Idle.firstName (keys i) (sampled i) (answer i)) ∧
    Idle.distance db (lower 0) < Idle.distance db (lower n) + Idle.moves lower n ∧
    (∀ i < n, directory (listed i) = some (sampled i, answer i) ∧
      ∀ d, (Idle.directoryTurn (answer i) (fuel i)).1 = some d →
        listed i ≤ grant i ∧ selected (grant i) = d ∧ (d = db → grant i = scan))

theorem DatabaseTurn.selected_db {run : Run} {db start scan : Nat} {selected : Nat → Nat}
    {queued : Nat → List Nat} {directory : Nat → Option (Nat × Option Nat)}
    (turn : DatabaseTurn run db start scan selected queued directory)
    (installed : (run.h start).primary = .retired) : selected scan = db := by
  rcases turn with wake | ⟨n, lower, sampled, listed, grant, fuel, answer, applied, keys,
    cuts, faithful, enough, actual⟩
  · exact wake.selected_db installed
  obtain ⟨i, hi, _, dispatched⟩ := Idle.restart_service run db start n installed lower sampled
    listed answer fuel applied keys cuts faithful enough
  obtain ⟨_, same, last⟩ := (actual i hi).2 db dispatched
  rw [← last rfl]
  exact same

/-- None indexes shared transitions in storage order, including siblings
and lost replies. Some worker indexes only that incarnation's local
admitted turns, including failed pages and disjoint shared responses.
The LIST seek can differ from the local frontier. A terminal page
starting earlier may cover it before the cursor write returns. Never splice
local frontiers across workers or into the shared cursor chain. -/
def IdleWindow (runs : Nat → Address → Run) (db : Nat) (key : Address)
    (directory : Nat → Option (Nat × Option Nat)) (queued : Nat → List Nat) (selected : Nat → Nat)
    (pages : Nat → Nat → (c : Nat) → Option (Discovery c))
    (effective : Option Nat → Nat → Nat → Option (Nat × Nat × Nat))
    (polled : Nat → Address → Nat → Prop) (start finish : Nat) : Prop :=
  (∃ (n : Nat) (scan commit cursor fuel : Nat → Nat) (page : ∀ i, Discovery (cursor i)),
    (∀ i < n, start ≤ scan i ∧ scan i ≤ commit i ∧ commit i ≤ finish ∧
      DatabaseTurn (runs db key) db start (scan i) selected queued directory ∧
      pages (selected (scan i)) (scan i) (cursor i) = some (page i) ∧
      effective none db (commit i) = some (scan i, cursor i, cursor (i+1))) ∧
    (∀ i j, i < j → j < n → scan i ≠ scan j ∧ commit i < commit j) ∧
    (∀ i < n, ((runs db key).h (scan i)).primary = .retired → cursor i ≤ key.path →
      (key, none) ∈ (page i).raw ++ (page i).rest ∨
      (key, some 4) ∈ (page i).raw ++ (page i).rest) ∧
    (∀ i < n, (Sweep.dispatch (page i).next (page i).selected (fuel i)).2 =
      some (cursor (i+1))) ∧
    (∀ i < n, ∀ id ∈ (Sweep.dispatch (page i).next (page i).selected (fuel i)).1,
      ∃ t, scan i ≤ t ∧ t ≤ commit i ∧ polled (selected (scan i)) ⟨key.home, id⟩ t) ∧
    Sweep.distance key.path (cursor 0) < Sweep.distance key.path (cursor n) + n)
  ∨ ∃ (worker n : Nat) (scan commit cursor lost fuel seek : Nat → Nat) (shared : Nat → Bool)
    (answers : Nat → Option (Nat → Option Bool × Option ObserveVerdict))
    (page : ∀ i, Option (Discovery (seek i))),
    (∀ i < n, start ≤ scan i ∧ scan i ≤ commit i ∧ commit i ≤ finish ∧
      DatabaseTurn (runs db key) db start (scan i) selected queued directory ∧
      pages (selected (scan i)) (scan i) (seek i) = page i ∧
      effective (some worker) db (commit i) = some (scan i, cursor i, cursor (i+1))) ∧
    (∀ i j, i < j → j < n → commit i < scan j) ∧
    (∀ i < n, ∀ d, page i = some d →
      ((runs db key).h (scan i)).primary = .retired → seek i ≤ key.path →
      (key, none) ∈ d.raw ++ d.rest ∨ (key, some 4) ∈ d.raw ++ d.rest) ∧
    (∀ i < n, (cursor (i+1), shared (i+1), lost (i+1)) =
      Sweep.turn (cursor i) (shared i) (lost i) (Sweep.rotation (cursor i) (shared i) (answers i) (page i) (fuel i))) ∧
    (∀ i < n, ∀ d, page i = some d → ∀ id ∈ (Sweep.dispatch d.next d.selected (fuel i)).1,
      ∃ t, scan i ≤ t ∧ t ≤ commit i ∧ polled (selected (scan i)) ⟨key.home, id⟩ t) ∧
    Sweep.rank key.path (cursor 0) (shared 0) + 2 * lost n <
      n + Sweep.rank key.path (cursor n) (shared n) + 2 * lost 0

theorem IdleWindow.attempt {runs : Nat → Address → Run} {db start finish : Nat} {key : Address}
    {directory : Nat → Option (Nat × Option Nat)} {queued : Nat → List Nat} {selected : Nat → Nat}
    {pages : Nat → Nat → (c : Nat) → Option (Discovery c)}
    {effective : Option Nat → Nat → Nat → Option (Nat × Nat × Nat)} {polled : Nat → Address → Nat → Prop}
    (window : IdleWindow runs db key directory queued selected pages effective polled start finish)
    (installed : ((runs db key).h start).primary = .retired) :
    ∃ t, start ≤ t ∧ t ≤ finish ∧ polled db key t := by
  rcases window with ⟨n, scan, commit, cursor, fuel, page, source, _, lists, advanced, actual, paid⟩ |
    ⟨worker, n, scan, commit, cursor, lost, fuel, seek, shared, answers, page, source, _, lists, steps, actual, paid⟩
  · obtain ⟨i, hi, hit⟩ := Sweep.primary_coverage (runs db) key installed n cursor page fuel scan
      (fun j hj => (source j hj).1) lists advanced paid
    obtain ⟨t, began, ended, called⟩ := actual i hi key.path hit
    rw [DatabaseTurn.selected_db (source i hi).2.2.2.1 installed] at called
    exact ⟨t, Nat.le_trans (source i hi).1 began, Nat.le_trans ended (source i hi).2.2.1, called⟩
  · obtain ⟨i, hi, d, read, _, hit⟩ := Sweep.local_budget (runs db) key installed n cursor lost
      shared answers seek page fuel scan (fun j hj => (source j hj).1) lists steps paid
    obtain ⟨t, began, ended, called⟩ := actual i hi d read key.path hit
    rw [DatabaseTurn.selected_db (source i hi).2.2.2.1 installed] at called
    exact ⟨t, Nat.le_trans (source i hi).1 began, Nat.le_trans ended (source i hi).2.2.1, called⟩

example {polled : Nat → Address → Nat → Prop} {db other t : Nat} {key : Address}
    (_elsewhere : polled other key t) (silent : ∀ u, ¬ polled db key u) :
    ¬ ∃ u, polled db key u := fun ⟨u, h⟩ => silent u h

/-- The serial protect_idle worker reacquires I/O before every head GET.
Credit a local saved suffix, a changed shared register or an observed
terminal dispatch. A reset on replacement is none of these. Every page
belongs to this database and home, with its own FIFO ticket history.
The resulting child poll cannot substitute for regional follow. -/
theorem live_orphan_attempt (db : Nat) (target : Address) (n : Nat) (c : Nat → Nat)
    (page : ∀ i, Discovery (c i)) (cursor listing fuel : Nat → Nat)
    (lag : Nat → Address → Nat) (answer : Nat → Address → Option Nat)
    (eligible : Nat → Address → Bool) (dropPolled : Nat → Address → Nat → Prop)
    (present : ∀ i < n, c i ≤ target.path →
      ∃ size, (target, size) ∈ (page i).raw ++ (page i).rest)
    (prior events released charged : Nat → List Nat)
    (tickets : ∀ i < n,
      (released i).Nodup ∧ (∀ k ∈ released i, k ∈ prior i ∧ k ∈ events i) ∧
      (prior i).length - 7 ≤ (released i).length ∧ (charged i).Nodup ∧
      (∀ k ∈ charged i, k ∈ prior i ∧ k ∉ events i) ∧
      (Idle.headOpportunity (some db) (charged i) = some db →
        c i ≤ target.path → (page i).next = 0 ∨ target.path < (page i).next →
        eligible i target = true ∧ ∃ t, answer i target = some t ∧ t ≤ Sweep.wave (cursor i) (listing i)))
    (cuts : ∀ i < n,
      let xs := Sweep.liveChildren (page i).raw (Sweep.wave (cursor i) (listing i))
        (lag i) (answer i) (eligible i)
      let sent := (Sweep.dispatch (page i).next xs (fuel i)).2
      Sweep.liveNext (c i) (page i).next xs (fuel i) = some (c (i+1)) ∨
      (c i ≠ c (i+1) ∧ ∃ applied, Sweep.position (c i) sent applied = c (i+1)) ∨
      (i+1 = n ∧ sent = some 0 ∧ c (i+1) = 0))
    (enough : Sweep.distance target.path (c 0) < Sweep.distance target.path (c n) + n)
    (port : ∀ i < n, target.path ∈ (Sweep.dispatch (page i).next
      (Sweep.liveChildren (page i).raw (Sweep.wave (cursor i) (listing i))
        (lag i) (answer i) (eligible i)) (fuel i)).1 → dropPolled db target i) :
    ∃ i < n, dropPolled db target i := by
  have funded (next : Nat) (xs : List Nat) (k written : Nat)
      (sent : (Sweep.dispatch next xs k).2 = some written) : xs.length ≤ k := by
    induction xs generalizing k with
    | nil => exact Nat.zero_le _
    | cons x xs ih =>
      cases k with
      | zero => simp [Sweep.dispatch] at sent
      | succ k => exact Nat.succ_le_succ (ih k sent)
  have credit (i : Nat) (hi : i < n) :
      let xs := Sweep.liveChildren (page i).raw (Sweep.wave (cursor i) (listing i))
        (lag i) (answer i) (eligible i)
      (Sweep.dispatch (page i).next xs (fuel i)).2 = some (c (i+1)) := by
    rcases cuts i hi with saved | ⟨changed, applied, installed⟩ | ⟨_, sent, wrap⟩
    · unfold Sweep.liveNext at saved
      split at saved
      · exact saved
      · contradiction
    · exact Sweep.changed installed changed
    · rw [wrap]
      exact sent
  obtain ⟨i, hi, hit⟩ := Sweep.live_service target n c page cursor listing fuel lag answer eligible
    present (by
      intro j hj
      obtain ⟨unique, receipts, paid, distinct, fifo, ready⟩ := tickets j hj
      exact ready (Idle.fifo_service db (prior j) (events j) (released j) (charged j)
        unique receipts paid distinct fifo))
    (fun j hj => funded _ _ _ _ (credit j hj))
    (fun j hj => (Sweep.submitted _ _ (credit j hj)).1) enough
  exact ⟨i, hi, port i hi hit⟩

/-- Charge interrupted scans and missing evaluations. A tight observed
budget may charge each interval with a competing nonterminal advance.
Otherwise provenance alone pays for every such race. No reply is needed. -/
def ProviderBudget (run : Run) (poll : Nat → Prop)
    (delivery : Nat → Option (Nat × Nat × Nat)) (loss cut : Nat → Nat) (p n : Nat) : Prop :=
  loss (cut n) < loss (cut 0) + n ∧
  (∀ a b, a ≤ b → loss a ≤ loss b) ∧
  (∀ t, cut 0 ≤ t → t < cut n → poll t → delivery t = none → loss t < loss (t+1)) ∧
  (loss (cut n) + run.lagLimit p < loss (cut 0) + rev (run.h (cut 0)).secondary + n ∨
    ∀ i < n, (run.h (cut (i+1))).secondary ≠ .retired →
      (run.h (cut i)).secondary ≠ (run.h (cut (i+1))).secondary →
      loss (cut i) < loss (cut (i+1))) ∧
  ∀ i < n, cut i < cut (i+1) ∧
    ∀ t read inspect send, cut i ≤ t → t < cut (i+1) → poll t →
      delivery t = some (read, inspect, send) →
      t ≤ read ∧ read ≤ inspect ∧ inspect ≤ send ∧ send < cut (i+1) ∧
      (Copy (run.h inspect).secondary (run.h read).primary →
        (run.h send).secondary = (run.h inspect).secondary →
        (run.h (send+1)).secondary = (run.h read).primary)

private theorem uncharged_interval {loss cut : Nat → Nat} {n : Nat}
    (budget : loss (cut n) < loss (cut 0) + n) :
    ∃ i < n, loss (cut (i+1)) ≤ loss (cut i) := by
  apply Classical.byContradiction
  intro all
  have spent : ∀ i ≤ n, loss (cut 0) + i ≤ loss (cut i) := by
    intro i
    induction i with
    | zero => simp
    | succ i ih =>
      intro hi
      have prior := ih (by omega)
      have charged : loss (cut i) < loss (cut (i+1)) :=
        Nat.lt_of_not_ge fun free => all ⟨i, by omega, free⟩
      omega
  exact Nat.not_lt_of_ge (spent n (Nat.le_refl _)) budget

/-- One lost call in the sole interval exhausts the strict budget.
No amount of reselection without provider evaluation pays that loss. -/
example (run : Run) (loss : Nat → Nat) :
    ¬ ProviderBudget run (fun t => t = 0) (fun _ => none) loss id 0 1 := by
  rintro ⟨budget, _, charge, _⟩
  have spent := charge 0 (by decide) (by decide) rfl rfl
  simp only [id] at budget
  exact Nat.not_lt_of_ge spent budget

/-- At the comparison cut a lost request can either stutter or close
the primary. The queue, seat and previous observer can be identical. -/
theorem late_delete_cuts (run : Run) (t : Nat) (openKey : (run.h t).primary ≠ .retired) :
    Logkeeper.KeyHome.Step run.h t (run.h t) ∧
      Logkeeper.KeyHome.Step run.h t { run.h t with primary := .retired } ∧
      (run.h t).secondary ≠ .retired := by
  exact ⟨.idle, .put _ (.retire _ openKey),
    fun closed => openKey (run.secondary_retired_implies_primary_retired t closed)⟩

/-- The primary may be observed independently, even after an earlier
empty directory read. A closed pair needs zero dispatch. Otherwise a
single uncharged interval suffices. No assumed verdict, perpetual fair
retry, successful response or complete scan after settlement. -/
theorem joint_retirement_progress {run : Run} {p healed : Nat}
    (installed : (run.h p).primary = .retired) (hp : p ≤ healed)
    (clean : ∀ t, healed ≤ t → (run.h t).damaged = false)
    (runs : Nat → Address → Run) (db : Nat) (key : Address) (scope : runs db key = run)
    (row : Nat → Nat → Option (List Nat)) (samples : Nat → Nat → Nat → Option (Nat × Nat))
    (calls : Nat → Nat → List (Nat × Nat))
    (directory : Nat → Option (Nat × Option Nat)) (queued : Nat → List Nat) (selected : Nat → Nat)
    (pages : Nat → Nat → (c : Nat) → Option (Discovery c))
    (effective : Option Nat → Nat → Nat → Option (Nat × Nat × Nat)) (polled : Nat → Address → Nat → Prop)
    (cut loss : Nat → Nat) (n : Nat) (delivery : Nat → Option (Nat × Nat × Nat))
    (after : healed ≤ cut 0) (orderedCuts : cut 0 ≤ cut n)
    (service : (run.h (cut 0)).secondary ≠ .retired →
      ProviderBudget run (polled db key) delivery loss cut p n)
    (scans : ∀ i < n, loss (cut (i+1)) ≤ loss (cut i) →
      (run.h (cut (i+1))).secondary ≠ .retired →
      LeaseScan runs db key row samples calls polled (cut i) (cut (i+1)-1) ∨
      IdleWindow runs db key directory queued selected pages effective polled (cut i) (cut (i+1)-1)) :
    ∃ done, done ≤ cut n ∧ ∀ a b, done ≤ a → done ≤ b → retirementAfter run done (some (a, b)) := by
  have primary (u : Nat) (later : healed ≤ u) : (run.h u).primary = .retired := by
    have adv := run.primary_advances (Nat.le_trans hp later)
    rw [installed] at adv
    exact adv.retained
  have stable (done : Nat) (later : healed ≤ done) (closed : (run.h done).secondary = .retired)
      (a b : Nat) (ha : done ≤ a) (hb : done ≤ b) : retirementAfter run done (some (a, b)) := by
    have kept := (run.monotone hb).2
    rw [closed] at kept
    simp only [retirementAfter, decide_eq_true_eq]
    exact ⟨ha, hb, (observe_retired_iff_both_retired _).mpr
      ⟨clean b (by omega), primary a (by omega), kept.retained⟩⟩
  by_cases closed : (run.h (cut 0)).secondary = .retired
  · exact ⟨cut 0, orderedCuts, stable _ after closed⟩
  obtain ⟨budget, mono, charge, races, turns⟩ := service closed
  have ordered (j k : Nat) (le : j ≤ k) (last : k ≤ n) : cut j ≤ cut k := by
    induction le with
    | refl => exact Nat.le_refl _
    | @step k _ ih => exact Nat.le_trans (ih (by omega)) (Nat.le_of_lt (turns k (by omega)).1)
  refine ⟨cut n, Nat.le_refl _, stable _ (by omega) ?_⟩
  apply Classical.byContradiction
  intro lag
  have openAt (t : Nat) (ht : t ≤ cut n) : (run.h t).secondary ≠ .retired := by
    intro retired
    have adv := (run.monotone ht).2
    rw [retired] at adv
    exact lag adv.retained
  have quiet : ∃ i < n, loss (cut (i+1)) ≤ loss (cut i) ∧
      (run.h (cut i)).secondary = (run.h (cut (i+1))).secondary := by
    rcases races with limit | counted
    · apply Classical.byContradiction
      intro noneFree
      exact Nat.not_lt_of_ge (run.lag_intervals installed cut loss lag
        (fun j hj => Nat.le_of_lt (turns j hj).1)
        (fun j hj => mono _ _ (Nat.le_of_lt (turns j hj).1))
        (fun j hj free same => noneFree ⟨j, hj, free, same⟩)) limit
    · obtain ⟨j, hj, free⟩ := uncharged_interval (loss := loss) (cut := cut) (n := n) budget
      refine ⟨j, hj, free, ?_⟩
      apply Classical.byContradiction
      intro moved
      exact Nat.not_lt_of_ge free (counted j hj (openAt _ (ordered (j+1) n hj (Nat.le_refl _))) moved)
  obtain ⟨i, hi, free, same⟩ := quiet
  have lo := ordered 0 i (by omega) (by omega)
  have hiCut := ordered (i+1) n hi (Nat.le_refl _)
  obtain ⟨width, provider⟩ := turns i hi
  have flat (t : Nat) (a : cut i ≤ t) (b : t < cut (i+1)) : ¬ loss t < loss (t+1) := by
    have left := mono _ _ a
    have right := mono (t+1) (cut (i+1)) (by omega)
    omega
  have attempt : ∃ t, cut i ≤ t ∧ t ≤ cut (i+1)-1 ∧ polled db key t := by
    rcases scans i hi free (openAt _ hiCut) with queue | idle
    · apply queue.attempt
      intro a b ha hb _ eb
      rw [scope]
      simp only [needsFollow, decide_eq_true_eq]
      exact (observe_unsettled_iff_primary_only _).mpr
        ⟨clean b (by omega), primary a (by omega), openAt b (by omega)⟩
    · apply idle.attempt
      rw [scope]
      exact primary _ (by omega)
  obtain ⟨t, began, ended, called⟩ := attempt
  cases delivered : delivery t with
  | none => exact flat t began (by omega) (charge t (by omega) (by omega) called delivered)
  | some triple =>
    obtain ⟨read, inspect, send⟩ := triple
    obtain ⟨first, second, third, last, applyCopy⟩ :=
      provider t read inspect send began (by omega) called delivered
    have unchanged := run.quiet_secondary same (by omega : cut i ≤ inspect) third (by omega)
    have copy := terminal_copy (openAt inspect (by omega))
    rw [← primary read (by omega)] at copy
    exact openAt (send+1) (by omega)
      ((applyCopy copy unchanged).trans (primary read (by omega)))

/-- One cut of independent handovers after a direct probe or a follow.
Stop at Pending or end, even if other calls never wake.
A failed read contributes no sample. A pending call is absent from ready. -/
def readyBatch (runs : Nat → Address → Run) (db home : Nat)
    (ready : List Nat) (samples : Nat → Option (Nat × Nat)) : List Nat :=
  (ready.filter fun id => retirementAfter (runs db ⟨home, id⟩) 0 (samples id)).take 64

/-- Each row identity can contribute at most one final observation.
No premise about draining the other identities or returning to the caller. -/
theorem readyBatch_mem (runs : Nat → Address → Run) (db home : Nat)
    (row ready : List Nat) (samples : Nat → Option (Nat × Nat))
    (distinct : ready.Nodup) (source : ready ⊆ row) (capacity : row.length ≤ 64) (id : Nat) :
    id ∈ readyBatch runs db home ready samples ↔
      id ∈ ready ∧ retirementAfter (runs db ⟨home, id⟩) 0 (samples id) = true := by
  have bound := Nat.le_trans (distinct.length_le_of_subset source) capacity
  unfold readyBatch
  have fits := Nat.le_trans (List.length_filter_le
    (fun id => retirementAfter (runs db ⟨home, id⟩) 0 (samples id)) ready) bound
  rw [List.take_of_length_le fits]
  exact List.mem_filter

/-- Every nonempty emission consumes at least one registered name.
Include the single prefix rotation in the comparison budget.
A finite prefix suffices even if the stream never terminates. -/
theorem drain_work (row : List Nat) (later : List (List Nat)) (capacity : row.length ≤ 64)
    (emitted : ∀ batch ∈ later, batch ≠ [])
    (once : later.flatten.Nodup) (returned : later.flatten ⊆ row) :
    later.length ≤ 64 ∧ 8 * (1 + later.length) ≤ 520 := by
  have charged := once.length_le_of_subset returned
  have bound : later.length ≤ later.flatten.length := by
    clear charged once returned
    induction later with
    | nil => simp
    | cons batch rest ih =>
      have nonempty := emitted batch (by simp)
      have tail := ih (fun b h => emitted b (by simp [h]))
      cases batch with
      | nil => contradiction
      | cons x xs =>
        simp only [List.length_cons, List.flatten_cons, List.length_append]
        omega
  omega

example (runs : Nat → Address → Run) (db home : Nat) (samples : Nat → Option (Nat × Nat))
    (seen : retirementAfter (runs db ⟨home, 18⟩) 0 (samples 18) = true) :
    18 ∈ readyBatch runs db home [18] samples ∧ 1 ∉ readyBatch runs db home [18] samples := by
  simp [readyBatch, seen]

/-- recover_segment_leases probes by identity even beyond the follow budget.
Use the final confirmation GETs and the upper sample taken afterwards.
A matched replacement removes confirmed names and joins the maximum in
the same mutation. Other scopes can raise that maximum on overflow.
For the caller of publish_lease_row, a returned comparison reports tag
equality. Only a returned conflict continues this invocation. Silence at
the matching comparison leaves the installation intact. -/
theorem delivered_recovery {run : Run} {done a b upper duration target : Nat}
    (stable : ∀ p s, done ≤ p → done ≤ s → retirementAfter run done (some (p, s)))
    (first : done ≤ a) (second : done ≤ b)
    (attempt : Nat → Option (Nat × Nat)) (window : LeaseWindow attempt)
    (previous overflow : Nat → Nat) (before pending : Nat → List Nat) (deadline : Nat → Nat)
    (confirmed : Nat → Bool)
    (probe : confirmed target = retirementAfter run done (some (a, b)))
    (registered : ∀ i read current, attempt i = some (read, current) → target ∈ before i)
    (replace : ∀ i tag, attempt i = some (tag, tag) →
      (before i).filter (fun id => !(confirmed id)) ≠ before i →
      pending i = (before i).filter (fun id => !(confirmed id)) ∧
      deadline i = max (overflow i) (max (previous i) (upper + duration))) :
    ∃ i < 8, (∃ tag, attempt i = some (tag, tag)) ∧ target ∉ pending i ∧
      max (previous i) (upper + duration) ≤ deadline i ∧
      (∀ lower, deadline i ≤ lower →
        discharged lower (reopen run done (some (a, b)) (previous i) upper duration)) ∧
      ∀ reply : Nat → Option Bool,
        (∀ j read current, attempt j = some (read, current) → reply j ≠ none →
          reply j = some (decide (read = current))) →
        (∀ j < i, reply j ≠ none) →
        (∀ j < i, reply j = some false) ∧ (reply i = some true ↔ reply i ≠ none) := by
  obtain ⟨i, inside, ⟨tag, matched⟩, prior⟩ := lease_window_match window
  have observed := stable a b first second
  have changed : (before i).filter (fun id => !(confirmed id)) ≠ before i := by
    intro same
    have present := registered i tag tag matched
    rw [← same] at present
    simp [probe, observed] at present
  obtain ⟨removed, merged⟩ := replace i tag matched changed
  have joined : max (previous i) (upper + duration) ≤ deadline i := by
    rw [merged]
    exact Nat.le_max_right ..
  refine ⟨i, inside, ⟨tag, matched⟩, ?_, joined, ?_, ?_⟩
  · simp [removed, probe, observed]
  · intro lower elapsed
    simpa [reopen, observed, discharged] using Nat.le_trans joined elapsed
  intro reply faithful continued
  constructor
  · intro j hj
    obtain ⟨read, current, sent, stale⟩ := prior j hj
    simpa [Nat.ne_of_lt stale] using faithful j read current sent (continued j hj)
  · constructor
    · intro yes
      simp [yes]
    · intro returned
      simpa using faithful i tag tag matched returned

example : ¬ LeaseWindow (fun _ => none) := by
  intro window
  obtain ⟨_, _, ⟨_, equal⟩, _⟩ := lease_window_match window
  cases equal

example : ¬ LeaseWindow (fun i => some (i, i+1)) := by
  intro window
  obtain ⟨i, _, ⟨tag, equal⟩, _⟩ := lease_window_match window
  simp only [Option.some.injEq, Prod.mk.injEq] at equal
  omega

/-- The journal check consumes the ordered authenticated links through the
barrier. Settling just the parked head cannot hide an older empty segment. -/
theorem parked_skip_covers_older {pred : Nat → Option Nat} {parent head : Nat}
    {full journal : List Nat} {settled : Nat → Bool}
    (walk : reaches pred parent head full) (tile : reaches pred parent head journal)
    (closed : (head :: journal).all settled = true) :
    ∀ id ∈ head :: full, settled id = true := by
  rw [same_walk walk tile]
  exact List.all_eq_true.mp closed

/-- One entry of the expansion of a sealed SwapIntent. The digest also binds
completed puncturing passes. Identifiers stand for their full encodings. -/
structure Target where
  pass : Nat
  attempt : Nat
  ring : Nat
  generation : Nat
  deriving DecidableEq

def floorFor (ring : Nat) : List Target → Nat
  | [] => 0
  | t :: ts => max (if t.ring = ring then t.generation else 0) (floorFor ring ts)

theorem registered_covered {target : Target} {targets : List Target}
    (member : target ∈ targets) : target.generation ≤ floorFor target.ring targets := by
  induction targets with
  | nil => simp at member
  | cons head tail ih =>
    rw [floorFor]
    rcases List.mem_cons.mp member with same | rest
    · subst head
      rw [ite_eq_left rfl]
      exact Nat.le_max_left _ _
    · exact Nat.le_trans (ih rest) (Nat.le_max_right _ _)

/-- The collector reads progress after obtaining the lower bound. If a
registration came too late for that listing, even its first admission
sample would be too late. No bound on a subsequent delivery is used. -/
theorem expired_claim_registered {target : Target} {targets : List Target}
    {registered sampled upper lower listed margin deadline : Nat}
    (published : registered ≤ sampled) (sample : sampled ≤ upper)
    (admission : upper + margin < deadline) (retention : deadline ≤ target.generation)
    (expired : target.generation ≤ lower) (witness : lower ≤ listed)
    (inventory : registered ≤ listed → target ∈ targets) :
    target.generation ≤ floorFor target.ring targets := by
  apply registered_covered
  exact inventory (by omega)

open SwapFloor

variable {floor : List UInt8 → Nat}

/-- The sealed target names a domain-qualified ring path. The current open
home belongs to the pass, never to the durable digest. Restart reissues
all closes. First collect every followed closure, then confirm each path.
A closure of a keyring that was gone admits a logical observation
at the barrier without touching either bucket. -/
def Confirmed (floor : List UInt8 → Nat) (runs : Address → Run) (home : Nat) (targets : List Target)
    (barrier observed : Nat) : Prop :=
  ∀ t ∈ targets, ∃ first closed read done,
    Closure floor (runs ⟨home, t.ring⟩) (floorFor t.ring targets) first closed ∧
    closed ≤ barrier ∧ barrier ≤ read ∧
    Confirmation floor (runs ⟨home, t.ring⟩) (floorFor t.ring targets) first read done ∧ done ≤ observed

/-- Every retry must use the recorded generation. Includes attempts paused
before acquiring a base and every conditional delivery of an old base. -/
theorem send_before_confirmation {runs : Address → Run} {home : Nat} {targets : List Target}
    {barrier observed landed : Nat} {t : Target} {base : Slot}
    (edited : ∀ ring, Edited floor (runs ⟨home, ring⟩))
    (confirmed : Confirmed floor runs home targets barrier observed) (member : t ∈ targets)
    (sent : CanLand floor t.generation base ((runs ⟨home, t.ring⟩).h landed).primary) :
    landed < barrier := by
  obtain ⟨_, _, _, _, receipt, before, _, _, _⟩ := confirmed t member
  apply Nat.lt_of_not_ge
  intro late
  exact (edited t.ring).excludes receipt.closed (registered_covered member)
    (Nat.le_trans (followed_ordered receipt.followed) (Nat.le_trans before late)) base sent

/-- Project both phases into the one registration. Multiplicity is immaterial
to floorFor. A successor-only ring is present even with no retirement.
The keeper deadline admits sends, while the raised floor only extends custody. -/
def swapTargets (pass attempt deadline aboveClosed : Nat) (publish retire : List Nat) : List Target :=
  (publish ++ retire).map fun ring => ⟨pass, attempt, ring, max deadline aboveClosed⟩

theorem ordered_send_before_confirmation {runs : Address → Run} {home : Nat}
    {pass attempt deadline aboveClosed ring barrier observed landed : Nat}
    {publish retire : List Nat} {base : Slot} {attempts : List (List Target)}
    (edited : ∀ ring, Edited floor (runs ⟨home, ring⟩))
    (selected : ring ∈ publish ∨ ring ∈ retire)
    (listed : swapTargets pass attempt deadline aboveClosed publish retire ∈ attempts)
    (confirmed : Confirmed floor runs home attempts.flatten barrier observed)
    (sent : CanLand floor (max deadline aboveClosed) base ((runs ⟨home, ring⟩).h landed).primary) :
    landed < barrier := by
  have member : (⟨pass, attempt, ring, max deadline aboveClosed⟩ : Target) ∈ attempts.flatten := by
    refine List.mem_flatten.mpr ⟨_, listed, ?_⟩
    exact List.mem_map.mpr ⟨ring, List.mem_append.mpr selected, rfl⟩
  exact send_before_confirmation edited confirmed member sent

example : 8 + 5 < max 12 30 ∧ ¬ 8 + 5 < (12 : Nat) := by decide

/-- A successful absence read follows publication and precedes the
create-only archive. Collection inventories after reading that archive.
The historical receipt may have been computed before registration. -/
theorem archived_send_before_confirmation {runs : Address → Run} {home : Nat} {targets : List Target}
    {registered checked archived listed barrier observed landed : Nat} {t : Target} {base : Slot}
    (edited : ∀ ring, Edited floor (runs ⟨home, ring⟩))
    (published : registered ≤ checked) (absent : checked < archived)
    (resumed : archived ≤ listed) (inventory : registered ≤ listed → t ∈ targets)
    (confirmed : Confirmed floor runs home targets barrier observed)
    (sent : CanLand floor t.generation base ((runs ⟨home, t.ring⟩).h landed).primary) :
    landed < barrier := by
  exact send_before_confirmation edited confirmed (inventory (by omega)) sent

/-- An unchanged floor alone would not give coverage of
the actual revision sampled after all closures. Each path has its own read. -/
theorem confirmed_revision_followed {runs : Address → Run} {home : Nat} {targets : List Target}
    {barrier observed now : Nat} {t : Target}
    (confirmed : Confirmed floor runs home targets barrier observed) (member : t ∈ targets)
    (later : observed ≤ now) :
    ∃ read, barrier ≤ read ∧ read ≤ observed ∧
      Advances ((runs ⟨home, t.ring⟩).h read).primary ((runs ⟨home, t.ring⟩).h now).secondary := by
  obtain ⟨first, closed, read, done, receipt, before, after, confirmation, completed⟩ := confirmed t member
  exact ⟨read, after, Nat.le_trans confirmation.ordered completed,
    receipt.current (Nat.le_trans before after) confirmation (Nat.le_trans completed later)⟩

theorem regions_stay_closed {runs : Address → Run} {home : Nat} {targets : List Target}
    {barrier observed now : Nat} {t : Target}
    (edited : ∀ ring, Edited floor (runs ⟨home, ring⟩))
    (confirmed : Confirmed floor runs home targets barrier observed) (member : t ∈ targets)
    (later : observed ≤ now) :
    ClosedThrough floor ((runs ⟨home, t.ring⟩).h now).primary (floorFor t.ring targets) ∧
    ClosedThrough floor ((runs ⟨home, t.ring⟩).h now).secondary (floorFor t.ring targets) := by
  obtain ⟨first, closed, read, done, receipt, before, after, confirmation, completed⟩ := confirmed t member
  have order := confirmation.ordered
  exact receipt.holds (edited t.ring) (by omega)

theorem current_revision_covered {runs : Address → Run} {home : Nat} {targets : List Target}
    {barrier observed now : Nat} {t : Target}
    (edited : ∀ ring, Edited floor (runs ⟨home, ring⟩))
    (confirmed : Confirmed floor runs home targets barrier observed) (member : t ∈ targets)
    (later : observed ≤ now) :
    ∃ read, barrier ≤ read ∧ read ≤ observed ∧
      Advances ((runs ⟨home, t.ring⟩).h read).primary ((runs ⟨home, t.ring⟩).h now).secondary ∧
      ClosedThrough floor ((runs ⟨home, t.ring⟩).h now).primary (floorFor t.ring targets) ∧
      ClosedThrough floor ((runs ⟨home, t.ring⟩).h now).secondary (floorFor t.ring targets) := by
  obtain ⟨read, after, before, follows⟩ := confirmed_revision_followed confirmed member later
  exact ⟨read, after, before, follows, regions_stay_closed edited confirmed member later⟩

/-- A durable reader deadline from a prior visit may still apply, but
a secondary behind the primary at this barrier rules out fresh confirmation.
In particular SwapFloor.confirmation_control supplies such slots at floor 15. -/
theorem lag_at_barrier_refuses {runs : Address → Run} {home : Nat} {targets : List Target}
    {barrier observed : Nat} {t : Target} (member : t ∈ targets)
    (lag : ¬ Advances ((runs ⟨home, t.ring⟩).h barrier).primary
      ((runs ⟨home, t.ring⟩).h observed).secondary) :
    ¬ Confirmed floor runs home targets barrier observed := by
  intro accepted
  obtain ⟨read, after, _, follows⟩ :=
    confirmed_revision_followed accepted member (Nat.le_refl observed)
  exact lag (((runs ⟨home, t.ring⟩).primary_advances after).trans follows)

/-- Model a successful digest comparison by equality of the canonical
preimages (X-1). The maximum includes every deadline for this digest. -/
def ImageRelease (registered current : List Target) (previous upper duration lower : Nat) : Prop :=
  registered = current ∧ max previous (upper + duration) ≤ lower

theorem rebuild_reopens :
    let a : Target := ⟨1, 1, 7, 15⟩
    let b : Target := ⟨1, 2, 7, 22⟩
    let c : Target := ⟨2, 3, 7, 22⟩
    let sibling : Target := ⟨2, 4, 8, 31⟩
    floorFor 7 [a, sibling] = 15 ∧ floorFor 8 [a, sibling] = 31 ∧
      ¬ ImageRelease [a] [a, sibling] 0 23 4 100 ∧
      floorFor 7 [b, a] = 22 ∧ floorFor 7 [a, b] = 22 ∧
      ¬ ImageRelease [a, b] [a, b, c] 0 23 4 100 ∧
      ¬ ImageRelease [a, b] [a, b] 0 23 4 26 ∧
      ¬ ImageRelease [a, b] [a, b] 28 23 4 27 ∧
      ImageRelease [a, b] [a, b] 28 23 4 28 := by
  unfold ImageRelease
  decide

/-- At time 16 after expiry 15, equality of both live copies still
permits a delayed put. Neither copy has closed that generation. -/
theorem expiry_and_agreement_insufficient :
    let primary := Slot.live ⟨0, by decide⟩ ⟨[1], [0, 7]⟩
    let secondary := primary
    (15 : Nat) ≤ 16 ∧ secondary = primary ∧ CanLand firstByte 15 primary primary := by
  intro primary secondary
  exact ⟨by decide, rfl, rfl, ⟨0, by decide⟩, ⟨[1], [0, 7]⟩, rfl, by decide⟩

end RTDB.Reclaim.Residual
