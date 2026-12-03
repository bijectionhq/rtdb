import RTDB.Reclaim.State

namespace RTDB.Reclaim

inductive Refusal where
  | ended (why : Reason)
  | reused
  | invalidEdge
  | retired
  | belowFloor
  | beyondHead
  | unknownRecovery
  | lastRecovery
  | forkNeedsRetarget
  | invalidGrant
  | notInstalled
  deriving DecidableEq, Repr

inductive Op where
  | create (owner : Incarnation) (x : Name) (children : List Edge)
  | retain (owner : Owner) (id : RootId) (target : Target)
  | release (id : RootId) (why : Reason)
  | dropAllocation (x : Name)
  | endOwner (owner : Owner) (why : Reason)
  | grant (candidates : List Name)
  | settle (x : Name)
  | clip (rotation erased : Position)
  | install (epoch : Epoch)

def put {K V : Type} [DecidableEq K] (key : K) (value : V) (entries : K → V) : K → V :=
  fun k => if k = key then value else entries k

@[simp] theorem put_here {K V : Type} [DecidableEq K] (key : K) (value : V)
    (entries : K → V) : put key value entries key = value := by simp [put]

def recoveryOwner : Owner → Bool
  | .recovery _ => true
  | _ => false

def Target.valid (s : State) (target : Target) : Prop :=
  (∀ p, target.suffix = some p → s.floor < p) ∧
  (∀ c, target.cuts = some c → s.cutFloor ≤ c.first ∧ c.first ≤ s.head ∧
    ∀ hi, c.last = some hi → c.first ≤ hi ∧ hi ≤ s.head) ∧
  ∀ x ∈ target.names, match x with
    | .pos p => s.floor < p ∧ p ≤ s.head
    | .cut c => c.incarnation = s.database ∧ s.cutFloor ≤ c.through ∧ c.through ≤ s.head
    | _ => s.born x ∧ ¬ s.closed x

def completeRecovery (s : State) (target : Target) : Prop :=
  s.known target ∧ target.names ≠ [] ∧
    ∃ c, target.cuts = some ⟨c, some c⟩ ∧ target.suffix = some (c + 1)

def Cuts.clip (cuts : Cuts) (floor : Position) : Option Cuts :=
  let first := max floor cuts.first
  if cuts.last.any (· < first) then none else some { cuts with first }

def Target.namesAbove (target : Target) (floor : Position) : List Name :=
  target.names.filter fun x => match x with
    | .cut c => decide (floor ≤ c.through)
    | _ => true

def Target.clip (target : Target) (floor : Position) : Option Target :=
  let names := target.namesAbove floor
  match target.cuts with
  | none => if names.isEmpty && target.suffix.isNone then none else some { target with names }
  | some cuts => (cuts.clip floor).map fun cuts => { target with names, cuts := some cuts }

theorem Target.clipped_names {target after : Target} {floor : Position}
    (clipped : target.clip floor = some after) : after.names = target.namesAbove floor := by
  cases shape : target.cuts with
  | none =>
    simp only [Target.clip, shape] at clipped
    split at clipped
    · contradiction
    · cases clipped
      rfl
  | some cuts =>
    simp only [Target.clip, shape] at clipped
    cases kept : cuts.clip floor <;> simp [kept] at clipped
    cases clipped
    rfl

def State.clipped (s : State) (rotation erased : Position) : State :=
  { s with
    cutFloor := max s.cutFloor rotation
    roots := fun id => do
      let root ← s.roots id
      let target ← root.target.clip rotation
      pure { root with target }
    released := fun id =>
      match s.released id, s.roots id with
      | some why, _ => some why
      | none, some root => if (root.target.clip rotation).isNone then some (.erased erased) else none
      | none, none => none }

def Installed (s : State) (epoch : Epoch) : Prop := s.epoch = some epoch

noncomputable def draft (s : State) (op : Op) : Except Refusal State := by
  classical
  exact match op with
  | .create owner x children =>
    if s.ended (.session owner) ≠ none then .error (.ended .sessionExpired)
    else if s.born x ∨ s.graph.decode x ≠ none then .error .reused
    else if producer x ≠ some owner ∨
        ¬ (∀ edge ∈ children, s.reach edge.child ∧ ¬ s.closed edge.child) then
      .error .invalidEdge
    else .ok { s with
      graph := { s.graph with decode := put x (some children) s.graph.decode }
      born := fun y => s.born y ∨ y = x
      allocations := put x (some owner) s.allocations }
  | .retain owner id target =>
    match s.ended owner with
    | some why => .error (.ended why)
    | none =>
      if s.roots id ≠ none ∨ s.released id ≠ none then .error .reused
      else if ¬ target.valid s then .error .belowFloor
      else if recoveryOwner owner && !(decide (completeRecovery s target)) then .error .unknownRecovery
      else .ok { s with roots := put id (some ⟨owner, target⟩) s.roots }
  | .release id why =>
    if (s.roots id).isSome && (s.released id).isNone then
      .ok { s with released := put id (some why) s.released }
    else .ok s
  | .dropAllocation x => .ok { s with dropped := fun y => s.dropped y ∨ y = x }
  | .endOwner owner why =>
    if (s.ended owner).isNone then .ok { s with ended := put owner (some why) s.ended }
    else .ok s
  | .grant candidates => .ok { s with granted := fun x => s.granted x ∨ x ∈ candidates ∧ s.grantable x }
  | .settle x =>
    if s.granted x then .ok { s with dead := fun y => s.dead y ∨ y = x }
    else .error .invalidGrant
  | .clip rotation erased =>
    if s.epoch.isNone then .error .notInstalled
    else if rotation < erased ∨ s.head < rotation then .error .beyondHead
    else if ∃ id root child, s.live id root ∧ root.owner = .fork child ∧
        root.target.clip rotation ≠ some root.target then .error .forkNeedsRetarget
    else if rotation ≤ s.cutFloor then .ok s
    else .ok (s.clipped rotation erased)
  | .install epoch =>
    if ∃ current, s.epoch = some current ∧ epoch < current then .error .notInstalled
    else .ok { s with epoch := some epoch }

def Op.writerOnly : Op → Bool
  | .retain (.session _) _ _ => false
  | .retain _ _ _ | .grant _ | .clip _ _ => true
  | _ => false

def Op.fenced (op : Op) (s : State) (epoch : Option Epoch) : Bool :=
  op.writerOnly && (epoch.isNone || epoch != s.epoch)

noncomputable def checkTransition (s after : State) : Except Refusal State := by
  classical
  exact if ¬ after.inv then .error .retired
    else if ¬ (s.recovery → after.recovery) then .error .lastRecovery
    else .ok after

noncomputable def apply (s : State) (epoch : Option Epoch) (op : Op) : Except Refusal State :=
  if op.fenced s epoch then .error .notInstalled
  else match draft s op with
  | .error refusal => .error refusal
  | .ok after => checkTransition s after

def Step (before after : State) : Prop := ∃ epoch op, apply before epoch op = .ok after

theorem apply_of_draft {s after : State} {epoch : Option Epoch} {op : Op}
    (authorized : op.fenced s epoch = false) (drafted : draft s op = .ok after)
    (inv : after.inv) (keeps : s.recovery → after.recovery) :
    apply s epoch op = .ok after := by
  classical
  have nextInv : ¬ ¬ after.inv := fun invalid => invalid inv
  have keepRec : ¬ ¬ (s.recovery → after.recovery) := fun denied => denied keeps
  simp only [apply, authorized, Bool.false_eq_true, ite_false, drafted, checkTransition,
    ite_eq_right nextInv, ite_eq_right keepRec]

theorem apply_sound {before after : State} {epoch : Option Epoch} {op : Op}
    (success : apply before epoch op = .ok after) :
    after.inv ∧ (before.recovery → after.recovery) ∧ draft before op = .ok after := by
  classical
  unfold apply at success
  split at success
  · contradiction
  · split at success
    · contradiction
    · rename_i candidate drafted
      unfold checkTransition at success
      split at success
      · contradiction
      · rename_i satisfies
        split at success
        · contradiction
        · rename_i recovery
          cases success
          exact ⟨Classical.byContradiction satisfies, Classical.byContradiction recovery, drafted⟩

theorem apply_step_fn_sound {before after : State} {epoch : Option Epoch} {op : Op} :
    apply before epoch op = .ok after ↔
      op.fenced before epoch = false ∧ draft before op = .ok after ∧
      after.inv ∧ (before.recovery → after.recovery) := by
  constructor
  · intro accepted
    have permitted : op.fenced before epoch = false := by
      cases fence : op.fenced before epoch with
      | false => rfl
      | true => simp [apply, fence] at accepted
    obtain ⟨invariant, keptRecovery, step⟩ := apply_sound accepted
    exact ⟨permitted, step, invariant, keptRecovery⟩
  · rintro ⟨permitted, step, invariant, keptRecovery⟩
    exact apply_of_draft permitted step invariant keptRecovery

theorem step_preserves_inv {before after : State} (step : Step before after) : after.inv := by
  obtain ⟨_, _, h⟩ := step
  exact (apply_sound h).1

theorem recovery_root_kept {before after : State} (step : Step before after)
    (recovery : before.recovery) : after.recovery := by
  obtain ⟨_, _, h⟩ := step
  exact (apply_sound h).2.1 recovery

end RTDB.Reclaim
