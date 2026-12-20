import RTDB.Reclaim.Graph

namespace RTDB.Reclaim.Exec

inductive Phase where
  | allocated
  | released
  | granted
  | settled
  deriving DecidableEq, BEq, ReflBEq, LawfulBEq, Repr

structure Object where
  id : Nat
  child : Option Nat
  phase : Phase
  deriving Repr

structure Root where
  id : Nat
  target : Nat
  active : Bool

structure Ledger where
  objects : List Object := []
  roots : List Root := []
  ended : Bool := false
  epoch : Option Nat := none

inductive Action where
  | install (epoch : Nat)
  | create (id : Nat) (child : Option Nat)
  | releaseObject (id : Nat)
  | retain (id target : Nat)
  | releaseRoot (id : Nat)
  | endSession
  | grant (epoch mask : Nat)
  | settle (id : Nat)

def Ledger.find (ledger : Ledger) (id : Nat) : Option Object :=
  ledger.objects.find? (fun object => object.id == id)

def Ledger.closed (ledger : Ledger) (id : Nat) : Bool :=
  ledger.find id |>.any (fun object => object.phase == .granted || object.phase == .settled)

def Ledger.update (ledger : Ledger) (id : Nat) (f : Object → Object) : Ledger :=
  { ledger with objects := ledger.objects.map fun object => if object.id = id then f object else object }

theorem Ledger.find_sound {l : Ledger} {id : Nat} {o : Object}
    (found : l.find id = some o) : o ∈ l.objects ∧ o.id = id := by
  unfold Ledger.find at found
  have hit := List.find?_some found
  exact ⟨List.mem_of_find?_eq_some found, eq_of_beq hit⟩

theorem Ledger.closed_sound {l : Ledger} {id : Nat} (closed : l.closed id = true) :
    ∃ o ∈ l.objects, o.id = id ∧ (o.phase = .granted ∨ o.phase = .settled) := by
  unfold Ledger.closed at closed
  cases found : l.find id with
  | none => simp [found] at closed
  | some o =>
    obtain ⟨member, same⟩ := Ledger.find_sound found
    exact ⟨o, member, same, by simpa [found] using closed⟩

theorem Ledger.update_sound (l : Ledger) (id : Nat) (f : Object → Object) {o : Object}
    (member : o ∈ l.objects) (other : o.id ≠ id) : o ∈ (l.update id f).objects :=
  List.mem_map.mpr ⟨o, member, by simp [other]⟩

def walk (objects : List Object) : Nat → List Nat → List Nat
  | 0, reached => reached
  | fuel + 1, reached =>
    let targets := objects.filterMap fun object => if reached.contains object.id then object.child else none
    walk objects fuel (reached ++ targets)

private def objectName (id : Nat) : Name :=
  .obj ⟨⟨Vector.replicate 32 1⟩, id⟩

private theorem objectName_sound (a b : Nat) : objectName a = objectName b ↔ a = b := by
  simp [objectName]

def objectEdges (objects : List Object) : EdgeRel := fun src dst =>
  ∃ object ∈ objects, ∃ child, object.child = some child ∧
    objectName object.id = src ∧ objectName child = dst

theorem objectEdges_sound {objects : List Object} {parent child : Nat}
    (edge : objectEdges objects (objectName parent) (objectName child)) :
    ∃ o ∈ objects, o.id = parent ∧ o.child = some child := by
  obtain ⟨o, member, target, points, source, dest⟩ := edge
  obtain rfl := (objectName_sound _ _).mp dest
  exact ⟨o, member, (objectName_sound _ _).mp source, points⟩

theorem walk_sound {objects : List Object} {seeds : Names} (fuel : Nat)
    {reached : List Nat} (covered : ∀ id ∈ reached, Reach (objectEdges objects) seeds (objectName id))
    {id : Nat} (walked : id ∈ walk objects fuel reached) :
    Reach (objectEdges objects) seeds (objectName id) := by
  induction fuel generalizing reached with
  | zero => exact covered id walked
  | succ fuel ih =>
    apply ih (walked := walked)
    intro name expanded
    rcases List.mem_append.mp expanded with previous | next
    · exact covered name previous
    · obtain ⟨parent, present, child⟩ := List.mem_filterMap.mp next
      split at child
      · rename_i parentReached
        have sourceHeld := covered parent.id (by simpa using parentReached)
        exact .edge sourceHeld ⟨parent, present, name, child, rfl, rfl⟩
      · contradiction

def Ledger.reach (ledger : Ledger) : List Nat :=
  let allocs := if ledger.ended then [] else
    (ledger.objects.filter (fun object => object.phase == .allocated)).map (·.id)
  let roots := if ledger.ended then [] else (ledger.roots.filter (·.active)).map (·.target)
  walk ledger.objects ledger.objects.length (allocs ++ roots)

def Ledger.rootNames (ledger : Ledger) : Names :=
  fun name => ledger.ended = false ∧
    ((∃ object ∈ ledger.objects, object.phase = .allocated ∧ objectName object.id = name) ∨
     (∃ root ∈ ledger.roots, root.active = true ∧ objectName root.target = name))

theorem Ledger.rootNames_sound {l : Ledger} {id : Nat} (root : l.rootNames (objectName id)) :
    l.ended = false ∧
      ((∃ o ∈ l.objects, o.phase = .allocated ∧ o.id = id) ∨
       (∃ r ∈ l.roots, r.active = true ∧ r.target = id)) := by
  simpa only [Ledger.rootNames, objectName_sound] using root

private theorem empty_walk (objects : List Object) (fuel : Nat) : walk objects fuel [] = [] := by
  induction fuel with
  | zero => rfl
  | succ previous ih =>
    have noneTargets : objects.filterMap (fun _ => (none : Option Nat)) = [] :=
      List.filterMap_eq_nil_iff.mpr (fun _ _ => rfl)
    simpa [walk, noneTargets] using ih

theorem Ledger.reach_sound {ledger : Ledger} {id : Nat} (reached : id ∈ ledger.reach) :
    Reach (objectEdges ledger.objects) ledger.rootNames (objectName id) := by
  cases ended : ledger.ended with
  | true => simp [Ledger.reach, ended, empty_walk] at reached
  | false =>
    simp only [Ledger.reach, ended, Bool.false_eq_true, ite_false] at reached
    refine walk_sound ledger.objects.length (fun source seed => .seed ⟨ended, ?_⟩) reached
    rcases List.mem_append.mp seed with allocation | held
    · obtain ⟨object, allocated, named⟩ := List.mem_map.mp allocation
      obtain ⟨registered, phase⟩ := List.mem_filter.mp allocated
      exact Or.inl ⟨object, registered, by simpa using phase, congrArg objectName named⟩
    · obtain ⟨root, active, named⟩ := List.mem_map.mp held
      obtain ⟨registered, openRoot⟩ := List.mem_filter.mp active
      exact Or.inr ⟨root, registered, openRoot, congrArg objectName named⟩

inductive Verdict where
  | accepted
  | ended
  | reused
  | retired
  | reusedRoot
  | fenced
  | invalidGrant
  deriving DecidableEq, Repr

def Verdict.code : Verdict → Nat
  | .accepted => 0
  | .ended => 1
  | .reused => 2
  | .retired => 3
  | .reusedRoot => 4
  | .fenced => 5
  | .invalidGrant => 6

def apply (ledger : Ledger) (action : Action) : Ledger × Verdict :=
  let accept next := (next, .accepted)
  let refuse why := (ledger, why)
  match action with
  | .install epoch =>
    if ledger.epoch.any (fun current => decide (epoch < current)) then refuse .fenced
    else accept { ledger with epoch := some epoch }
  | .create id child =>
    if ledger.ended then refuse .ended
    else if (ledger.find id).isSome then refuse .reused
    else if child.any (fun id => !(ledger.reach.contains id) || ledger.closed id) then refuse .retired
    else accept { ledger with objects := ⟨id, child, .allocated⟩ :: ledger.objects }
  | .releaseObject id =>
    accept (ledger.update id fun object =>
      if object.phase = .allocated then { object with phase := .released } else object)
  | .retain id target =>
    if ledger.ended then refuse .ended
    else if ledger.roots.any (fun root => root.id == id) then refuse .reusedRoot
    else if (ledger.find target).isNone || ledger.closed target then refuse .retired
    else if (walk ledger.objects ledger.objects.length [target]).any ledger.closed then refuse .retired
    else accept { ledger with roots := ⟨id, target, true⟩ :: ledger.roots }
  | .releaseRoot id =>
    if ledger.ended then accept ledger else
    accept { ledger with roots := ledger.roots.map (fun root =>
      if root.id = id then { root with active := false } else root) }
  | .endSession => accept { ledger with ended := true }
  | .grant epoch mask =>
    if ledger.epoch != some epoch then refuse .fenced else
    let reached := ledger.reach
    accept { ledger with objects := ledger.objects.map (fun object =>
      if mask.testBit object.id && !(reached.contains object.id) && !(ledger.closed object.id) then
        { object with phase := .granted }
      else object) }
  | .settle id =>
    if ledger.closed id then accept (ledger.update id ({ · with phase := .settled }))
    else refuse .invalidGrant

def actions (seed : Nat) : List Action :=
  [
    .install 1,
    .create 0 none,
    .create 1 (if seed.testBit 0 then some 0 else none),
    .create 2 (if seed.testBit 1 then some 1 else some 0),
    .retain 0 (seed / 4 % 3),
    .releaseObject 0, .releaseObject 1, .releaseObject 2,
    .grant 1 (seed / 16 % 8),
    .retain 1 (seed / 128 % 3),
    .releaseRoot (seed / 512 % 2),
    .grant (if seed.testBit 10 then 0 else 1) 7,
    .settle (seed % 3),
    .install 2,
    .grant 1 7,
    .endSession,
    .retain 2 0,
    .grant 2 7,
    .settle 0, .settle 1, .settle 2,
    .create 0 none, .install 1
  ]

def Phase.code : Phase → Nat
  | .allocated => 1
  | .released => 2
  | .granted => 3
  | .settled => 4

def encode (ledger : Ledger) (verdict : Verdict) : Nat :=
  let history := (List.range 3).foldl (fun mask id =>
    let phase := (ledger.find id).map (fun object => object.phase.code) |>.getD 0
    mask + phase * 8^id) 0
  let reached := (List.range 3).foldl (fun mask id =>
    if ledger.reach.contains id then mask + 2^id else mask) 0
  let active := ledger.roots.foldl (fun mask root =>
    if root.active && !ledger.ended then mask + 2^root.id else mask) 0
  let children := ledger.objects.foldl (fun mask object =>
    mask + (object.child.map (· + 1)).getD 0 * 4^object.id) 0
  let rootTargets := ledger.roots.foldl (fun mask root =>
    mask + (root.target + 1 + if root.active then 0 else 4) * 8^root.id) 0
  history + reached * 512 + active * 4096 + ledger.epoch.getD 0 * 32768
    + (if ledger.ended then 131072 else 0) + verdict.code * 262144
    + children * 2097152 + rootTargets * 134217728

def trace (seed : Nat) : List Nat :=
  ((actions seed).foldl (fun (ledger, out) action =>
    let (next, verdict) := apply ledger action
    (next, encode next verdict :: out)) (⟨[], [], false, none⟩, [])).2.reverse

def fixtures : String :=
  String.intercalate "\n" ((List.range 4096).map fun seed =>
    String.intercalate "\t" (toString seed :: (trace seed).map toString)) ++ "\n"

theorem Verdict.code_sound (a b : Verdict) : a.code = b.code ↔ a = b := by
  cases a <;> cases b <;> decide

theorem Phase.code_sound (a b : Phase) : a.code = b.code ↔ a = b := by
  cases a <;> cases b <;> decide

/-- Every refusal in the reference machine preserves the entire pre-state. -/
theorem apply_sound (l : Ledger) (action : Action) (refused : (apply l action).2 ≠ .accepted) :
    (apply l action).1 = l := by
  cases action <;> simp only [apply] at refused ⊢
  all_goals repeat' split at refused
  all_goals first | contradiction | simp_all <;> split <;> rfl

theorem actions_sound (seed : Nat) :
    (actions seed).length = 23 ∧
    ((actions seed).drop 13).take 4 = [.install 2, .grant 1 7, .endSession, .retain 2 0] := by
  exact ⟨rfl, rfl⟩

theorem encode_sound (l : Ledger) (a b : Verdict) :
    encode l a = encode l b ↔ a = b := by
  rw [← Verdict.code_sound]
  dsimp only [encode]
  omega

theorem trace_sound (seed : Nat) : (trace seed).length = 23 := by
  let record := fun (state : Ledger × List Nat) (action : Action) =>
    let (next, verdict) := apply state.1 action
    (next, encode next verdict :: state.2)
  have size (xs : List Action) (s : Ledger × List Nat) :
      (xs.foldl record s).2.length = s.2.length + xs.length := by
    induction xs generalizing s with
    | nil => rfl
    | cons x xs ih =>
      rw [List.foldl_cons, ih]
      simp [record, Nat.add_comm, Nat.add_left_comm]
  unfold trace
  rw [List.length_reverse]
  exact (size (actions seed) ({}, [])).trans (by simp [(actions_sound seed).1])

theorem fixtures_sound :
    ∃ lines : List String, lines.length = 4096 ∧
      (∀ i < 4096, ∃ row : List Nat, row.length = 23 ∧ row = trace i ∧
        lines[i]? = some (String.intercalate "\t" (toString i :: row.map toString))) ∧
      fixtures = String.intercalate "\n" lines ++ "\n" := by
  refine ⟨(List.range 4096).map (fun i =>
    String.intercalate "\t" (toString i :: (trace i).map toString)), by simp, ?_, rfl⟩
  intro i inside
  refine ⟨trace i, trace_sound i, rfl, ?_⟩
  simp [inside]


namespace Observations

structure GrantReceipt where
  name : Name
  digest : Option Digest
  revision : Nat
  deriving DecidableEq, Repr

structure Slot where
  id : Nat
  inFlight : Nat
  closed : Bool
  deriving DecidableEq, Repr

structure State where
  epoch : Option Epoch := none
  revision : Nat := 0
  head : Position := 0
  grants : List GrantReceipt := []
  deleted : List GrantReceipt := []
  slots : List Slot := []
  usedSlots : List Nat := []
  deriving Repr

inductive Event where
  | install (expected : Nat) (epoch : Epoch)
  | appendDurable (epoch : Epoch) (head : Position)
  | grant (expected : Nat) (epoch : Epoch) (head : Position) (receipt : GrantReceipt)
  | delete (receipt : GrantReceipt)
  | settle (expected : Nat) (receipt : GrantReceipt)
  | admitLocal (id : Nat)
  | beginIO (id : Nat)
  | closeLocal (id : Nat)
  | drainIO (id : Nat)
  | dropLocal (id : Nat)
  deriving Repr

def updateSlot (state : State) (id : Nat) (f : Slot → Option Slot) : Option State := do
  let slot ← state.slots.find? (fun slot => slot.id == id)
  let next ← f slot
  pure { state with slots := state.slots.map fun old => if old.id == id then next else old }

def step (state : State) (event : Event) : Option State :=
  match event with
  | .install expected epoch =>
    if expected = state.revision ∧ state.epoch.all (fun current => decide (current ≤ epoch)) then
      some { state with epoch := some epoch, revision := expected + 1 }
    else none
  | .appendDurable epoch head =>
    if state.epoch = some epoch ∧ state.head < head then
      some { state with head }
    else none
  | .grant expected epoch head receipt =>
    if expected = state.revision ∧ state.epoch = some epoch ∧ head = state.head ∧
        receipt.revision = expected + 1 ∧ !(state.grants.any fun grant => decide (grant.name = receipt.name)) then
      some { state with revision := receipt.revision, grants := receipt :: state.grants }
    else none
  | .delete receipt =>
    if state.grants.any (fun grant => decide (receipt = grant)) then some { state with deleted := receipt :: state.deleted }
    else none
  | .settle expected receipt =>
    if expected = state.revision ∧ state.deleted.any (fun grant => decide (receipt = grant)) then
      some { state with revision := expected + 1 }
    else none
  | .admitLocal id =>
    if state.usedSlots.contains id then none
    else some { state with slots := ⟨id, 0, false⟩ :: state.slots, usedSlots := id :: state.usedSlots }
  | .beginIO id => updateSlot state id fun slot =>
    if slot.closed then none else some { slot with inFlight := slot.inFlight + 1 }
  | .closeLocal id => updateSlot state id fun slot => some { slot with closed := true }
  | .drainIO id => updateSlot state id fun slot =>
    if slot.inFlight = 0 then none else some { slot with inFlight := slot.inFlight - 1 }
  | .dropLocal id => do
    let slot ← state.slots.find? (fun slot => slot.id == id)
    if slot.closed ∧ slot.inFlight = 0 then
      some { state with slots := state.slots.filter (fun slot => slot.id != id) }
    else none

def replay (events : List Event) : Option State :=
  events.foldlM step {}

theorem delete_uses_committed_grant {state next : State} {receipt : GrantReceipt}
    (accepted : step state (.delete receipt) = some next) : receipt ∈ state.grants := by
  simp only [step] at accepted
  split at accepted
  · rename_i selected
    obtain ⟨grant, present, same⟩ := List.any_eq_true.mp selected
    have eq : receipt = grant := of_decide_eq_true same
    simpa [eq] using present
  · contradiction

theorem append_observation_uses_installed_epoch {state next : State} {epoch : Epoch} {head : Position}
    (accepted : step state (.appendDurable epoch head) = some next) :
    state.epoch = some epoch := by
  simp only [step] at accepted
  split at accepted
  · rename_i installed
    exact installed.1
  · contradiction

inductive ProviderSlotAction where
  | begin | close | drain | drop

def ProviderSlotAction.allowed (action : ProviderSlotAction) (slot : Slot) : Prop :=
  match action with
  | .begin => slot.closed = false
  | .close => True
  | .drain => slot.inFlight > 0
  | .drop => slot.closed = true ∧ slot.inFlight = 0

def slotAllows (state : State) (id : Nat) (action : ProviderSlotAction) : Prop :=
  ∃ slot ∈ state.slots, slot.id = id ∧ action.allowed slot

def ObservedStep (state : State) (event : Event) : Prop :=
  match event with
  | .install expected epoch => expected = state.revision ∧
      ∀ current, state.epoch = some current → current ≤ epoch
  | .appendDurable epoch head => state.epoch = some epoch ∧ state.head < head
  | .grant expected epoch head receipt => expected = state.revision ∧ state.epoch = some epoch ∧
      head = state.head ∧ receipt.revision = expected + 1 ∧
      ∀ grant ∈ state.grants, grant.name ≠ receipt.name
  | .delete receipt => receipt ∈ state.grants
  | .settle expected receipt => expected = state.revision ∧ receipt ∈ state.deleted
  | .admitLocal id => id ∉ state.usedSlots
  | .beginIO id => slotAllows state id .begin
  | .closeLocal id => slotAllows state id .close
  | .drainIO id => slotAllows state id .drain
  | .dropLocal id => slotAllows state id .drop

private theorem foundSlot {state : State} {id : Nat} {slot : Slot}
    (found : state.slots.find? (fun slot => slot.id == id) = some slot)
    {action : ProviderSlotAction} (allowed : action.allowed slot) : slotAllows state id action :=
  ⟨slot, List.mem_of_find?_eq_some found, by simpa using List.find?_some found, allowed⟩

theorem updateSlot_sound {state next : State} {id : Nat} {change : Slot → Option Slot}
    {action : ProviderSlotAction} (allowed : ∀ slot, (change slot).isSome → action.allowed slot)
    (accepted : updateSlot state id change = some next) : slotAllows state id action := by
  cases found : state.slots.find? (fun slot => slot.id == id) with
  | none => simp [updateSlot, found] at accepted
  | some slot =>
    cases changed : change slot with
    | none => simp [updateSlot, found, changed] at accepted
    | some replacement => exact foundSlot found (allowed slot (by simp [changed]))

theorem step_fn_sound {state next : State} {event : Event}
    (accepted : step state event = some next) : ObservedStep state event := by
  cases event with
  | install expected epoch =>
    simp only [step] at accepted
    split at accepted
    · rename_i valid
      exact ⟨valid.1, fun current h => by simpa [h] using valid.2⟩
    · contradiction
  | appendDurable epoch head =>
    simp only [step] at accepted
    split at accepted
    · assumption
    · contradiction
  | grant expected epoch head receipt =>
    simp only [step] at accepted
    split at accepted
    · rename_i valid
      refine ⟨valid.1, valid.2.1, valid.2.2.1, valid.2.2.2.1, ?_⟩
      intro grant present equal
      have existing : (state.grants.any fun grant => decide (grant.name = receipt.name)) = true :=
        List.any_eq_true.mpr ⟨grant, present, by simp [equal]⟩
      simp [existing] at valid
    · contradiction
  | delete receipt => exact delete_uses_committed_grant accepted
  | settle expected receipt =>
    simp only [step] at accepted
    split at accepted
    · rename_i valid
      obtain ⟨deleted, present, same⟩ := List.any_eq_true.mp valid.2
      exact ⟨valid.1, (of_decide_eq_true same).symm ▸ present⟩
    · contradiction
  | admitLocal id =>
    simp only [step] at accepted
    split at accepted
    · contradiction
    · rename_i fresh
      simpa [ObservedStep] using fresh
  | beginIO id =>
    apply updateSlot_sound (accepted := accepted)
    intro slot changed
    cases closed : slot.closed <;> simp [closed, ProviderSlotAction.allowed] at changed ⊢
  | closeLocal id =>
    exact updateSlot_sound (fun _ _ => trivial) accepted
  | drainIO id =>
    apply updateSlot_sound (accepted := accepted)
    intro slot changed
    by_cases idle : slot.inFlight = 0
    · simp [idle] at changed
    · exact Nat.pos_of_ne_zero idle
  | dropLocal id =>
    cases found : state.slots.find? (fun slot => slot.id == id) with
    | none => simp [step, found] at accepted
    | some slot =>
      by_cases drained : slot.closed = true ∧ slot.inFlight = 0
      · exact foundSlot found drained
      · have refused : step state (.dropLocal id) = none := by simp [step, found, drained]
        rw [refused] at accepted
        contradiction

/-- Any event in a successful replay satisfies its admission law at
the exact state reconstructed from the preceding observations. -/
theorem replay_sound {prior later : List Event} {event : Event} {final : State}
    (ok : replay (prior ++ event :: later) = some final) :
    ∃ s, replay prior = some s ∧ ObservedStep s event := by
  unfold replay at *
  rw [List.foldlM_append] at ok
  cases before : prior.foldlM step ({} : State) with
  | none => simp [before] at ok
  | some s =>
    refine ⟨s, rfl, ?_⟩
    cases accepted : step s event with
    | none => simp [before, List.foldlM_cons, accepted] at ok
    | some next => exact step_fn_sound accepted

end Observations

end RTDB.Reclaim.Exec
