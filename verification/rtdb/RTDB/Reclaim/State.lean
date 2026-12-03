import RTDB.Reclaim.Graph

namespace RTDB.Reclaim

structure Cuts where
  first : Position
  last : Option Position
  deriving DecidableEq, Repr

def Cuts.covers (cuts : Cuts) (c : Position) : Prop :=
  cuts.first ≤ c ∧ ∀ hi, cuts.last = some hi → c ≤ hi

structure Target where
  names : List Name
  cuts : Option Cuts
  suffix : Option Position
  deriving DecidableEq, Repr

structure Root where
  owner : Owner
  target : Target
  deriving DecidableEq, Repr

structure State where
  database : Incarnation
  graph : Graph
  supplied : EdgeRel
  born : Names
  allocations : Name → Option Incarnation
  roots : RootId → Option Root
  ended : Owner → Option Reason
  released : RootId → Option Reason
  dropped : Names
  granted : Names
  dead : Names
  head : Position
  floor : Position
  cutFloor : Position
  epoch : Option Epoch

def State.cutName (s : State) (cut : Position) : Name :=
  .cut ⟨s.database, cut⟩

theorem cut_name_identifies_database {a b : State} {p q : Position}
    (same : a.cutName p = b.cutName q) : a.database = b.database ∧ p = q := by
  have cut := RTDB.Core.Name.cut.inj same
  exact ⟨congrArg RTDB.Core.Cut.incarnation cut, congrArg RTDB.Core.Cut.through cut⟩

def State.notClipped (s : State) : Names
  | .cut cut => s.cutFloor ≤ cut.through
  | _ => True

def State.edges (s : State) : EdgeRel := fun x y =>
  let follows := s.graph.edges x y ∨ s.supplied x y ∨ chain s.head x y
  match y with
  | .cut _ => s.notClipped y ∧ follows
  | _ => follows

def State.live (s : State) (id : RootId) (root : Root) : Prop :=
  s.roots id = some root ∧ s.ended root.owner = none ∧ s.released id = none

def State.inflight (s : State) (x : Name) : Prop :=
  (match x with
    | .cut _ => False
    | name => s.born name) ∧
  ¬ s.dropped x ∧ ∃ producer, s.allocations x = some producer ∧
    s.ended (.session producer) = none

def State.explicitName (s : State) (target : Target) (x : Name) : Prop :=
  match x with
  | .cut _ => x ∈ target.names ∧ s.notClipped x
  | _ => x ∈ target.names

def State.expand (s : State) (target : Target) : Names := fun x =>
  s.explicitName target x ∨
    (∃ cuts c, target.cuts = some cuts ∧ x = s.cutName c ∧ s.cutFloor ≤ c ∧ c ≤ s.head ∧ cuts.covers c) ∨
    (∃ first p, target.suffix = some first ∧ x = .pos p ∧ first ≤ p ∧ p ≤ s.head)

def State.seeds (s : State) : Names := fun x =>
  x = s.cutName s.head ∨ s.inflight x ∨ ∃ id root, s.live id root ∧ s.expand root.target x

def State.reach (s : State) : Names := Reach s.edges s.seeds

def State.grantable (s : State) (x : Name) : Prop :=
  s.born x ∧ ¬ s.reach x ∧ ¬ s.granted x

def State.safe (s : State) : Prop :=
  ∀ x, s.reach x → ¬ (s.granted x ∨ s.dead x)

def State.known (s : State) (target : Target) : Prop :=
  ∀ x, Reach s.edges (s.expand target) x →
    (∃ p, x = .pos p) ∨ (∃ c, x = s.cutName c) ∨ (∃ intake, x = .src intake) ∨
    s.graph.decode x ≠ none

def State.recovery (s : State) : Prop :=
  ∃ id root ckpt, s.live id root ∧ root.owner = .recovery ckpt ∧ s.known root.target

def State.closed (s : State) : Names := fun x => s.granted x ∨ s.dead x

def State.noTrimmed (s : State) : Prop :=
  ∀ p, 0 < p → p ≤ s.floor → ¬ s.reach (.pos p)

def State.inv (s : State) : Prop :=
  s.safe ∧ s.noTrimmed ∧ (∀ x, s.dead x → s.granted x)

theorem State.reach_replace_closed (s : State) (gone settled : Names) :
    ({s with granted := gone, dead := settled} : State).reach = s.reach := rfl

theorem State.reach_replace_floor (s : State) (floor : Position) :
    ({s with floor} : State).reach = s.reach := rfl

theorem State.reach_replace_epoch (s : State) (epoch : Option Epoch) :
    ({s with epoch} : State).reach = s.reach := rfl

end RTDB.Reclaim
