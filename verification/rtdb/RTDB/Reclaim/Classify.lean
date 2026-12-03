import RTDB.Reclaim.Safety

namespace RTDB.Reclaim

inductive ReadOutcome where
  | fault
  | refusal (reason : Reason)
  deriving DecidableEq, Repr

def Root.covers (root : Root) (database : Incarnation) (cut : Position) : Prop :=
  RTDB.Core.Name.cut ⟨database, cut⟩ ∈ root.target.names ∨ ∃ cuts, root.target.cuts = some cuts ∧ cuts.covers cut

noncomputable def classify (s : State) (clipReason : Position → Reason) (id : RootId)
    (cut : Position) : ReadOutcome := by
  classical
  exact if cut < s.cutFloor then .refusal (clipReason cut) else
    match s.roots id with
    | none => .refusal .released
    | some root =>
      match (s.released id).or (s.ended root.owner) with
      | some reason => .refusal reason
      | none => if cut ≤ s.head ∧ root.covers s.database cut then .fault else .refusal .floor

def State.liveSessionRoot (s : State) (session : Incarnation) (id : RootId) (root : Root) : Prop :=
  s.live id root ∧ root.owner = .session session

noncomputable def classifySession (s : State) (clipReason : Position → Reason)
    (session : Incarnation) (cut : Position) : ReadOutcome := by
  classical
  exact if cut < s.cutFloor then .refusal (clipReason cut) else
    match s.ended (.session session) with
    | some reason => .refusal reason
    | none =>
      if cut ≤ s.head ∧ ∃ id root, s.liveSessionRoot session id root ∧ root.covers s.database cut then
        .fault
      else if ∃ id root, s.liveSessionRoot session id root then .refusal .floor
      else .refusal .released

theorem classify_session_covering {s : State} {clipReason : Position → Reason}
    {session : Incarnation} {id : RootId} {root : Root} {cut : Position}
    (live : s.liveSessionRoot session id root) (retained : s.cutFloor ≤ cut)
    (applied : cut ≤ s.head) (covers : root.covers s.database cut) :
    classifySession s clipReason session cut = .fault := by
  classical
  have active : s.ended (.session session) = none := live.2 ▸ live.1.2.1
  have covering : ∃ id root, s.liveSessionRoot session id root ∧ root.covers s.database cut :=
    ⟨id, root, live, covers⟩
  simp [classifySession, Nat.not_lt_of_ge retained, active, applied, covering]

theorem classify_session_ended {s : State} {clipReason : Position → Reason}
    {session : Incarnation} {cut : Position} {reason : Reason} (retained : s.cutFloor ≤ cut)
    (ended : s.ended (.session session) = some reason) :
    classifySession s clipReason session cut = .refusal reason := by
  simp [classifySession, Nat.not_lt_of_ge retained, ended]

theorem classify_session_clipped {s : State} {clipReason : Position → Reason}
    {session : Incarnation} {cut : Position} (clipped : cut < s.cutFloor) :
    classifySession s clipReason session cut = .refusal (clipReason cut) := by
  simp [classifySession, clipped]

theorem classify_exact {s : State} {clipReason : Position → Reason} {id : RootId}
    {root : Root} {cut : Position} (live : s.live id root) (retained : s.cutFloor ≤ cut)
    (applied : cut ≤ s.head) (covers : root.covers s.database cut) :
    classify s clipReason id cut = .fault := by
  classical
  simp [classify, Nat.not_lt_of_ge retained, live.1, live.2.1, live.2.2, applied, covers]

theorem missing_implies_ended {s : State} (inv : s.inv) (store : Physical s)
    {id : RootId} {root : Root} {x : Name} (member : s.expand root.target x)
    (written : store.put x) (absent : ¬ store.present x) :
    ¬ s.live id root := by
  intro live
  have reached : s.reach x := .seed (Or.inr (Or.inr ⟨id, root, live, member⟩))
  exact absent (live_roots_present inv store reached written)

theorem clip_classifies {s : State} {clipReason : Position → Reason}
    {id : RootId} {cut : Position} (removed : cut < s.cutFloor) :
    classify s clipReason id cut = .refusal (clipReason cut) := by
  simp [classify, removed]

theorem clip_unreaches_below {s : State} {rotation erased cut : Position}
    (rotationApplied : rotation ≤ s.head) (older : cut < rotation)
    (virtual : ∀ x, ¬ (s.clipped rotation erased).edges x (s.cutName cut))
    (noAllocation : s.allocations (s.cutName cut) = none) :
    ¬ (s.clipped rotation erased).reach (s.cutName cut) := by
  intro reached
  cases reached with
  | edge _ incoming => exact virtual _ incoming
  | seed seeded =>
    rcases seeded with current | inflight | ⟨id, root, live, expanded⟩
    · have eq := congrArg RTDB.Core.Cut.through (RTDB.Core.Name.cut.inj current)
      change cut = s.head at eq
      exact (Nat.not_lt_of_ge rotationApplied) (eq ▸ older)
    · obtain ⟨_, _, producer, identified, _⟩ := inflight
      change s.allocations (s.cutName cut) = some producer at identified
      rw [noAllocation] at identified
      contradiction
    · rcases expanded with explicit | ⟨range, c, selected, eq, retained, _, _⟩ |
        ⟨position, p, suffix, eq, _, _⟩
      · have clippedRoot := live.1
        unfold State.clipped at clippedRoot
        cases before : s.roots id with
        | none => simp [before] at clippedRoot
        | some old =>
          cases clipped : old.target.clip rotation with
          | none => simp [before, clipped] at clippedRoot
          | some target =>
            simp [before, clipped] at clippedRoot
            subst root
            rw [Target.clipped_names clipped] at explicit
            have retained := (List.mem_filter.mp explicit).2
            exact (Nat.not_le_of_lt older) (by simpa [State.cutName] using retained)
      · have eq := congrArg RTDB.Core.Cut.through (RTDB.Core.Name.cut.inj eq)
        change cut = c at eq
        subst c
        exact (Nat.not_le_of_lt older) (Nat.le_trans (Nat.le_max_right _ _) retained)
      · contradiction

end RTDB.Reclaim
