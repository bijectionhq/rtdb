import RTDB.Reclaim.Log
import RTDB.Log.Contract
import Logkeeper.Licence

/-!
Readers leave, the floor rises, and only then is a segment's key destroyed.

`TrimSafe s n` says that no live root reads a row through `n` in the state `s`. It is judged once, and a
deletion lands later. In between, a reader may start from any row above the floor in force. `late_session` is
that history: every reader through the cut has left, a session enters below the cut, and the rows it needs are
the rows about to go.

`Closed s n` is what survives the wait: the graph is legal and its floor is at least `n`. No move of the graph
lowers the floor (`Closed.kept`). So whenever the deletion lands, no live root reads a row through `n` and none
can start to (`sent`). An unknown outcome, a repeated send and a competing sweep are all covered, because `sent`
speaks of every state after the one the deletion was licensed in.

Both are readings of the catalog's `Logkeeper.Licence`. `TrimSafe` is its duty met in one state (`met_iff`) and
`Closed` gives the licence (`Closed.licence`). `late_session_loses` is the loss between the two.

The order is forced. A live root that needs a row through the cut refuses the raise (`raise_refused`), whether
its release was delayed or lost. A release that took effect and lost its reply can be sent again
(`release_again`).

`Move` gives the graph's transitions. Its operations are `apply`. The head and the floor are moved by the log's
owner, and `Op` has no constructor for them.

Scope. This is a law of the reader graph. RTDB's native segment drop does not consult this graph: it requires a
published replacement, and a reader below it is refused or restarts from it. Nothing here says that a key was
destroyed.
-/

namespace RTDB.Reclaim.ReleaseBeforeDeletion

open _root_.Logkeeper.Licence (Later Stable Duty World)

variable {s t : State} {n : Position}

/-- No live root reads a row through `n`, and none can start to. -/
structure Closed (s : State) (n : Position) : Prop where
  legal : s.inv
  floor : n ≤ s.floor

theorem Closed.safe (closed : Closed s n) : TrimSafe s n :=
  fun p positive within => closed.legal.2.1 p positive (Nat.le_trans within closed.floor)

theorem Closed.carried (closed : Closed s n) (legal : t.inv) (forward : s.floor ≤ t.floor) : Closed t n :=
  ⟨legal, Nat.le_trans closed.floor forward⟩

/-! ## Raising the floor -/

/-- The raise. It is lawful when no live root reads through the new floor. -/
theorem raised (legal : s.inv) (safe : TrimSafe s n) : Closed { s with floor := n } n :=
  ⟨⟨legal.1, fun p positive within => safe p positive within, legal.2.2⟩, Nat.le_refl n⟩

/-- A live root that needs a row through the cut refuses the raise. -/
theorem raise_refused {id : RootId} {root : Root} {p : Position} (live : s.live id root)
    (needs : Reach s.edges (s.expand root.target) (.pos p)) (positive : 0 < p) (within : p ≤ n) :
    ¬ TrimSafe s n :=
  fun safe => safe p positive within
    (closure_mono (fun _ _ edge => edge) (fun _ named => .inr (.inr ⟨id, root, live, named⟩)) _ needs)

/-- A release whose reply was lost can be sent again. It changes nothing. -/
theorem release_again {id : RootId} {why : Reason} (legal : s.inv) (done : s.released id ≠ none) :
    apply s none (.release id why) = .ok s := by
  have spent : (s.released id).isNone = false := by
    cases held : s.released id with
    | none => exact absurd held done
    | some _ => rfl
  refine apply_of_draft rfl ?_ legal (fun kept => kept)
  simp [draft, spent]

/-! ## The floor stays in force -/

/-- No operation of the graph moves its floor. -/
theorem floor_kept {epoch : Option Epoch} {op : Op} (accepted : apply s epoch op = .ok t) :
    t.floor = s.floor := by
  classical
  have drafted := (apply_sound accepted).2.2
  cases op <;> simp only [draft] at drafted
  all_goals repeat (first | contradiction | split at drafted)
  all_goals
    cases drafted
    try rfl

/-- One transition of the graph: an operation, a head advance or a floor raise. -/
inductive Move (s : State) : State → Prop where
  | op {t : State} {epoch : Option Epoch} {op : Op} (accepted : apply s epoch op = .ok t) : Move s t
  | head (cut : Position) (forward : s.head ≤ cut) (legal : ({ s with head := cut } : State).inv) :
      Move s { s with head := cut }
  | floor (cut : Position) (forward : s.floor ≤ cut) (applied : cut ≤ s.head) (safe : TrimSafe s cut) :
      Move s { s with floor := cut }

theorem Move.legal (move : Move s t) (legal : s.inv) : t.inv := by
  cases move with
  | op accepted => exact (apply_sound accepted).1
  | head _ _ next => exact next
  | floor _ _ _ safe => exact (raised legal safe).legal

theorem Move.forward (move : Move s t) : s.floor ≤ t.floor := by
  cases move with
  | op accepted => exact Nat.le_of_eq (floor_kept accepted).symm
  | head _ _ _ => exact Nat.le_refl _
  | floor _ forward _ _ => exact forward

theorem Closed.kept (closed : Closed s n) (move : Move s t) : Closed t n :=
  closed.carried (move.legal closed.legal) move.forward

/-! ## A reader that arrives late -/

theorem retain_valid {owner : Owner} {id : RootId} {target : Target} {epoch : Option Epoch}
    (accepted : apply s epoch (.retain owner id target) = .ok t) : target.valid s := by
  classical
  have drafted := (apply_sound accepted).2.2
  simp only [draft] at drafted
  split at drafted
  · contradiction
  · split at drafted
    · contradiction
    · split at drafted
      · contradiction
      · rename_i allowed
        first
          | exact allowed
          | exact Classical.byContradiction allowed

/-- Every root accepted from here on starts, and names positions, above `n`. -/
theorem Closed.late (closed : Closed s n) {owner : Owner} {id : RootId} {target : Target}
    {epoch : Option Epoch} (accepted : apply s epoch (.retain owner id target) = .ok t) :
    (∀ first, target.suffix = some first → n < first) ∧
      ∀ p, (.pos p : Name) ∈ target.names → n < p := by
  have valid := retain_valid accepted
  refine ⟨fun first start => Nat.lt_of_le_of_lt closed.floor (valid.1 first start), fun p named => ?_⟩
  have above : s.floor < p ∧ p ≤ s.head := valid.2.2 _ named
  exact Nat.lt_of_le_of_lt closed.floor above.1

/-! ## The deletion, whenever it lands -/

/-- What a reader can still ask of the log: a row that a live root reaches. This graph records no other owner
that would answer for the row. -/
def readers : Duty State Position := ⟨fun s p => 0 < p ∧ s.reach (.pos p), fun _ _ => False⟩

/-- `TrimSafe` is the duty met in one state. -/
theorem met_iff : readers.Met (fun p => p ≤ n) s ↔ TrimSafe s n :=
  ⟨fun met p positive within reached => met p within ⟨positive, reached⟩,
    fun safe p within asked => safe p asked.1 within asked.2⟩

theorem Closed.stable : Stable Move (fun s => Closed s n) :=
  fun _ _ closed move => closed.kept move

/-- The floor in force is a licence to delete the rows through it. -/
theorem Closed.licence (closed : Closed s n) : readers.Licence Move (fun p => p ≤ n) s :=
  Duty.licence_of Closed.stable (fun _ held => met_iff.mpr held.safe) closed

/-- A deletion licensed in `s` is harmless in every later state `t`: no live root reads a row through `n`, and
no root accepted there starts at one. Nothing is asked about how often it was sent, by whom, or what was
answered. -/
theorem sent (licensed : Closed s n) (later : Later Move s t) :
    TrimSafe t n ∧
      ∀ {owner : Owner} {id : RootId} {target : Target} {epoch : Option Epoch} {next : State},
        apply t epoch (.retain owner id target) = .ok next →
          (∀ first, target.suffix = some first → n < first) ∧
            ∀ p, (.pos p : Name) ∈ target.names → n < p :=
  have closed : Closed t n := Closed.stable.later licensed later
  ⟨closed.safe, fun accepted => closed.late accepted⟩

/-! ## Without the floor, the order fails -/

open Replacement

/-- The floor the finished handoff installs is a licence through its cut. -/
theorem installed_closed {image : RTDB.Core.ObjectName} {prior cut head : Nat}
    (path : Handoff image prior cut head) : Closed (installed image prior cut head) cut := by
  have legal := (apply_sound path.release).1
  have safe : TrimSafe (drained image prior cut head) cut := by
    have bound := trim_bound_safe (drained image prior cut head)
    rw [path.releasedBound] at bound
    exact bound
  exact ⟨⟨legal.1, fun p positive within =>
    safe p positive (Nat.le_trans within (Nat.le_of_eq path.floor)), legal.2.2⟩,
    Nat.le_of_eq path.floor.symm⟩

/-- Every reader through the cut has left and the floor is still the prior cut. A session enters from the prior
cut, and the cut is no longer safe. Once the floor is raised the same request is refused. -/
theorem late_session {image : RTDB.Core.ObjectName} {prior cut head : Nat}
    (path : Handoff image prior cut head) (advance : prior < cut) (applied : cut ≤ head) :
    TrimSafe (drained image prior cut head) cut ∧
      (∃ entered, apply (drained image prior cut head) none
          (.retain (.session image.incarnation) 2 (replayTarget prior)) = .ok entered ∧
        ¬ TrimSafe entered cut) ∧
      apply (installed image prior cut head) none
        (.retain (.session image.incarnation) 2 (replayTarget prior)) = .error .belowFloor := by
  have safe : TrimSafe (drained image prior cut head) cut := by
    have bound := trim_bound_safe (drained image prior cut head)
    rw [path.releasedBound] at bound
    exact bound
  let root : Root := ⟨.session image.incarnation, replayTarget prior⟩
  let entered : State := { drained image prior cut head with
    roots := put 2 (some root) (drained image prior cut head).roots }
  have seeds : Subset entered.seeds (pinned image prior cut head).seeds := by
    intro x seed
    rcases seed with atHead | allocated | ⟨id, held, live, named⟩
    · exact .inl atHead
    · exact .inr (.inl allocated)
    · by_cases two : id = 2
      · subst id
        have same : root = held := Option.some.inj live.1
        have first : (pinned image prior cut head).roots 1 = some held := congrArg some same
        exact .inr (.inr ⟨1, held, ⟨first, rfl, rfl⟩, named⟩)
      · by_cases zero : id = 0
        · subst id
          exact .inr (.inr ⟨0, held, ⟨live.1, live.2.1, rfl⟩, named⟩)
        · by_cases one : id = 1
          · subst id
            have gone := live.2.2
            cases gone
          · have absent := live.1
            simp [entered, drained, dropReader, pinned, reading, staged, put, zero, one, two] at absent
  have legal : entered.inv := by
    refine ⟨fun _ _ closed => closed.elim id id, fun p positive within reached => ?_, fun _ dead => dead⟩
    exact pin_safe image prior cut head (Nat.le_of_lt advance) p positive within
      (closure_mono (fun _ _ edge => edge) seeds _ reached)
  have keeps : (drained image prior cut head).recovery → entered.recovery := by
    rintro ⟨id, held, checkpoint, ⟨value, active, free⟩, own, known⟩
    have other : id ≠ 2 := by
      intro same
      subst id
      have absent : (none : Option Root) = some held := value
      cases absent
    exact ⟨id, held, checkpoint, ⟨by simpa [entered, put, other] using value, active, free⟩, own, known⟩
  have valid : (replayTarget prior).valid (drained image prior cut head) := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p start
    have next : prior + 1 = p := Option.some.inj start
    rw [← next]
    exact Nat.lt_succ_self prior
  have accepted : apply (drained image prior cut head) none
      (.retain (.session image.incarnation) 2 (replayTarget prior)) = .ok entered := by
    refine apply_of_draft rfl ?_ legal keeps
    have active : (drained image prior cut head).ended (.session image.incarnation) = none := rfl
    have fresh : (drained image prior cut head).roots 2 = none := rfl
    have free : (drained image prior cut head).released 2 = none := rfl
    have ordinary : recoveryOwner (.session image.incarnation) = false := rfl
    simp [draft, active, fresh, free, valid, ordinary] <;> rfl
  have live : entered.live 2 root := ⟨rfl, rfl, rfl⟩
  exact ⟨safe, ⟨entered, accepted, suffix_blocker live rfl advance applied⟩, path.stale⟩

/-- That history loses rows. Before the raise the deletion is harmless in the state that was read, there is no
licence, and in some history a live root asks for a row that is gone. -/
theorem late_session_loses {image : RTDB.Core.ObjectName} {prior cut head : Nat}
    (path : Handoff image prior cut head) (advance : prior < cut) (applied : cut ≤ head) :
    readers.Met (fun p => p ≤ cut) (drained image prior cut head) ∧
      ¬ ∀ w : World State Position,
        Later (_root_.Logkeeper.Licence.Step Move (fun p => p ≤ cut))
          (World.intact (drained image prior cut head)) w → readers.Answered w := by
  obtain ⟨safe, ⟨entered, accepted, blocked⟩, _⟩ := late_session path advance applied
  refine ⟨met_iff.mpr safe, fun answered => blocked ?_⟩
  have licence : readers.Licence Move (fun p => p ≤ cut) (drained image prior cut head) :=
    Duty.never_loses_iff.mp answered
  exact met_iff.mp (licence entered (Later.one (.op accepted)))

end RTDB.Reclaim.ReleaseBeforeDeletion
