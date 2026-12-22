import RTDB.System.Compose.LogkeeperJournal

set_option autoImplicit false

/-!
# Every run of the keepers is a log trace of the backend

Bijection's flagship (`LostAckRun`) quantifies over a `LogRun`: service states joined by
`LogkeeperJournal.Moves` from a cold keeper and a zero floor. This module says which facts about an
execution make it one, so that nobody has to exhibit the `Act` of each step.

`Execution` holds exactly those facts:

1. **`Step`.** Each change of the log is one step of the ideal Logkeeper system, from a database born
   cold. Owner: Logkeeper, whose keeper, writer, seal and key-home code refines `Ideal.Step`.
2. **`Framed`.** A record written to the head's segment carries a frame. Owner: RTDB, whose seat
   appends only frames it encoded.
3. **The floor.** RTDB's released floor starts at zero, never falls, and rises only to a position a
   checkpoint covers. Owner: RTDB's trim basis.

`realizes` derives the trace: every keeper step is then a request the backend serves or a quiet step.
In particular a claim needs no separate evidence that its segment is fresh or its epoch current, and an
append none that it extends the installed hot segment: `step_shape` reads those from the step. The
trace has the keepers' own states and RTDB's own floors, and `Names` says which steps its labels name
as appends and claims, which is what a `Scenario` asks of a trace.

A replaced writer can still write to its own old segment, before it learns of the fence and even
after the head moved on. That is a step of the keepers, and `late_write` shows it is quiet: it reaches
no position of the journal and consumes no request.
-/

namespace RTDB.System.Compose.KeeperRun

open _root_.Logkeeper.Ideal
open LogkeeperJournal

variable {V W D X : Type} {H : ChainHash D (Database.Slot V)} {d0 : D}

/-- A record written to the head's segment carries a frame. -/
def Framed (s t : Sys Nat W (Database.Slot V) X) : Prop :=
  ∀ S, s.head = .hot S → s.gen S ≠ none → t.wlen S = s.wlen S + 1 →
    t.log S (s.wlen S + 1) ≠ none

/-- Every keeper step is quiet, installs a fresh hot segment, or writes one frame at the next
position of the installed hot segment. -/
theorem step_shape {s t : Sys Nat W (Database.Slot V) X} (step : Step H d0 s t)
    (framed : Framed s t) :
    Quiet s t ∨
      (∃ S, s.installed S = none ∧ t.head = .hot S ∧ t.installed S ≠ none ∧ t.wlen = s.wlen) ∨
      ∃ S frame g installedAt, s.head = .hot S ∧ s.gen S = some g ∧
        s.installed S = some installedAt ∧ s.wlen S + 1 ≤ g.lastAllowed ∧
        t = written s S (some frame) := by
  have install : ∀ S now, upd s.installed S (some now) S ≠ none := by
    intro S now empty
    rw [upd_same] at empty
    cases empty
  cases step with
  | genesis S g _ fresh _ =>
    refine .inl ⟨fun T serving => ?_, rfl⟩
    show upd s.wlen S (g.base - 1) T = s.wlen T
    rw [upd_apply]
    split
    · next same =>
      subst same
      exact absurd fresh serving.2
    · rfl
  | write S r g installedAt gen installed fits =>
    by_cases hot : s.head = .hot S
    · cases r with
      | none =>
        have declared : s.gen S ≠ none := by
          intro absent
          rw [gen] at absent
          cases absent
        have said := framed S hot declared (upd_same s.wlen S (s.wlen S + 1))
        have empty : (if S = S ∧ s.wlen S + 1 = s.wlen S + 1 then (none : Database.Slot V)
            else s.log S (s.wlen S + 1)) = none := if_pos ⟨rfl, rfl⟩
        exact absurd empty said
      | some frame =>
        exact .inr (.inr ⟨S, frame, g, installedAt, hot, gen, installed, fits, rfl⟩)
    · refine .inl ⟨fun T serving => ?_, rfl⟩
      show upd s.wlen S (s.wlen S + 1) T = s.wlen T
      rw [upd_apply]
      split
      · next same =>
        subst same
        exact absurd serving.1 hot
      · rfl
  | sealTo _ _ _ nx _ _ _ _ next _ =>
    cases nx with
    | hot S' =>
      obtain ⟨_, _, _, fresh, _⟩ := next
      exact .inr (.inl ⟨S', fresh, rfl, install S' s.now, rfl⟩)
    | cold _ => exact .inl ⟨fun _ _ => rfl, rfl⟩
    | done _ => exact .inl ⟨fun _ _ => rfl, rfl⟩
  | wake S' _ _ _ _ _ _ fresh _ _ =>
    exact .inr (.inl ⟨S', fresh, rfl, install S' s.now, rfl⟩)
  | _ => exact .inl ⟨fun _ _ => rfl, rfl⟩

/-- What the label `a` says of the keeper step it labels: a record written to the head's segment is
the append `issuer` asked for at that position, and an installed segment is a claim of `issuer`. -/
structure Names (home : DatabaseId) (issuer : SessionId) (a : Act)
    (s t : Sys Nat W (Database.Slot V) X) : Prop where
  append : ∀ S, s.head = .hot S → s.gen S ≠ none → t.wlen S = s.wlen S + 1 →
    ∃ epoch proposal digest,
      a = .serve ⟨home, issuer, .append epoch (s.wlen S + 1) proposal digest⟩
  claim : ∀ S, s.installed S = none → t.installed S ≠ none →
    ∃ epoch guard proposal, a = .serve ⟨home, issuer, .claim epoch guard proposal⟩

/-- A quiet step writes nothing to the head's segment and installs nothing, so any label names it. -/
theorem quiet_names {s t : Sys Nat W (Database.Slot V) X} (quiet : Quiet s t) (home : DatabaseId)
    (issuer : SessionId) (a : Act) : Names home issuer a s t where
  append S hot declared longer := by
    have same := quiet.1 S ⟨hot, declared⟩
    omega
  claim S fresh installed := by
    rw [quiet.2] at installed
    exact absurd fresh installed

/-- Every framed keeper step is a transition of the backend, from any service state over it. -/
theorem moves_of_step (home : DatabaseId) (issuer : SessionId) (c : Service W V X)
    {t : Sys Nat W (Database.Slot V) X} (step : Step H d0 c.keeper t)
    (framed : Framed c.keeper t) :
    ∃ a u, Moves H d0 home c a u ∧ u.keeper = t ∧ u.floor = c.floor ∧
      Names home issuer a c.keeper t := by
  rcases step_shape step framed with quiet | ⟨S, fresh, hot, installed, wlen⟩ |
    ⟨S, frame, g, installedAt, hot, gen, installed, fits, same⟩
  · exact ⟨.keep, { c with keeper := t }, Moves.keep c t step quiet, rfl, rfl,
      quiet_names quiet home issuer .keep⟩
  · refine ⟨.serve ⟨home, issuer, .claim t.ver Writer.Guard.none 0⟩, c.serving _ t,
      Moves.serve c _ t (Serves.claim home issuer t.ver Writer.Guard.none 0 c.keeper t S step fresh
        hot installed rfl) rfl, rfl, rfl, ⟨?_, ?_⟩⟩
    · intro T _ _ longer
      rw [wlen] at longer
      omega
    · intro _ _ _
      exact ⟨_, _, _, rfl⟩
  · subst same
    refine ⟨.serve ⟨home, issuer, .append c.keeper.ver (c.keeper.wlen S + 1) 0 frame.stored.digest⟩,
      c.serving _ (written c.keeper S (some frame)),
      Moves.serve c _ _ (Serves.append home issuer c.keeper.ver 0 frame.stored.digest c.keeper S g
        installedAt frame hot gen installed fits rfl rfl) rfl, rfl, rfl, ⟨?_, ?_⟩⟩
    · intro T serving _ _
      have same : T = S := by injection serving.symm.trans hot
      subst same
      exact ⟨_, _, _, rfl⟩
    · intro T fresh later
      exact (later fresh).elim

/-- A write to a segment the head no longer names is a quiet step of the backend. -/
theorem late_write (home : DatabaseId) (c : Service W V X) {S installedAt : Nat}
    {slot : Database.Slot V} {g : Genesis Nat W} (gen : c.keeper.gen S = some g)
    (installed : c.keeper.installed S = some installedAt)
    (fits : c.keeper.wlen S + 1 ≤ g.lastAllowed) (moved : c.keeper.head ≠ .hot S) :
    Moves H d0 home c .keep { c with keeper := written c.keeper S slot } := by
  refine Moves.keep c _ (Step.write _ S slot g installedAt gen installed fits)
    ⟨fun T serving => ?_, rfl⟩
  show upd c.keeper.wlen S (c.keeper.wlen S + 1) T = c.keeper.wlen T
  rw [upd_apply]
  split
  · next same =>
    subst same
    exact absurd serving.1 moved
  · rfl

/-- `Framed` is needed: a slot without a frame written to the head's segment is not quiet, and no
request asks for one. -/
theorem unframed_write_not_quiet {s : Sys Nat W (Database.Slot V) X} {S : Nat}
    (hot : s.head = .hot S) (declared : s.gen S ≠ none) : ¬ Quiet s (written s S none) := by
  intro quiet
  have same : (written s S none).wlen S = s.wlen S := quiet.1 S ⟨hot, declared⟩
  have longer : (written s S none).wlen S = s.wlen S + 1 := upd_same s.wlen S (s.wlen S + 1)
  omega

/-- The facts that make an execution a log trace: the keepers' states and RTDB's released floors. -/
structure Execution (H : ChainHash D (Database.Slot V)) (d0 : D) (W X : Type) where
  keeper : Nat → Sys Nat W (Database.Slot V) X
  floor : Nat → Nat
  born : ∃ root log0, keeper 0 = Sys.init root log0
  unreleased : floor 0 = 0
  /-- Either the keepers take one step under a standing floor, or the floor moves under standing
  keepers, and then only up and only to a covered position. -/
  next : ∀ n,
    (Step H d0 (keeper n) (keeper (n + 1)) ∧ Framed (keeper n) (keeper (n + 1)) ∧
        floor (n + 1) = floor n) ∨
      (keeper (n + 1) = keeper n ∧
        (floor (n + 1) = floor n ∨
          floor n ≤ floor (n + 1) ∧ CheckpointCovers H d0 (keeper n) (floor (n + 1))))

/-- The ideal Logkeeper system as a `Machine`: a database born cold, and each move one `Step` of
the keepers or a stutter, the floor moving under standing keepers. Its runs are relational runs in
the form Bijection's `Spine.Simulates` takes, so the keepers' layer composes with the spine like
RTDB's own machines. -/
def ideal (H : ChainHash D (Database.Slot V)) (d0 : D) (W X : Type) :
    Machine (Sys Nat W (Database.Slot V) X) Unit where
  initial s := ∃ root log0, s = Sys.init root log0
  next s _ t := Step H d0 s t ∨ t = s

namespace Execution

variable (r : Execution H d0 W X)

/-- The keepers' states of an execution are a run of the ideal machine. -/
def run : Run (ideal H d0 W X) where
  state := r.keeper
  action _ := ()
  initial := r.born
  next n := by
    rcases r.next n with ⟨step, _, _⟩ | ⟨same, _⟩
    · exact .inl step
    · exact .inr same

/-- The service state `c` is the execution's at time `n`. -/
structure At (n : Nat) (c : Service W V X) : Prop where
  keeper : c.keeper = r.keeper n
  floor : c.floor = r.floor n

theorem advance (home : DatabaseId) (issuer : SessionId) (n : Nat) (c : Service W V X)
    (here : r.At n c) :
    ∃ a u, Moves H d0 home c a u ∧ r.At (n + 1) u ∧
      Names home issuer a (r.keeper n) (r.keeper (n + 1)) := by
  obtain ⟨keeper, floor⟩ := here
  rcases r.next n with ⟨step, framed, still⟩ | ⟨same, still | ⟨raised, covers⟩⟩
  · rw [← keeper] at step framed
    obtain ⟨a, u, move, reached, kept, names⟩ := moves_of_step home issuer c step framed
    rw [keeper] at names
    exact ⟨a, u, move, ⟨reached, kept.trans (floor.trans still.symm)⟩, names⟩
  · have quiet : Quiet (r.keeper n) (r.keeper (n + 1)) := by
      rw [same]
      exact ⟨fun _ _ => rfl, rfl⟩
    exact ⟨.idle, c, Moves.idle c, ⟨keeper.trans same.symm, floor.trans still.symm⟩,
      quiet_names quiet home issuer .idle⟩
  · have quiet : Quiet (r.keeper n) (r.keeper (n + 1)) := by
      rw [same]
      exact ⟨fun _ _ => rfl, rfl⟩
    rw [← floor] at raised
    rw [← keeper] at covers
    exact ⟨.reclaim (r.floor (n + 1)), { c with floor := r.floor (n + 1) },
      Moves.reclaim c _ raised covers, ⟨keeper.trans same.symm, rfl⟩,
      quiet_names quiet home issuer _⟩

/-- The service states of the execution, one keeper state and floor at a time. -/
noncomputable def path (home : DatabaseId) (issuer : Nat → SessionId) :
    (n : Nat) → { c : Service W V X // r.At n c }
  | 0 => ⟨{ keeper := r.keeper 0, floor := r.floor 0, heads := fun _ => none }, ⟨rfl, rfl⟩⟩
  | n + 1 =>
    ⟨(r.advance home (issuer n) n (path home issuer n).1 (path home issuer n).2).choose_spec.choose,
      (r.advance home (issuer n) n (path home issuer n).1
        (path home issuer n).2).choose_spec.choose_spec.2.1⟩

/-- **Every execution is a log trace.** The states and acts satisfy the fields of Bijection's
`LogRun`; the states are the execution's own, and `issuer n` is the session the label at time `n`
names when that step is an append or a claim. -/
theorem realizes (home : DatabaseId) (issuer : Nat → SessionId) :
    ∃ (states : Nat → Service W V X) (acts : Nat → Act),
      (∃ root log0, (states 0).keeper = Sys.init root log0 ∧ (states 0).floor = 0) ∧
      (∀ n, Moves H d0 home (states n) (acts n) (states (n + 1))) ∧
      ∀ n, (states n).keeper = r.keeper n ∧ (states n).floor = r.floor n ∧
        Names home (issuer n) (acts n) (r.keeper n) (r.keeper (n + 1)) := by
  refine ⟨fun n => (r.path home issuer n).1,
    fun n => (r.advance home (issuer n) n (r.path home issuer n).1
      (r.path home issuer n).2).choose, ?_, fun n => ?_, fun n => ?_⟩
  · obtain ⟨root, log0, cold⟩ := r.born
    exact ⟨root, log0, cold, r.unreleased⟩
  · exact (r.advance home (issuer n) n (r.path home issuer n).1
      (r.path home issuer n).2).choose_spec.choose_spec.1
  · exact ⟨(r.path home issuer n).2.keeper, (r.path home issuer n).2.floor,
      (r.advance home (issuer n) n (r.path home issuer n).1
        (r.path home issuer n).2).choose_spec.choose_spec.2.2⟩

end Execution

/-! ## The served history has no holes

Bijection's spine (`SpineServed.served_writer`, D.runs for the frame codec `Codec.slots`) needs `framed`: every slot
of the history a deployment run serves is a written frame, never a hole. `served_framed` gives it for every run of the
Logkeeper-backed deployment, every database and every time. Its one premise is the keeper's: a framed keeper step
(`Framed`: a record written to the head's segment carries a frame) from a reachable state keeps the installed journal
hole-free (`StepKeepsHoleFree`). Everything between that and the deployment is proved here: a born database's journal
is empty (`holeFree_init`), every backend move's keeper step is framed (`Moves.framed`: quiet steps write nothing to the
head's segment, a served append writes the request's frame, a served head inquiry writes nothing, a served claim
installs a segment and writes nothing), and naming slots at their positions (`addressAt`) keeps frames frames. -/

section HoleFree

variable {home : DatabaseId}
  {others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop}

/-- Every committed position of keeper state `a` holds a written frame. -/
def HoleFree (a : Sys Nat W (Database.Slot V) X) : Prop :=
  ∀ slot ∈ (RTDB.Log.Logkeeper.journal a).history, slot.isSome = true

/-- The keeper's obligation: a framed keeper step from a reachable state keeps the installed journal hole-free. -/
def StepKeepsHoleFree (H : ChainHash D (Database.Slot V)) (d0 : D) (W X : Type) : Prop :=
  ∀ a b : Sys Nat W (Database.Slot V) X, Reachable H d0 a → Step H d0 a b → Framed a b →
    HoleFree a → HoleFree b

/-- A database born cold has an empty journal, so no hole. -/
theorem holeFree_init (root : Nat → Database.Slot V) (log0 : Nat → Nat → Database.Slot V) :
    HoleFree (Sys.init (K := Nat) (W := W) (X := X) root log0) := by
  intro slot mem
  rw [RTDB.Log.Logkeeper.journal_init_empty] at mem
  cases mem

/-- A quiet step writes nothing to the head's segment. -/
theorem framed_of_quiet {s t : Sys Nat W (Database.Slot V) X} (quiet : Quiet s t) : Framed s t := by
  intro S hot declared longer
  have same := quiet.1 S ⟨hot, declared⟩
  exfalso
  omega

/-- A served append writes its frame. -/
theorem framed_written {s : Sys Nat W (Database.Slot V) X} {S : Nat} {frame : Core.Framed V} :
    Framed s (written s S (some frame)) := by
  intro T _ _ longer
  show (if T = S ∧ s.wlen T + 1 = s.wlen S + 1 then (some frame : Database.Slot V)
    else s.log T (s.wlen T + 1)) ≠ none
  split
  · exact Option.some_ne_none _
  · next other =>
    exfalso
    have grown : upd s.wlen S (s.wlen S + 1) T = s.wlen T + 1 := longer
    rw [upd_apply] at grown
    split at grown
    · next same => exact other ⟨same, by rw [same]⟩
    · omega

/-- A served head inquiry writes nothing. -/
theorem framed_invoked {s : Sys Nat W (Database.Slot V) X} {round : Nat} : Framed s (invoked s round) := by
  intro T _ _ longer
  exfalso
  have same : s.wlen T = s.wlen T + 1 := longer
  omega

/-- A served claim installs a fresh segment and writes nothing to the head's segment: only a genesis (of a segment not
yet declared) and a write change a write length, and a write installs nothing. -/
theorem framed_claim {s t : Sys Nat W (Database.Slot V) X} {S : Nat} (step : Step H d0 s t)
    (fresh : s.installed S = none) (installed : t.installed S ≠ none) : Framed s t := by
  cases step with
  | genesis T g _ absent _ =>
    intro U _ declared longer
    exfalso
    have grown : upd s.wlen T (g.base - 1) U = s.wlen U + 1 := longer
    rw [upd_apply] at grown
    split at grown
    · next same =>
      subst same
      exact declared absent
    · omega
  | write T r g installedAt gen _ fits => exact absurd fresh installed
  | _ =>
    intro U _ _ longer
    exfalso
    have same : s.wlen U = s.wlen U + 1 := longer
    omega

/-- Every move of the backend leaves the keepers alone or takes one framed keeper step. -/
theorem Moves.framed {s t : Service W V X} {a : Act} (move : Moves H d0 home s a t) :
    t.keeper = s.keeper ∨ (Step H d0 s.keeper t.keeper ∧ Framed s.keeper t.keeper) := by
  cases move with
  | idle => exact .inl rfl
  | keep _ step quiet => exact .inr ⟨step, framed_of_quiet quiet⟩
  | serve _ _ served _ =>
    refine .inr ⟨served.step, ?_⟩
    cases served with
    | claim _ _ _ _ _ _ _ _ step fresh _ installed _ => exact framed_claim step fresh installed
    | append => exact framed_written
    | head => exact framed_invoked
  | reclaim _ _ _ => exact .inl rfl

/-- **The served history has no holes.** In every run of the Logkeeper-backed deployment, every slot of every
database's served history at every time is a written frame (Bijection `SpineServed`'s `framed`). -/
theorem served_framed (keeps : StepKeepsHoleFree H d0 W X)
    (run : Run (machine (backend H d0 home others))) (time : Nat) (db : DatabaseId) :
    ∀ slot ∈ ((run.state time).database db).journal.view.history, slot.isSome = true := by
  have keeper : HoleFree (run.state time).log.keeper := by
    induction time with
    | zero =>
      obtain ⟨root, log0, start, _⟩ := run.initial.1
      rw [start]
      exact holeFree_init root log0
    | succ time ih =>
      rcases Moves.framed (Next.log_project (run.next time)) with same | ⟨step, framed⟩
      · rw [same]
        exact ih
      · exact keeps _ _ (reachable run time) step framed ih
  intro slot mem
  by_cases same : db = home
  · rw [database_journal_home run time same] at mem
    have mapped : slot ∈ (RTDB.Log.Logkeeper.journal (run.state time).log.keeper).history.mapIdx
        (fun i slot => addressAt (i + 1) slot) := mem
    obtain ⟨i, inside, found⟩ := List.mem_iff_getElem.mp mapped
    rw [List.getElem_mapIdx] at found
    rw [← found]
    simp only [addressAt, Option.isSome_map]
    exact keeper _ (List.getElem_mem ..)
  · rw [database_journal_other run time same] at mem
    simp [emptyJournal] at mem

end HoleFree

end RTDB.System.Compose.KeeperRun
