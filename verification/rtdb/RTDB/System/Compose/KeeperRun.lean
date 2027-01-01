import RTDB.System.Compose.LogkeeperJournal

set_option autoImplicit false

/-!
# Every run of the keepers is a log trace of the backend

**Not for new proofs.** `Names`, `moves_of_step`, `Execution.realizes` and `served_framed` number an epoch by the
version of the register, which production does not. RTDB uses `RecordedRun` and `RecordedJournal.served_framed`
instead. They stay for proofs outside this repository that import them, and go when none does.
`Execution`, `Framed`, `step_shape` and `Clean` are shared by both.

A log trace is a sequence of service states joined by
`LogkeeperJournal.Moves` from a cold keeper and a zero floor. This module says which facts about an
execution make it one, so that nobody has to exhibit the `Act` of each step.

`Execution` holds exactly those facts:

1. **`Step`.** Each change of the log is one step of the ideal Logkeeper system, from a database born
   cold. Owner: Logkeeper, whose keeper, writer, seal and key-home code refines `Ideal.Step`.
2. **`Framed`.** `rust/crates/log/src/frame.rs#AppendBatch::new` encodes each frame at the position checked by
   `rust/crates/log/src/adapter_step.rs#member_position`.
   `rust/crates/log/src/writer.rs#Writer::append_on` submits the batch to Logkeeper.
3. **The floor.** RTDB's released floor starts at zero, never falls, and rises only to a position a checkpoint covers.
   `rust/crates/writer/src/pipeline/flush.rs#FlushWriter::trim_prepared` checks the publication and drop limit before
   `rust/crates/writer/src/pipeline/flush.rs#FlushWriter::trim_log` calls `rust/crates/log/src/admin.rs#Admin::trim`.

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
            else s.log S (s.wlen S + 1)) = none := ite_eq_left ⟨rfl, rfl⟩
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
  keepers, and then only up and only to a covered position. A covered position need not have a stored
  image (`StandingImage`). -/
  next : ∀ n,
    (Step H d0 (keeper n) (keeper (n + 1)) ∧ Framed (keeper n) (keeper (n + 1)) ∧
        floor (n + 1) = floor n) ∨
      (keeper (n + 1) = keeper n ∧
        (floor (n + 1) = floor n ∨
          floor n ≤ floor (n + 1) ∧ CheckpointCovers H d0 (keeper n) (floor (n + 1))))

/-- The ideal Logkeeper system as a `Machine`: a database born cold, and each move one `Step` of
the keepers or a stutter, the floor moving under standing keepers. Its runs are relational runs,
so the keepers' layer composes like RTDB's own machines. -/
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

/-- **Every execution is a log trace.** The states and acts satisfy the clauses
of a log trace; the states are the execution's own, and `issuer n` is the session the label at time `n`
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

Every slot of the history a deployment run serves is a written frame, never a hole. `served_framed` gives it for
every run of the Logkeeper-backed deployment, every database and every time. Its only premise is `H-inj`, the chain-hash
premise every invariant of the ideal keepers rests on (`reachable_inv`).

Hole-freedom of the journal alone is not inductive: an unframed record written to the hot segment and not yet admitted
leaves the journal whole, and the quorum admission that later commits it is a framed step that opens a hole. The
inductive statement is `Clean`, which also covers what is written and not yet committed: the sealed history holds
frames through the frontier, the hot segment holds frames above the frontier through everything written to it, and a
segment no head installed has nothing written above its base. A database born cold is clean (`Clean.init`), every
framed keeper step from a reachable state keeps it clean (`Clean.step`), and a clean reachable state has a hole-free
journal (`Clean.holeFree`): the journal reads the sealed history through the frontier and the hot segment through a
committed position, and a committed position is written (`Inv.effective_written`). Every backend move's keeper step is
framed (`Moves.framed`: quiet steps write nothing to the head's segment, a served append writes the request's frame, a
served head inquiry writes nothing, a served claim installs a segment and writes nothing), and naming slots at their
positions (`addressAt`) keeps frames frames. -/

section HoleFree

variable {home : DatabaseId}
  {others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop}

/-- Every committed position of keeper state `a` holds a written frame. -/
def HoleFree (a : Sys Nat W (Database.Slot V) X) : Prop :=
  ∀ slot ∈ (RTDB.Log.Logkeeper.journal a).history, slot.isSome = true

/-- What keeps the journal hole-free along a run: the sealed history holds frames through the frontier, the hot
segment holds frames above the frontier through everything written to it, and a segment no head installed has nothing
written above its base. -/
structure Clean (a : Sys Nat W (Database.Slot V) X) : Prop where
  sealed : ∀ p, 0 < p → p ≤ a.frontier → (a.hist p).isSome = true
  hot : ∀ S, a.head = .hot S → ∀ p, a.frontier < p → p ≤ a.wlen S → (a.log S p).isSome = true
  idle : ∀ S g, a.gen S = some g → a.installed S = none → a.wlen S ≤ g.base - 1

private theorem isSome_of_ne {α : Type} {o : Option α} (present : o ≠ none) : o.isSome = true := by
  cases o with
  | none => exact absurd rfl present
  | some _ => rfl

/-- A database born cold is clean: its frontier is zero, its head cold, and no segment is declared. -/
theorem Clean.init (root : Nat → Database.Slot V) (log0 : Nat → Nat → Database.Slot V) :
    Clean (Sys.init (K := Nat) (W := W) (X := X) root log0) where
  sealed p pos le := by
    change p ≤ 0 at le
    omega
  hot S hot := by
    have cold : (.cold 0 root : _root_.Logkeeper.Ideal.Head (Database.Slot V)) = .hot S := hot
    cases cold
  idle _ g declared := by
    have absent : (none : Option (Genesis Nat W)) = some g := declared
    cases absent

variable {a : Sys Nat W (Database.Slot V) X}

/-- In a clean state the hot segment holds a frame at every position through the frontier (where it agrees with the
sealed history) and through everything written to it. -/
theorem Clean.hot_slot (inv : _root_.Logkeeper.Ideal.Inv a) (clean : Clean a) {S p : Nat}
    (hot : a.head = .hot S) (pos : 0 < p) (covered : p ≤ a.frontier ∨ p ≤ a.wlen S) :
    (a.log S p).isSome = true := by
  by_cases below : p ≤ a.frontier
  · have ok := inv.head_ok
    unfold HeadOk at ok
    rw [hot] at ok
    rw [ok.2.2.2 p pos below]
    exact clean.sealed p pos below
  · exact clean.hot S hot p (Nat.lt_of_not_ge below) (covered.resolve_left below)

/-- In a clean state every position the journal covers holds a frame of the history. -/
theorem Clean.covered (inv : _root_.Logkeeper.Ideal.Inv a) (clean : Clean a) {p : Nat} (pos : 0 < p)
    (covered : RTDB.Log.Logkeeper.journalCovered a p) : (history a p).isSome = true := by
  rcases covered with below | ⟨S, hot, effective⟩
  · cases hd : a.head with
    | hot S =>
      unfold history
      rw [hd]
      exact clean.hot_slot inv hd pos (.inl below)
    | cold _ _ =>
      unfold history
      rw [hd]
      exact clean.sealed p pos below
    | done =>
      unfold history
      rw [hd]
      exact clean.sealed p pos below
  · unfold history
    rw [hot]
    exact clean.hot_slot inv hot pos (.inr (inv.effective_written effective))

/-- **A clean reachable state's journal has no hole.** -/
theorem Clean.holeFree (inv : _root_.Logkeeper.Ideal.Inv a) (clean : Clean a) : HoleFree a := by
  intro slot mem
  obtain ⟨i, inside, found⟩ := List.mem_iff_getElem.mp mem
  have present : (RTDB.Log.Logkeeper.journal a).history[i]? = some slot := by
    rw [List.getElem?_eq_getElem inside, found]
  rw [← RTDB.Log.Logkeeper.journal_getElem?_some present]
  have within : i + 1 ≤ (RTDB.Log.Logkeeper.journal a).head := inside
  exact clean.covered inv (Nat.succ_pos i) ((RTDB.Log.Logkeeper.journal_head_iff inv (i + 1)).mp within)

/-- **Every framed keeper step from a reachable state keeps it clean.** A genesis declares a segment no head names; a
write to the hot segment writes a frame (`Framed`), and a write elsewhere touches no hot position; a seal moves the
frontier to a cut the sealed segment holds, and the segment it installs has nothing written above its base, the new
frontier; a wake installs a segment whose base follows the parked cut; a declared loss moves the frontier to the
checkpoint's cut, which the lost segment holds; every other step leaves the history, the logs, the declarations and the
installations alone. -/
theorem Clean.step (inj : ChainInjective H) {b : Sys Nat W (Database.Slot V) X} (reach : Reachable H d0 a)
    (step : Step H d0 a b) (framed : Framed a b) (clean : Clean a) : Clean b := by
  have inv := reachable_inv inj reach
  have after := inv_step inj inv step
  cases step with
  | genesis S g pre fresh _ =>
    refine ⟨clean.sealed, ?_, ?_⟩
    · intro T hot p above le
      have hot' : a.head = .hot T := hot
      have other : T ≠ S := by
        intro same
        have ok := inv.head_ok
        unfold HeadOk at ok
        rw [hot'] at ok
        obtain ⟨⟨t, installed⟩, _⟩ := ok
        obtain ⟨_, declared⟩ := inv.inst_gen T t installed
        rw [same, fresh] at declared
        cases declared
      change p ≤ upd a.wlen S (g.base - 1) T at le
      change (upd a.log S pre T p).isSome = true
      rw [upd_apply, ite_eq_right other] at le ⊢
      exact clean.hot T hot' p above le
    · intro T g' declared idle
      change upd a.gen S (some g) T = some g' at declared
      change upd a.wlen S (g.base - 1) T ≤ g'.base - 1
      rw [upd_apply] at declared ⊢
      split
      · next same =>
        rw [ite_eq_left same] at declared
        cases declared
        exact Nat.le_refl _
      · next other =>
        rw [ite_eq_right other] at declared
        exact clean.idle T g' declared idle
  | write S r _ _ gen installed _ =>
    refine ⟨clean.sealed, ?_, ?_⟩
    · intro T hot p above le
      have hot' : a.head = .hot T := hot
      change p ≤ upd a.wlen S (a.wlen S + 1) T at le
      by_cases same : T = S
      · subst S
        rw [upd_same] at le
        by_cases last : p = a.wlen T + 1
        · subst last
          have declared : a.gen T ≠ none := by
            rw [gen]
            exact Option.some_ne_none _
          exact isSome_of_ne (framed T hot' declared (upd_same a.wlen T (a.wlen T + 1)))
        · change ((if T = T ∧ p = a.wlen T + 1 then r else a.log T p : Database.Slot V)).isSome = true
          rw [ite_eq_right (fun both => last both.2)]
          exact clean.hot T hot' p above (by omega)
      · rw [upd_apply, ite_eq_right same] at le
        change ((if T = S ∧ p = a.wlen S + 1 then r else a.log T p : Database.Slot V)).isSome = true
        rw [ite_eq_right (fun both => same both.1)]
        exact clean.hot T hot' p above le
    · intro T g' declared idle
      change upd a.wlen S (a.wlen S + 1) T ≤ g'.base - 1
      rw [upd_apply]
      split
      · next same =>
        have absent : a.installed T = none := idle
        rw [same, installed] at absent
        cases absent
      · exact clean.idle T g' declared idle
  | sealTo S _ E nx _ hot cert _ next _ =>
    obtain ⟨g, gen, _, _, k, _, _, top⟩ := cert
    have bound : E ≤ a.wlen S := Nat.le_trans top (inv.acc_bounds S g k gen).2.2.1
    refine ⟨?_, ?_, ?_⟩
    · intro p pos le
      change p ≤ E at le
      exact clean.hot_slot inv hot pos (.inr (Nat.le_trans le bound))
    · intro T moved p above le
      change E < p at above
      change p ≤ a.wlen T at le
      cases nx with
      | hot S' =>
        obtain ⟨g', gen', base', fresh', _⟩ := next
        have same : (.hot S' : _root_.Logkeeper.Ideal.Head (Database.Slot V)) = .hot T := moved
        injection same with same
        rw [← same] at le
        have idle := clean.idle S' g' gen' fresh'
        exfalso
        omega
      | cold root =>
        have same : (.cold E root : _root_.Logkeeper.Ideal.Head (Database.Slot V)) = .hot T := moved
        cases same
      | done _ =>
        have same : (.done : _root_.Logkeeper.Ideal.Head (Database.Slot V)) = .hot T := moved
        cases same
    · intro T g' declared idle
      have before : a.installed T = none := by
        cases nx with
        | hot S' =>
          change upd a.installed S' (some a.now) T = none at idle
          rw [upd_apply] at idle
          split at idle
          · cases idle
          · exact idle
        | cold _ => exact idle
        | done _ => exact idle
      exact clean.idle T g' declared before
  | endCold through _ nx hh next =>
    have ok := inv.head_ok
    unfold HeadOk at ok
    rw [hh] at ok
    have same : through = a.frontier := ok.1
    cases nx with
    | done _ =>
      refine ⟨?_, ?_, clean.idle⟩
      · intro p pos le
        change p ≤ through at le
        exact clean.sealed p pos (same ▸ le)
      · intro T moved
        have ended : (.done : _root_.Logkeeper.Ideal.Head (Database.Slot V)) = .hot T := moved
        cases ended
    | hot _ => exact False.elim next
    | cold _ => exact False.elim next
  | wake S' th _ g' hh gen base fresh _ _ =>
    refine ⟨clean.sealed, ?_, ?_⟩
    · intro T moved p above le
      have ok := inv.head_ok
      unfold HeadOk at ok
      rw [hh] at ok
      have parked : th = a.frontier := ok.1
      have same : (.hot S' : _root_.Logkeeper.Ideal.Head (Database.Slot V)) = .hot T := moved
      injection same with same
      change a.frontier < p at above
      change p ≤ a.wlen T at le
      rw [← same] at le
      have idle := clean.idle S' g' gen fresh
      exfalso
      omega
    · intro T g'' declared idle
      have before : a.installed T = none := by
        change upd a.installed S' (some a.now) T = none at idle
        rw [upd_apply] at idle
        split at idle
        · cases idle
        · exact idle
      exact clean.idle T g'' declared before
  | declareLoss S _ c hh _ _ _ _ _ =>
    obtain ⟨_, _, _, _, _, _, _, _, bound⟩ :=
      after.lost_ok S ⟨c.through, c.root, a.now, fun k => a.aacc k S⟩
        (upd_same a.lost S (some ⟨c.through, c.root, a.now, fun k => a.aacc k S⟩))
    change c.through ≤ a.wlen S at bound
    refine ⟨?_, ?_, clean.idle⟩
    · intro p pos le
      change p ≤ c.through at le
      exact clean.hot_slot inv hh pos (.inr (Nat.le_trans le bound))
    · intro T moved
      have ended : (.done : _root_.Logkeeper.Ideal.Head (Database.Slot V)) = .hot T := moved
      cases ended
  | _ => exact ⟨clean.sealed, clean.hot, clean.idle⟩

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

variable {logs : Nat → Service W V X}

/-- **The served history has no holes.** In every log trace, every slot of every
database's served history at every time is a written frame. No keeper premise:
the keepers' states of a trace are clean (`Clean.init`, `Clean.step` over `Moves.framed`), and `H-inj` gives the
invariant a clean state's journal is read through. -/
theorem _root_.RTDB.System.Compose.LogkeeperJournal.Trace.framed (inj : ChainInjective H)
    (tr : Trace H d0 home logs) (time : Nat) (db : DatabaseId) :
    ∀ slot ∈ (journalFor H d0 home others (logs time) db).view.history, slot.isSome = true := by
  have clean : Clean (logs time).keeper := by
    induction time with
    | zero =>
      obtain ⟨root, log0, start, _⟩ := tr.born
      rw [start]
      exact Clean.init root log0
    | succ time ih =>
      rcases Moves.framed (tr.moves time).choose_spec with same | ⟨step, framed⟩
      · rw [same]
        exact ih
      · exact Clean.step inj (tr.reachable time) step framed ih
  have keeper : HoleFree (logs time).keeper :=
    Clean.holeFree (reachable_inv inj (tr.reachable time)) clean
  intro slot mem
  by_cases same : db = home
  · rw [journalFor_home same] at mem
    have mapped : slot ∈ (RTDB.Log.Logkeeper.journal (logs time).keeper).history.mapIdx
        (fun i slot => addressAt (i + 1) slot) := mem
    obtain ⟨i, inside, found⟩ := List.mem_iff_getElem.mp mapped
    rw [List.getElem_mapIdx] at found
    rw [← found]
    simp only [addressAt, Option.isSome_map]
    exact keeper _ (List.getElem_mem ..)
  · rw [journalFor_other same] at mem
    simp [emptyJournal] at mem

/-- **The served history has no holes.** In every run of the Logkeeper-backed deployment, every slot of every
database's served history at every time is a written frame. No keeper premise:
the keepers' states of a run are clean (`Clean.init`, `Clean.step` over `Moves.framed`), and `H-inj` gives the
invariant a clean state's journal is read through. -/
theorem served_framed (inj : ChainInjective H)
    (run : Run (machine (backend H d0 home others))) (time : Nat) (db : DatabaseId) :
    ∀ slot ∈ ((run.state time).database db).journal.view.history, slot.isSome = true :=
  (logTrace run).framed (others := others) inj time db

end HoleFree

end RTDB.System.Compose.KeeperRun
