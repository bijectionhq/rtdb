import RTDB.Log.Contract
import Logkeeper.Ideal.DeclaredLoss
import RTDB.Log.RecordedEpochs
import RTDB.System.Compose.KeeperRun

set_option autoImplicit false

/-!
# The deployment with the epochs that the heads record

`LogkeeperJournal.backend` numbers an epoch by the register: a claim's epoch is the version that its CAS wrote, and an
append must carry the version that the register has now. A roll of the serving writer moves the version, so in that
model the writer would need a new epoch after each roll. Production gives it none. The head keeps the epoch of the
tenure (`sealed_epoch`), and so does the writer.

`backend` here follows production. Its service keeps, beside the keepers, the epoch that the head recorded for each
installed segment:

* a claim opens a tenure: its epoch is `stored v`, the version of the head that the CAS wrote;
* `roll` is the CAS of the serving writer that installs its next segment. Nobody asked for it, and it keeps the epoch;
* an append carries the epoch of the segment that it writes to;
* a head reply carries `stored v` for the version `v` of the register;
* an annex write, like every other quiet step, is `keep`: it moves the version and no epoch.

`stored` maps the model's version to the version in the stored head. A database that starts from an image starts at its
own first version, so it need not be the identity. `System.LogCalls.Performed.counted` derives such a map for the calls of
RTDB.

**What carries over.** Each move is a move of the old service with another epoch in its request (`Moves.older`), so the
log of a run is a log trace (`older`), and every theorem about those holds: `isolated` to `served_framed` are the old
statements over this machine, with `stored` where they named the version.

**What is new.** `recorded`: the epochs of a run follow the rule of `sealed_epoch`. `timeline`: the run is one installed
history whose epochs are those that its requests carry. So the premise `Reads` of `SeatOwnership` and the requests of the
deployment speak of the same numbers. `epochs_follow_time`: they are ordered as the installations in the model's time.

Lean was not run on this file.
-/

namespace RTDB.System.Compose.RecordedJournal

open _root_.Logkeeper.Ideal
open RTDB.Log.Logkeeper (Timeline)
open RTDB.Log.RecordedEpochs (Recorded Rolls sealedEpoch)
open LogkeeperJournal (Quiet written invoked journalFor Trace)

variable {V W D X : Type} {H : ChainHash D (Database.Slot V)} {d0 : D} {home : DatabaseId} {stored : Nat → Nat}
  {others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop}

/-- The log service, and the epoch that the head recorded for each installed segment. -/
structure Service (W V X : Type) where
  log : LogkeeperJournal.Service W V X
  epochs : Nat → Nat

/-- A log action. -/
inductive Act where
  | idle
  | keep
  | serve (request : Request)
  /-- The serving writer installs its next segment. -/
  | roll
  | reclaim (cut : Nat)

/-- The request that a log action consumes. A roll consumes none. -/
def Act.request : Act → Option Request
  | .serve request => some request
  | _ => none

/-- The transitions of the log service. Only requests of the served database are served. -/
inductive Moves (H : ChainHash D (Database.Slot V)) (d0 : D) (home : DatabaseId) (stored : Nat → Nat) :
    Service W V X → Act → Service W V X → Prop
  | idle (s : Service W V X) : Moves H d0 home stored s .idle s
  | keep (s : Service W V X) (keeper : Sys Nat W (Database.Slot V) X) (step : Step H d0 s.log.keeper keeper)
      (quiet : Quiet s.log.keeper keeper) :
      Moves H d0 home stored s .keep ⟨{ s.log with keeper := keeper }, s.epochs⟩
  /-- A head CAS that opens a tenure. -/
  | claim (s : Service W V X) (issuer : SessionId) (guard : Writer.Guard) (proposal : Nat)
      (keeper : Sys Nat W (Database.Slot V) X) (S : Nat) (step : Step H d0 s.log.keeper keeper)
      (fresh : s.log.keeper.installed S = none) (hot : keeper.head = .hot S) (installed : keeper.installed S ≠ none) :
      Moves H d0 home stored s (.serve ⟨home, issuer, .claim (stored keeper.ver) guard proposal⟩)
        ⟨{ s.log with keeper := keeper }, upd s.epochs S (stored keeper.ver)⟩
  /-- The writer's write at the next position of the hot segment, under the epoch of that segment. -/
  | append (s : Service W V X) (issuer : SessionId) (proposal : Nat) (digest : Core.Digest) (S : Nat)
      (g : Genesis Nat W) (installedAt : Nat) (frame : Core.Framed V) (hot : s.log.keeper.head = .hot S)
      (gen : s.log.keeper.gen S = some g) (installed : s.log.keeper.installed S = some installedAt)
      (fits : s.log.keeper.wlen S + 1 ≤ g.lastAllowed) (digested : frame.stored.digest = digest) :
      Moves H d0 home stored s
        (.serve ⟨home, issuer, .append (s.epochs S) (s.log.keeper.wlen S + 1) proposal digest⟩)
        ⟨{ s.log with keeper := written s.log.keeper S (some frame) }, s.epochs⟩
  | head (s : Service W V X) (issuer : SessionId) (seen applied invocation round : Nat)
      (fresh : s.log.keeper.inv round = none) :
      Moves H d0 home stored s (.serve ⟨home, issuer, .head seen applied invocation⟩)
        ⟨s.log.serving ⟨home, issuer, .head seen applied invocation⟩ (invoked s.log.keeper round), s.epochs⟩
  /-- The head CAS of the serving writer: `T` has the writer of `S`, which it replaces. -/
  | roll (s : Service W V X) (keeper : Sys Nat W (Database.Slot V) X) (S T : Nat) (g g' : Genesis Nat W)
      (step : Step H d0 s.log.keeper keeper) (was : s.log.keeper.head = .hot S)
      (genS : s.log.keeper.gen S = some g) (genT : s.log.keeper.gen T = some g') (writer : g'.writer = g.writer)
      (fresh : s.log.keeper.installed T = none) (hot : keeper.head = .hot T) (installed : keeper.installed T ≠ none) :
      Moves H d0 home stored s .roll ⟨{ s.log with keeper := keeper }, upd s.epochs T (s.epochs S)⟩
  | reclaim (s : Service W V X) (cut : Nat) (raised : s.log.floor ≤ cut)
      (covered : CheckpointCovers H d0 s.log.keeper cut) :
      Moves H d0 home stored s (.reclaim cut) ⟨{ s.log with floor := cut }, s.epochs⟩

/-! ## Each move is a move of the old service -/

/-- A step that invokes no round binds none. -/
theorem serving_eq (s : LogkeeperJournal.Service W V X) (request : Request) {keeper : Sys Nat W (Database.Slot V) X}
    (same : keeper.inv = s.keeper.inv) : s.serving request keeper = { s with keeper := keeper } := by
  have heads : (fun round => if (s.keeper.inv round).isNone && (keeper.inv round).isSome then some request
      else s.heads round) = s.heads := by
    funext round
    rw [same]
    cases s.keeper.inv round <;> simp
  unfold LogkeeperJournal.Service.serving
  rw [heads]

/-- A step that installs a segment invokes no round. -/
theorem install_inv {a b : Sys Nat W (Database.Slot V) X} (step : Step H d0 a b) {S : Nat}
    (fresh : a.installed S = none) (installed : b.installed S ≠ none) : b.inv = a.inv := by
  cases step with
  | invoke r _ => exact absurd fresh installed
  | _ => rfl

/-- **The old machine makes the same log move**, for a request that differs in its epoch alone. A roll is a claim there,
and `issuer` is whoever that claim names. -/
theorem Moves.older {s t : Service W V X} {a : Act} (move : Moves H d0 home stored s a t) (issuer : SessionId) :
    ∃ b, LogkeeperJournal.Moves H d0 home s.log b t.log := by
  cases move with
  | idle => exact ⟨_, .idle _⟩
  | keep keeper step quiet => exact ⟨_, .keep _ _ step quiet⟩
  | claim who guard proposal keeper S step fresh hot installed =>
    have old := LogkeeperJournal.Moves.serve (home := home) s.log ⟨home, who, .claim keeper.ver guard proposal⟩ keeper
      (.claim home who keeper.ver guard proposal _ keeper S step fresh hot installed rfl) rfl
    rw [serving_eq s.log _ (install_inv step fresh installed)] at old
    exact ⟨_, old⟩
  | append who proposal digest S g installedAt frame hot gen installed fits digested =>
    have old := LogkeeperJournal.Moves.serve (H := H) (d0 := d0) (home := home) s.log
      ⟨home, who, .append s.log.keeper.ver (s.log.keeper.wlen S + 1) proposal digest⟩ _
      (.append home who s.log.keeper.ver proposal digest s.log.keeper S g installedAt frame hot gen installed fits rfl
        digested) rfl
    rw [serving_eq s.log _ (show (written s.log.keeper S (some frame)).inv = s.log.keeper.inv from rfl)] at old
    exact ⟨_, old⟩
  | head who seen applied invocation round fresh =>
    exact ⟨_, .serve s.log ⟨home, who, .head seen applied invocation⟩ _
      (.head home who seen applied invocation s.log.keeper round fresh) rfl⟩
  | roll keeper S T g g' step was genS genT writer fresh hot installed =>
    have old := LogkeeperJournal.Moves.serve (home := home) s.log
      ⟨home, issuer, .claim keeper.ver Writer.Guard.none 0⟩ keeper
      (.claim home issuer keeper.ver Writer.Guard.none 0 _ keeper T step fresh hot installed rfl) rfl
    rw [serving_eq s.log _ (install_inv step fresh installed)] at old
    exact ⟨_, old⟩
  | reclaim cut raised covered => exact ⟨_, .reclaim _ cut raised covered⟩

/-- Every framed keeper step is a move of the service, so each execution of the keepers has one. A CAS that installs a
segment is taken as a claim here. Whether it is a roll is `sealed_epoch`'s choice. -/
theorem moves_of_step (home : DatabaseId) (stored : Nat → Nat) (issuer : SessionId) (s : Service W V X)
    {t : Sys Nat W (Database.Slot V) X} (step : Step H d0 s.log.keeper t) (framed : KeeperRun.Framed s.log.keeper t) :
    ∃ a u, Moves H d0 home stored s a u ∧ u.log.keeper = t ∧ u.log.floor = s.log.floor := by
  rcases KeeperRun.step_shape step framed with quiet | ⟨S, fresh, hot, installed, _⟩ |
    ⟨S, frame, g, installedAt, hot, gen, installed, fits, same⟩
  · exact ⟨_, _, .keep s t step quiet, rfl, rfl⟩
  · exact ⟨_, _, .claim s issuer Writer.Guard.none 0 t S step fresh hot installed, rfl, rfl⟩
  · subst same
    exact ⟨_, _, .append s issuer 0 frame.stored.digest S g installedAt frame hot gen installed fits rfl, rfl, rfl⟩

/-! ## The machine -/

/-- A journal whose replies name the version in the stored head. -/
def numbered (stored : Nat → Nat) (journal : Database.Journal V) : Database.Journal V where
  view := journal.view
  observed session observation := match observation with
    | .claimed epoch cover proposal =>
        ∃ version, epoch = stored version ∧ journal.observed session (.claimed version cover proposal)
    | .head epoch position applied linearizable invocation =>
        ∃ version, epoch = stored version ∧
          journal.observed session (.head version position applied linearizable invocation)
    | .readBack epoch through digest same => journal.observed session (.readBack epoch through digest same)
  replayError := journal.replayError
  recoveryDb := journal.recoveryDb

/-- The Logkeeper-backed backend of database `home`, with the recorded epochs. -/
noncomputable def backend (H : ChainHash D (Database.Slot V)) (d0 : D) (home : DatabaseId) (stored : Nat → Nat)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop) : Backend V where
  State := Service W V X
  Action := Act
  machine :=
    { initial := fun s => ∃ root log0, s.log.keeper = Sys.init root log0 ∧ s.log.floor = 0 ∧
        s.log.heads = fun _ => none
      next := Moves H d0 home stored }
  idle := .idle
  stutter := Moves.idle
  requires _ action _ := action.request.toList
  journal s target := numbered stored (journalFor H d0 home others s.log target)

/-- A served request is charged exactly once. -/
theorem requires_serve (s t : Service W V X) (request : Request) :
    (backend H d0 home stored others).requires s (.serve request) t = [request] := rfl

/-- No other log action charges a request, a roll among them. -/
theorem requires_eq_nil (s t : Service W V X) {action : Act} (unrequested : action.request = none) :
    (backend H d0 home stored others).requires s action t = [] := by
  show action.request.toList = []
  rw [unrequested]
  rfl

/-- **The log of a run is a log trace**, so the theorems about those hold of it. -/
theorem older (run : Run (machine (backend H d0 home stored others))) :
    Trace H d0 home fun n => (run.state n).log.log :=
  ⟨run.initial.1, fun n => Moves.older (Next.log_project (run.next n)) ⟨0, 0⟩⟩

/-! ## The old results over this machine -/

theorem isolated (run : Run (machine (backend H d0 home stored others))) :
    ∀ time target, target ≠ home →
      ((run.state time).database target).journal.view.history = [] ∧
        ∀ session o, ¬ ((run.state time).database target).journal.observed session o := by
  intro time target other
  obtain ⟨empty, silent⟩ := (older run).isolated (others := others) time target other
  refine ⟨empty, fun session o seen => ?_⟩
  cases o with
  | claimed epoch cover proposal =>
    obtain ⟨_, _, old⟩ := seen
    exact silent _ _ old
  | readBack epoch through digest same => exact silent _ _ seen
  | head epoch position applied linearizable invocation =>
    obtain ⟨_, _, old⟩ := seen
    exact silent _ _ old

theorem reachable (run : Run (machine (backend H d0 home stored others))) (time : Nat) :
    Reachable H d0 (run.state time).log.log.keeper :=
  (older run).reachable time

theorem keeperSteps (run : Run (machine (backend H d0 home stored others))) {i j : Nat} (le : i ≤ j) :
    Steps H d0 (run.state i).log.log.keeper (run.state j).log.log.keeper := by
  obtain ⟨k, rfl⟩ := Nat.exists_eq_add_of_le le
  exact (older run).keeperSteps i k

theorem floor_mono (run : Run (machine (backend H d0 home stored others))) {i j : Nat} (le : i ≤ j) :
    (run.state i).log.log.floor ≤ (run.state j).log.log.floor :=
  (older run).floor_mono le

theorem reclaimed (run : Run (machine (backend H d0 home stored others))) (time : Nat) :
    (run.state time).log.log.floor = 0 ∨
      CheckpointCovers H d0 (run.state time).log.log.keeper (run.state time).log.log.floor :=
  (older run).reclaimed time

theorem emptyAtStart (run : Run (machine (backend H d0 home stored others))) (db : DatabaseId) :
    ((run.state 0).database db).journal.view.history = [] :=
  (older run).emptyAtStart (others := others) db

theorem frameAtPosition (run : Run (machine (backend H d0 home stored others))) :
    ∀ db time index {frame : Core.Framed V},
      ((run.state time).database db).journal.view.history[index]? = some (some frame) →
        frame.pos = index + 1 :=
  (older run).frameAtPosition (others := others)

theorem readBackAtPosition (inj : ChainInjective H) (run : Run (machine (backend H d0 home stored others))) :
    ∀ db time session epoch through digest,
      ((run.state time).database db).journal.observed session (.readBack epoch through digest true) →
      ((run.state time).database db).journal.view.floor < through ∧
        ∃ frame, ((run.state time).database db).journal.view.history[through - 1]? =
          some (some frame) ∧ frame.stored.digest = digest :=
  (older run).readBackAtPosition (others := others) inj

theorem journal_step (inj : ChainInjective H) (run : Run (machine (backend H d0 home stored others)))
    (db : DatabaseId) {i j : Nat} (le : i ≤ j) :
    ((run.state i).database db).journal.view.Grows ((run.state j).database db).journal.view ∨
      (((run.state j).database db).journal.view.history <+:
          ((run.state i).database db).journal.view.history ∧
        ((run.state j).database db).journal.view.head <
          ((run.state i).database db).journal.view.head) :=
  (older run).journal_step (others := others) inj db le

theorem claimHeld (run : Run (machine (backend H d0 home stored others))) :
    ∀ db time session epoch cover proposal,
      ((run.state time).database db).journal.observed session (.claimed epoch cover proposal) →
        LogkeeperJournal.ClaimHeld (run.state time).log.log.keeper cover := by
  intro db time session epoch cover proposal observed
  obtain ⟨version, _, old⟩ := observed
  exact (older run).claimHeld (others := others) db time session version cover proposal old

/-- A sampled reply has the version in the stored head. -/
theorem headSampled (run : Run (machine (backend H d0 home stored others))) :
    ∀ db time session epoch position applied invocation,
      ((run.state time).database db).journal.observed session
          (.head epoch position applied false invocation) →
        epoch = stored (run.state time).log.log.keeper.ver ∧
          position = ((run.state time).database db).journal.view.head := by
  intro db time session epoch position applied invocation observed
  obtain ⟨version, named, old⟩ := observed
  obtain ⟨current, sampled⟩ := (older run).headSampled (others := others) db time session version position applied
    invocation old
  exact ⟨named.trans (congrArg stored current), sampled⟩

theorem headFresh (inj : ChainInjective H) (run : Run (machine (backend H d0 home stored others))) :
    ∀ db time session epoch position applied invocation,
      ((run.state time).database db).journal.observed session
          (.head epoch position applied true invocation) →
        epoch = stored (run.state time).log.log.keeper.ver ∧
          ∃ round invokedAt returned,
            LogkeeperJournal.HeadAnswers (run.state time).log.log session applied invocation round ∧
            (run.state time).log.log.keeper.inv round = some invokedAt ∧
            (run.state time).log.log.keeper.ans round = some (position, returned) ∧
            ∀ segment p atTime, AckedAt (run.state time).log.log.keeper segment p atTime →
              atTime < invokedAt → p ≤ position := by
  intro db time session epoch position applied invocation observed
  obtain ⟨version, named, old⟩ := observed
  obtain ⟨current, rest⟩ := (older run).headFresh (others := others) inj db time session version position applied
    invocation old
  exact ⟨named.trans (congrArg stored current), rest⟩

theorem headBound (run : Run (machine (backend H d0 home stored others))) :
    ∀ db time session epoch position applied linearizable invocation,
      ((run.state time).database db).journal.observed session
          (.head epoch position applied linearizable invocation) →
        ∃ round, LogkeeperJournal.HeadAnswers (run.state time).log.log session applied invocation round := by
  intro db time session epoch position applied linearizable invocation observed
  obtain ⟨version, _, old⟩ := observed
  exact (older run).headBound (others := others) db time session version position applied linearizable invocation old

theorem heads_bound (run : Run (machine (backend H d0 home stored others))) (time round : Nat) :
    (run.state time).log.log.keeper.inv round = none → (run.state time).log.log.heads round = none :=
  (older run).heads_bound time round

theorem served_framed (inj : ChainInjective H) (run : Run (machine (backend H d0 home stored others))) (time : Nat)
    (db : DatabaseId) : ∀ slot ∈ ((run.state time).database db).journal.view.history, slot.isSome = true :=
  (older run).framed (others := others) inj time db

/-! ## The epochs -/

/-- An append is served under the epoch of the hot segment, and never under another. -/
theorem append_served {s t : Service W V X} {db : DatabaseId} {issuer : SessionId} {epoch position proposal : Nat}
    {digest : Core.Digest}
    (move : Moves H d0 home stored s (.serve ⟨db, issuer, .append epoch position proposal digest⟩) t) :
    ∃ S i, s.log.keeper.head = .hot S ∧ s.log.keeper.installed S = some i ∧ epoch = s.epochs S ∧
      position = s.log.keeper.wlen S + 1 := by
  cases move with
  | append _ _ _ S _ i _ hot _ installed _ _ => exact ⟨S, i, hot, installed, rfl, rfl⟩

/-- A roll keeps the epoch. -/
theorem roll_keeps {s t : Service W V X} (move : Moves H d0 home stored s .roll t) :
    ∃ S T, s.log.keeper.head = .hot S ∧ t.log.keeper.head = .hot T ∧ t.epochs T = s.epochs S := by
  cases move with
  | roll keeper S T _ _ _ was _ _ _ _ hot _ => exact ⟨S, T, was, hot, upd_same _ _ _⟩

/-- Why the old machine is not production: it refuses the append of a writer that kept its epoch over a roll. -/
theorem old_refuses {db : DatabaseId} {issuer : SessionId} {epoch position proposal : Nat} {digest : Core.Digest}
    {s t : Sys Nat W (Database.Slot V) X} (kept : epoch ≠ s.ver) :
    ¬ LogkeeperJournal.Serves H d0 ⟨db, issuer, .append epoch position proposal digest⟩ s t := by
  intro served
  obtain ⟨_, _, _, _, _, _, _, _, same, _⟩ := LogkeeperJournal.append_served served
  exact kept same

/-- What a step may add to the installations: one segment, at the version that the CAS replaced. -/
theorem hot_new {a b : Sys Nat W (Database.Slot V) X} (step : Step H d0 a b) {v T : Nat} (won : b.hotAt v = some T) :
    a.hotAt v = some T ∨
      (v = a.ver ∧ b.ver = a.ver + 1 ∧ a.installed T = none ∧ b.installed T = some a.now ∧ b.head = .hot T) := by
  have one : ∀ S, a.installed S = none → upd a.hotAt a.ver (some S) v = some T →
      a.hotAt v = some T ∨ (v = a.ver ∧ a.installed T = none ∧ S = T) := by
    intro S fresh now
    by_cases here : v = a.ver
    · rw [here, upd_same] at now
      cases now
      exact .inr ⟨here, fresh, rfl⟩
    · rw [upd_of_ne _ _ here] at now
      exact .inl now
  cases step with
  | sealTo S F E nx destination hh hcert hrep hnext hkey =>
    cases nx with
    | hot S' =>
      obtain ⟨_, _, _, vacant, _⟩ := hnext
      rcases one S' vacant won with old | ⟨here, _, same⟩
      · exact .inl old
      · rw [← same]
        exact .inr ⟨here, rfl, vacant,
          show upd a.installed S' (some a.now) S' = some a.now from upd_same _ _ _, rfl⟩
    | cold _ => exact .inl won
    | done _ => exact .inl won
  | wake S' th root g' hh hg hb hi hc hkey =>
    rcases one S' hi won with old | ⟨here, _, same⟩
    · exact .inl old
    · rw [← same]
      exact .inr ⟨here, rfl, hi, show upd a.installed S' (some a.now) S' = some a.now from upd_same _ _ _, rfl⟩
  | _ => exact .inl won

/-- The CAS over a hot head that installs `T` seals that head's segment at the time of the installation. -/
theorem roll_seals {a b : Sys Nat W (Database.Slot V) X} (step : Step H d0 a b) {S T : Nat} (was : a.head = .hot S)
    (fresh : a.installed T = none) (installed : b.installed T ≠ none) :
    ∃ sr, b.sealed S = some sr ∧ b.installed T = some sr.time := by
  cases step with
  | sealTo S' F E nx destination hh hcert hrep hnext hkey =>
    have own : S' = S := by injection hh.symm.trans was
    rw [← own]
    cases nx with
    | hot T' =>
      have same : T = T' := by
        by_cases here : T = T'
        · exact here
        · refine absurd ?_ installed
          show upd a.installed T' (some a.now) T = none
          rw [upd_of_ne _ _ here]
          exact fresh
      rw [same]
      exact ⟨⟨E, F, a.now⟩, show upd a.sealed S' (some ⟨E, F, a.now⟩) S' = _ from upd_same _ _ _,
        show upd a.installed T' (some a.now) T' = _ from upd_same _ _ _⟩
    | cold _ => exact absurd fresh installed
    | done _ => exact absurd fresh installed
  | wake S' th root g' hh hg hb hi hc hkey => cases hh.symm.trans was
  | _ => exact absurd fresh installed

section Rule
variable {number e e' : Nat → Nat} {a b : Sys Nat W (Database.Slot V) X}

/-- The rule holds on for what was installed, if the epochs of those segments stay. -/
theorem kept (inj : ChainInjective H) (reach : Reachable H d0 a) (step : Step H d0 a b) (r : Recorded number e a)
    (same : ∀ T i, a.installed T = some i → e' T = e T) {v T : Nat} (won : a.hotAt v = some T) :
    ∃ rolls held, sealedEpoch rolls held (number v) = some (e' T) ∧
      (rolls = some true → ∃ S, Rolls b S T ∧ held = e' S) := by
  have inv := reachable_inv inj reach
  obtain ⟨rolls, held, chosen, roll⟩ := r.rule v T won
  obtain ⟨i, installed⟩ := (reachable_key_invariants reach).2.version_to_time v T won
  refine ⟨rolls, held, ?_, fun yes => ?_⟩
  · rw [same T i installed]
    exact chosen
  · obtain ⟨S, ⟨⟨sr, shut, here⟩, g, g', genS, genT, writer⟩, eq⟩ := roll yes
    obtain ⟨j, installedS, _⟩ := inv.sealed_inst S sr shut
    exact ⟨S, ⟨⟨sr, step.keeps_seal inv shut, step.keeps_installed here⟩, g, g', step.keeps_genesis genS,
      step.keeps_genesis genT, writer⟩, eq.trans (same S j installedS).symm⟩

end Rule

/-- A move leaves the epochs under the rule of `sealed_epoch`. A tenure that replaces version `v` records `stored (v + 1)`. -/
theorem Moves.recorded (inj : ChainInjective H) {s t : Service W V X} {a : Act}
    (reach : Reachable H d0 s.log.keeper) (move : Moves H d0 home stored s a t)
    (r : Recorded (fun v => stored (v + 1)) s.epochs s.log.keeper) :
    Recorded (fun v => stored (v + 1)) t.epochs t.log.keeper := by
  have apart : ∀ {S : Nat} (x : Nat), s.log.keeper.installed S = none →
      ∀ T i, s.log.keeper.installed T = some i → upd s.epochs S x T = s.epochs T := by
    intro S x fresh T i installed
    refine upd_of_ne _ _ fun eq => ?_
    rw [eq, fresh] at installed
    cases installed
  cases move with
  | idle => exact r
  | keep keeper step quiet =>
    refine ⟨fun v T won => ?_⟩
    rcases hot_new step won with old | ⟨_, _, fresh, now, _⟩
    · exact kept inj reach step r (fun _ _ _ => rfl) old
    · rw [quiet.2, fresh] at now
      cases now
  | claim issuer guard proposal keeper S step fresh hot installed =>
    refine ⟨fun v T won => ?_⟩
    rcases hot_new step won with old | ⟨here, next, _, _, now⟩
    · exact kept inj reach step r (apart _ fresh) old
    · have same : S = T := by injection hot.symm.trans now
      rw [← same]
      refine ⟨none, 0, ?_, fun no => by cases no⟩
      show some (stored (v + 1)) = some (upd s.epochs S (stored keeper.ver) S)
      rw [upd_same, next, here]
  | append issuer proposal digest S g installedAt frame hot gen installed fits digested =>
    exact ⟨fun v T won =>
      kept inj reach (Step.write _ S (some frame) g installedAt gen installed fits) r (fun _ _ _ => rfl) won⟩
  | head issuer seen applied invocation round fresh =>
    exact ⟨fun v T won => kept inj reach (Step.invoke _ round fresh) r (fun _ _ _ => rfl) won⟩
  | roll keeper S T g g' step was genS genT writer fresh hot installed =>
    refine ⟨fun v U won => ?_⟩
    rcases hot_new step won with old | ⟨_, _, _, _, now⟩
    · exact kept inj reach step r (apart _ fresh) old
    · have same : T = U := by injection hot.symm.trans now
      rw [← same]
      obtain ⟨sr, shut, here⟩ := roll_seals step was fresh installed
      have ok := (reachable_inv inj reach).head_ok
      unfold HeadOk at ok
      rw [was] at ok
      obtain ⟨i, installedS⟩ := ok.1
      refine ⟨some true, s.epochs S, ?_, fun _ => ⟨S, ⟨⟨sr, shut, here⟩, g, g', step.keeps_genesis genS,
        step.keeps_genesis genT, writer⟩, (apart _ fresh S i installedS).symm⟩⟩
      show some (s.epochs S) = some (upd s.epochs T (s.epochs S) T)
      rw [upd_same]
  | reclaim cut raised covered => exact r

/-- **The epochs of a run are the recorded ones.** -/
theorem recorded (inj : ChainInjective H) (run : Run (machine (backend H d0 home stored others))) (time : Nat) :
    Recorded (fun v => stored (v + 1)) (run.state time).log.epochs (run.state time).log.log.keeper := by
  induction time with
  | zero =>
    obtain ⟨root, log0, start, _⟩ := run.initial.1
    refine ⟨fun v T won => ?_⟩
    rw [start] at won
    simp [Sys.init] at won
  | succ time ih => exact Moves.recorded inj (reachable run time) (Next.log_project (run.next time)) ih

/-- **A run is one installed history, and its epochs are those that the requests carry.** `n` is any horizon: later
states are read as the state at `n`. -/
theorem timeline (inj : ChainInjective H) {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2)
    (rise : ∀ v w, v < w → stored v < stored w) (run : Run (machine (backend H d0 home stored others))) (n : Nat) :
    ∃ line : Timeline H d0 key (fun i => (run.state (min i n)).log.log.keeper),
      ∀ i S k, (run.state (min i n)).log.log.keeper.installed S = some k →
        (line.prefixAt i).tenure.epochOf S = (run.state n).log.epochs S :=
  RTDB.Log.RecordedEpochs.timeline_of_records (number := fun v => stored (v + 1))
    (states := fun i => (run.state (min i n)).log.log.keeper) inj keyInj
    (fun v w less => rise (v + 1) (w + 1) (by omega)) (reachable run (min 0 n))
    (fun i => keeperSteps run (by omega : min i n ≤ min (i + 1) n))
    (fun i => RTDB.Log.RecordedEpochs.Recorded.backs inj (reachable run (min i n))
      (keeperSteps run (Nat.min_le_right i n)) (recorded inj run n))

/-- The recorded epochs are ordered as the installations in the model's time. -/
theorem epochs_follow_time (inj : ChainInjective H) {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2)
    (rise : ∀ v w, v < w → stored v < stored w) (run : Run (machine (backend H d0 home stored others))) (n : Nat)
    {S T i j : Nat} (first : (run.state n).log.log.keeper.installed S = some i)
    (second : (run.state n).log.log.keeper.installed T = some j)
    (less : (run.state n).log.epochs S < (run.state n).log.epochs T) : i < j := by
  obtain ⟨line, epochs⟩ := timeline inj keyInj rise run n
  have same : min n n = n := Nat.min_self n
  have first' : (run.state (min n n)).log.log.keeper.installed S = some i := by rw [same]; exact first
  have second' : (run.state (min n n)).log.log.keeper.installed T = some j := by rw [same]; exact second
  refine (line.prefixAt n).tenure.epoch_order S T i j first' second' ?_
  rw [epochs n S i first', epochs n T j second']
  exact less

#print axioms Moves.older
#print axioms older
#print axioms recorded
#print axioms timeline
#print axioms epochs_follow_time
#print axioms headFresh
#print axioms served_framed

end RTDB.System.Compose.RecordedJournal
