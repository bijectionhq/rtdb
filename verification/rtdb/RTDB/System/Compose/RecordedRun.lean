import RTDB.System.Compose.RecordedJournal
import RTDB.System.Compose.ReplacedWriter

set_option autoImplicit false

/-!
# Every run of the keepers is a run of the deployment with the recorded epochs

`KeeperRun.Execution.realizes` turns an execution of the keepers into a trace of `LogkeeperJournal`, which numbers an
epoch by the version of the register. `realizes` here gives the trace of `RecordedJournal`. It asks one more fact: the
heads follow the rule of `sealed_epoch` (`Recorded`), for the epochs `epoch S` that they recorded. The rule also says
which CAS is a roll (`chosen`), so nobody has to label the steps.

The labels then carry the recorded epochs (`Names`): an append names the epoch of the segment that it writes to, a claim
names the version in the head that its CAS stored, and a CAS that keeps the epoch of the replaced segment is a `roll`.

Lean was not run on this file.
-/

namespace RTDB.System.Compose.RecordedRun

open _root_.Logkeeper.Ideal
open RTDB.Log.RecordedEpochs (Recorded)
open RecordedJournal (Service Act Moves)
open LogkeeperJournal (Quiet written)
open KeeperRun (Framed Execution step_shape)

variable {V W D X : Type} {H : ChainHash D (Database.Slot V)} {d0 : D} {home : DatabaseId} {stored epoch : Nat → Nat}

/-! ## What a CAS that installs a segment records -/

/-- The only steps that install a segment are the two head swaps. -/
theorem installs {a b : Sys Nat W (Database.Slot V) X} (step : Step H d0 a b) {T : Nat}
    (fresh : a.installed T = none) (installed : b.installed T ≠ none) :
    b.hotAt a.ver = some T ∧ b.installed T = some a.now ∧ b.head = .hot T ∧ b.ver = a.ver + 1 ∧ b.gen = a.gen := by
  have only : ∀ T', upd a.installed T' (some a.now) T ≠ none → T = T' := by
    intro T' there
    by_cases same : T = T'
    · exact same
    · rw [upd_of_ne _ _ same] at there
      exact absurd fresh there
  cases step with
  | sealTo S F E nx destination hh hcert hrep hnext hkey =>
    cases nx with
    | hot T' =>
      have same := only T' installed
      rw [same]
      exact ⟨show upd a.hotAt a.ver (some T') a.ver = some T' from upd_same _ _ _,
        show upd a.installed T' (some a.now) T' = some a.now from upd_same _ _ _, rfl, rfl, rfl⟩
    | cold _ => exact absurd fresh installed
    | done _ => exact absurd fresh installed
  | wake T' th root g' hh hg hb hi hc hkey =>
    have same := only T' installed
    rw [same]
    exact ⟨show upd a.hotAt a.ver (some T') a.ver = some T' from upd_same _ _ _,
      show upd a.installed T' (some a.now) T' = some a.now from upd_same _ _ _, rfl, rfl, rfl⟩
  | _ => exact absurd fresh installed

/-- **The rule of `sealed_epoch` at one step.** The CAS opened a tenure, or it is a roll: it replaced the hot head of the
same writer and kept that writer's epoch. -/
theorem chosen {number : Nat → Nat} (inj : ChainInjective H) {a b : Sys Nat W (Database.Slot V) X}
    (reach : Reachable H d0 a) (step : Step H d0 a b) (r : Recorded number epoch b) {T : Nat}
    (fresh : a.installed T = none) (installed : b.installed T ≠ none) :
    epoch T = number a.ver ∨ ∃ S g g', a.head = .hot S ∧ a.gen S = some g ∧ a.gen T = some g' ∧
      g'.writer = g.writer ∧ epoch T = epoch S := by
  obtain ⟨won, now, _, _, gens⟩ := installs step fresh installed
  rcases r.cases won with opened | ⟨S, ⟨⟨sr, shut, here⟩, g, g', genS, genT, writer⟩, same⟩
  · exact .inl opened
  · have time : a.now = sr.time := Option.some.inj (now.symm.trans here)
    have unsealed : a.sealed S ≠ some sr := by
      intro old
      obtain ⟨_, _, _, young⟩ := (reachable_inv inj reach).sealed_inst S sr old
      omega
    obtain ⟨_, hot, _, _⟩ := ReplacedWriter.sealed_by step unsealed shut
    rw [gens] at genS genT
    exact .inr ⟨S, g, g', hot, genS, genT, writer, same⟩

/-! ## The labels -/

/-- What the label `a` says of the keeper step it labels. -/
structure Names (home : DatabaseId) (issuer : SessionId) (epoch : Nat → Nat) (a : Act)
    (s t : Sys Nat W (Database.Slot V) X) : Prop where
  /-- A record written to the head's segment is an append of `issuer`, under the epoch of that segment. -/
  append : ∀ S, s.head = .hot S → s.gen S ≠ none → t.wlen S = s.wlen S + 1 →
    ∃ proposal digest, a = .serve ⟨home, issuer, .append (epoch S) (s.wlen S + 1) proposal digest⟩
  /-- An installed segment is a roll of the serving writer or a claim of `issuer`. -/
  install : ∀ T, s.installed T = none → t.installed T ≠ none →
    (a = .roll ∧ ∃ S, s.head = .hot S ∧ epoch T = epoch S) ∨
      ∃ guard proposal, a = .serve ⟨home, issuer, .claim (epoch T) guard proposal⟩

theorem quiet_names {s t : Sys Nat W (Database.Slot V) X} (quiet : Quiet s t) (issuer : SessionId) (a : Act) :
    Names home issuer epoch a s t where
  append S hot declared longer := by
    have same := quiet.1 S ⟨hot, declared⟩
    omega
  install T fresh installed := by
    rw [quiet.2] at installed
    exact absurd fresh installed

/-- The service `c` has the recorded epoch of each installed segment. -/
def Keeps (epoch : Nat → Nat) (c : Service W V X) : Prop :=
  ∀ S i, c.log.keeper.installed S = some i → c.epochs S = epoch S

/-- **Every framed keeper step is a move of the deployment**, with the epochs that the heads recorded. -/
theorem moves_of_step (inj : ChainInjective H) (issuer : SessionId) (c : Service W V X)
    {t : Sys Nat W (Database.Slot V) X} (reach : Reachable H d0 c.log.keeper) (keeps : Keeps epoch c)
    (step : Step H d0 c.log.keeper t) (framed : Framed c.log.keeper t)
    (r : Recorded (fun v => stored (v + 1)) epoch t) :
    ∃ a u, Moves H d0 home stored c a u ∧ u.log.keeper = t ∧ u.log.floor = c.log.floor ∧ Keeps epoch u ∧
      Names home issuer epoch a c.log.keeper t := by
  rcases step_shape step framed with quiet | ⟨T, fresh, hot, installed, wlen⟩ |
    ⟨S, frame, g, installedAt, hot, gen, installed, fits, same⟩
  · refine ⟨_, _, .keep c t step quiet, rfl, rfl, fun S i there => keeps S i ?_, quiet_names quiet issuer .keep⟩
    exact (congrFun quiet.2 S).symm.trans there
  · obtain ⟨_, _, _, version, _⟩ := installs step fresh installed
    have only : ∀ U, c.log.keeper.installed U = none → t.installed U ≠ none → U = T := by
      intro U absent there
      have named := (installs step absent there).2.2.1
      injection named.symm.trans hot
    have after : ∀ x, x = epoch T → ∀ U i, t.installed U = some i → upd c.epochs T x U = epoch U := by
      intro x value U i there
      by_cases same : U = T
      · rw [same, upd_same, value]
      · rw [upd_of_ne _ _ same]
        cases old : c.log.keeper.installed U with
        | some j => exact keeps U j old
        | none => exact absurd (only U old (by rw [there]; exact Option.some_ne_none _)) same
    have unwritten : ∀ U, t.wlen U ≠ c.log.keeper.wlen U + 1 := by
      intro U longer
      rw [wlen] at longer
      omega
    rcases chosen inj reach step r fresh installed with opened | ⟨S, g, g', was, genS, genT, writer, same⟩
    · have value : stored t.ver = epoch T := (congrArg stored version).trans opened.symm
      refine ⟨.serve ⟨home, issuer, .claim (stored t.ver) Writer.Guard.none 0⟩, _,
        .claim c issuer Writer.Guard.none 0 t T step fresh hot installed, rfl, rfl, after _ value,
        ⟨fun U _ _ longer => absurd longer (unwritten U), fun U absent there => .inr ⟨Writer.Guard.none, 0, ?_⟩⟩⟩
      rw [only U absent there, value]
    · obtain ⟨i, installedS⟩ : ∃ i, c.log.keeper.installed S = some i := by
        have ok := (reachable_inv inj reach).head_ok
        unfold HeadOk at ok
        rw [was] at ok
        exact ok.1
      refine ⟨.roll, _, .roll c t S T g g' step was genS genT writer fresh hot installed, rfl, rfl,
        after _ ((keeps S i installedS).trans same.symm),
        ⟨fun U _ _ longer => absurd longer (unwritten U), fun U absent there => .inl ⟨rfl, S, was, ?_⟩⟩⟩
      rw [only U absent there]
      exact same
  · subst same
    refine ⟨.serve ⟨home, issuer, .append (c.epochs S) (c.log.keeper.wlen S + 1) 0 frame.stored.digest⟩, _,
      .append c issuer 0 frame.stored.digest S g installedAt frame hot gen installed fits rfl, rfl, rfl,
      fun U i there => keeps U i there, ⟨fun U serving _ _ => ⟨0, frame.stored.digest, ?_⟩, fun U fresh later => ?_⟩⟩
    · have same : U = S := by injection serving.symm.trans hot
      rw [same, keeps S installedAt installed]
    · exact (later fresh).elim

/-! ## The execution -/

variable (r : Execution H d0 W X)

theorem reachable : ∀ n, Reachable H d0 (r.keeper n)
  | 0 => by
    obtain ⟨root, log0, born⟩ := r.born
    rw [born]
    exact Reachable.init root log0
  | n + 1 => by
    rcases r.next n with ⟨step, _, _⟩ | ⟨same, _⟩
    · exact Reachable.step (reachable n) step
    · rw [same]
      exact reachable n

/-- The service state `c` is the execution's at time `n`. -/
structure At (epoch : Nat → Nat) (n : Nat) (c : Service W V X) : Prop where
  keeper : c.log.keeper = r.keeper n
  floor : c.log.floor = r.floor n
  keeps : Keeps epoch c

theorem advance (inj : ChainInjective H) (records : ∀ n, Recorded (fun v => stored (v + 1)) epoch (r.keeper n))
    (issuer : SessionId) (n : Nat) (c : Service W V X) (here : At r epoch n c) :
    ∃ a u, Moves H d0 home stored c a u ∧ At r epoch (n + 1) u ∧
      Names home issuer epoch a (r.keeper n) (r.keeper (n + 1)) := by
  obtain ⟨keeper, floor, keeps⟩ := here
  rcases r.next n with ⟨step, framed, still⟩ | ⟨same, still | ⟨raised, covers⟩⟩
  · have reach := reachable r n
    rw [← keeper] at step framed reach
    obtain ⟨a, u, move, reached, kept, keeps', names⟩ :=
      moves_of_step (home := home) inj issuer c reach keeps step framed (records (n + 1))
    rw [keeper] at names
    exact ⟨a, u, move, ⟨reached, kept.trans (floor.trans still.symm), keeps'⟩, names⟩
  · have quiet : Quiet (r.keeper n) (r.keeper (n + 1)) := by
      rw [same]
      exact ⟨fun _ _ => rfl, rfl⟩
    exact ⟨.idle, c, .idle c, ⟨keeper.trans same.symm, floor.trans still.symm, keeps⟩, quiet_names quiet issuer .idle⟩
  · have quiet : Quiet (r.keeper n) (r.keeper (n + 1)) := by
      rw [same]
      exact ⟨fun _ _ => rfl, rfl⟩
    rw [← floor] at raised
    rw [← keeper] at covers
    exact ⟨.reclaim (r.floor (n + 1)), _, .reclaim c _ raised covers, ⟨keeper.trans same.symm, rfl, keeps⟩,
      quiet_names quiet issuer _⟩

/-- The service states of the execution. -/
noncomputable def path (inj : ChainInjective H)
    (records : ∀ n, Recorded (fun v => stored (v + 1)) epoch (r.keeper n)) (home : DatabaseId)
    (issuer : Nat → SessionId) : (n : Nat) → { c : Service W V X // At r epoch n c }
  | 0 => ⟨⟨{ keeper := r.keeper 0, floor := r.floor 0, heads := fun _ => none }, epoch⟩, ⟨rfl, rfl, fun _ _ _ => rfl⟩⟩
  | n + 1 =>
    ⟨(advance (home := home) r inj records (issuer n) n (path inj records home issuer n).1
        (path inj records home issuer n).2).choose_spec.choose,
      (advance (home := home) r inj records (issuer n) n (path inj records home issuer n).1
        (path inj records home issuer n).2).choose_spec.choose_spec.2.1⟩

/-- **Every execution whose heads follow `sealed_epoch` is a run of the deployment.** The states are the execution's own,
with the recorded epochs, and `issuer n` is the session that the label at time `n` names. -/
theorem realizes (inj : ChainInjective H) (records : ∀ n, Recorded (fun v => stored (v + 1)) epoch (r.keeper n))
    (home : DatabaseId) (issuer : Nat → SessionId) :
    ∃ (states : Nat → Service W V X) (acts : Nat → Act),
      (∃ root log0, (states 0).log.keeper = Sys.init root log0 ∧ (states 0).log.floor = 0 ∧
        (states 0).log.heads = fun _ => none) ∧
      (∀ n, Moves H d0 home stored (states n) (acts n) (states (n + 1))) ∧
      ∀ n, (states n).log.keeper = r.keeper n ∧ (states n).log.floor = r.floor n ∧ Keeps epoch (states n) ∧
        Names home (issuer n) epoch (acts n) (r.keeper n) (r.keeper (n + 1)) := by
  refine ⟨fun n => (path r inj records home issuer n).1,
    fun n => (advance (home := home) r inj records (issuer n) n (path r inj records home issuer n).1
      (path r inj records home issuer n).2).choose, ?_, fun n => ?_, fun n => ?_⟩
  · obtain ⟨root, log0, cold⟩ := r.born
    exact ⟨root, log0, cold, r.unreleased, rfl⟩
  · exact (advance (home := home) r inj records (issuer n) n (path r inj records home issuer n).1
      (path r inj records home issuer n).2).choose_spec.choose_spec.1
  · have here := (path r inj records home issuer n).2
    exact ⟨here.keeper, here.floor, here.keeps,
      (advance (home := home) r inj records (issuer n) n (path r inj records home issuer n).1
        (path r inj records home issuer n).2).choose_spec.choose_spec.2.2⟩

#print axioms chosen
#print axioms moves_of_step
#print axioms realizes

end RTDB.System.Compose.RecordedRun
