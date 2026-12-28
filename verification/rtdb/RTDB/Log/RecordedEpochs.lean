import RTDB.Log.Logkeeper
import RTDB.Log.Contract
import Logkeeper.RegisterElection

/-! # The epochs that the head records

`Log.Logkeeper.Timeline.ofRun` numbers each installation by the time of the model, a roll included. The register numbers
otherwise. `put_head` (`log/src/scoped_head.rs`) records in the head object the version that opened the writer's tenure,
and a roll keeps it (`sealed_epoch`, link area `seat_ownership`). So an epoch read from a head is not an epoch of that
timeline.

Here the timeline takes its epochs from the heads. `epoch S` is what the head that installed segment `S` records, and
`number v` is what a new tenure records when its head replaces version `v`. For a served database that is the version that
the swap writes. `Recorded` states the rule of `sealed_epoch` over the state that Logkeeper's model keeps: which version
each segment was installed over, which seal it replaced and whose genesis it has. `timeline_of_records` builds one installed
history whose epochs are exactly the recorded ones, so a decoded head speaks of that history.

What the caller supplies:

* `Recorded` at each observed state, from the seals that installed the heads. `put_head` gives it for each seal: a roll is
  refused unless the head it replaces is the Hot head of the same writer on the segment that the roll names, and that head's
  seal is the one that installs the successor.
* `number` rises with the version. The version of a stored head rises by one with each write of the register. A database
  that starts from an image starts at its own first version, so `number` need not be the identity.

A private restore records one epoch for every writer that stages its record, also when a second one replaces an empty first.
Those heads are not public, and the restore publishes a parked head. They are no installations of this history.

Lean was not run on this file. -/

set_option autoImplicit false

namespace RTDB.Log.RecordedEpochs

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure)
open _root_.Logkeeper.Composition (AppendOp HistoryRunSteps HistoryStep HistoryRun RollInput)
open RTDB.Log.Logkeeper (Prefix Timeline)

/-! ## The production decisions (link area `seat_ownership`) -/

inductive SealCheck where
  | consumes | resolves | asks | refused
  deriving DecidableEq

/-- A claimed Move or Resume must be selected even when the seal would resolve a quarantine. -/
def sealCheck (controlled selects ending recovers : Bool) : SealCheck :=
  if controlled then
    if selects then .consumes else .refused
  else if ending || recovers then .resolves else .asks

theorem sealCheck_refused (controlled selects ending recovers : Bool) :
    sealCheck controlled selects ending recovers = .refused ↔ controlled = true ∧ selects = false := by
  cases controlled <;> cases selects <;> cases ending <;> cases recovers <;> decide

/-- If the control slot can carry a mark, every ordinary seal has to ask for it. -/
theorem sealCheck_asks (controlled selects ending recovers : Bool) :
    sealCheck controlled selects ending recovers = .asks ↔
      controlled = false ∧ ending = false ∧ recovers = false := by
  cases controlled <;> cases selects <;> cases ending <;> cases recovers <;> decide

/-- The order on the selected record and the order on the head are the same optional digest. -/
def orderMatches {α : Type} (stated shown : Option α) : Prop := stated = shown

def installOrder {α : Type} (ended : Bool) (stated shown : Option α) : Prop :=
  ended = false ∧ orderMatches stated shown

/-- A read of the order selected by a successful End must agree with the first installation. -/
theorem installed_order_reads_back {α : Type} (ended : Bool) (written shown observed : Option α)
    (installed : installOrder ended written shown) (seen : orderMatches observed shown) :
    ended = false ∧ written = observed := by
  obtain ⟨first, selected⟩ := installed
  exact ⟨first, Eq.trans selected (Eq.symm seen)⟩

#print axioms installed_order_reads_back

/-- A selected Resume starts at the parked head of its own pool. -/
def resumeBasis (cold samePool : Bool) : Prop := cold = true ∧ samePool = true

def prepareResume (cold samePool plain explicitAnnex : Bool) : Prop :=
  resumeBasis cold samePool ∧ plain = true ∧ explicitAnnex = true

def installResume (sameDatabase sameAnnex plain setsAnnex : Bool) : Prop :=
  sameDatabase = true ∧ sameAnnex = true ∧ plain = true ∧ setsAnnex = true

def replayWake (epoch installed : Nat) (samePool landed : Bool) : Prop :=
  epoch = installed ∧ samePool = true ∧ landed = true

/-- An installation and its readback both preserve the explicit selection.
A different writer epoch cannot stand for this installation even in the same pool. -/
theorem resumed_writer (cold localPool plain explicitAnnex sameDatabase sameAnnex setsAnnex : Bool)
    (epoch installed : Nat) (readPool landed : Bool)
    (prepared : prepareResume cold localPool plain explicitAnnex)
    (accepted : installResume sameDatabase sameAnnex plain setsAnnex)
    (read : replayWake epoch installed readPool landed) :
    cold = true ∧ localPool = true ∧ explicitAnnex = true ∧ sameDatabase = true ∧
      sameAnnex = true ∧ setsAnnex = true ∧ epoch = installed ∧ readPool = true ∧ landed = true :=
  ⟨prepared.1.1, prepared.1.2, prepared.2.2, accepted.1, accepted.2.1, accepted.2.2.2, read⟩

#print axioms resumed_writer

/-- The epoch that a seal records. `rolls` is `none` for a seal that opens a tenure, and otherwise says whether the head it
replaces is the Hot head of the same writer on the segment that the roll names. -/
def sealedEpoch (rolls : Option Bool) (held opened : Nat) : Option Nat :=
  match rolls with
  | none => some opened
  | some own => if own then some held else none

/-- The writer a restore can name while the parked base still occupies the register. -/
def nextWriter (base : Nat) : Option Nat :=
  if base < 18446744073709551615 then some (base + 1) else none

/-- No epoch already installed at the base can be the new writer.
The comparison also excludes a wrapped successor at word exhaustion. -/
theorem nextWriter_after {base held writer : Nat} (old : held ≤ base)
    (opened : nextWriter base = some writer) :
    writer = base + 1 ∧ held < writer ∧ writer < 2 ^ 64 := by
  unfold nextWriter at opened
  split at opened
  · have eq := Option.some.inj opened
    refine ⟨eq.symm, ?_, ?_⟩ <;> omega
  · cases opened

/-- A replacement staging the same writer cannot have selected a different parked version. -/
theorem nextWriter_same_base {first second writer : Nat}
    (one : nextWriter first = some writer) (two : nextWriter second = some writer) : first = second := by
  have a := (nextWriter_after (Nat.le_refl first) one).1
  have b := (nextWriter_after (Nat.le_refl second) two).1
  omega

/-- Whether a write that judged no mark may replace the public head: it keeps the recorded epoch, the last seal and the
head, or it ends a private restore. -/
def unsealed (before next : Nat × Nat) (sameHead wasPrivate stillPrivate : Bool) : Bool :=
  (decide (before = next) && sameHead) || (wasPrivate && !stillPrivate)

/-- A public tenure moves only by a seal that the register judged. -/
theorem unsealed_keeps_tenure {before next : Nat × Nat} {sameHead stillPrivate : Bool}
    (passed : unsealed before next sameHead false stillPrivate = true) : before = next ∧ sameHead = true := by
  simpa [unsealed] using passed

/-! ## The rule over the register's history -/

variable {W R D X : Type} {H : ChainHash D R} {d0 : D} {number epoch : Nat → Nat} {a b : Sys Nat W R X}

/-- One seal closed `S` and installed `T`, for the same writer. -/
structure Rolls (s : Sys Nat W R X) (S T : Nat) : Prop where
  replaced : ∃ sr, s.sealed S = some sr ∧ s.installed T = some sr.time
  writer : ∃ g g', s.gen S = some g ∧ s.gen T = some g' ∧ g'.writer = g.writer

/-- Each installed segment has the epoch that `sealed_epoch` chose for the seal that installed it. -/
structure Recorded (number epoch : Nat → Nat) (s : Sys Nat W R X) : Prop where
  rule : ∀ v T, s.hotAt v = some T → ∃ rolls held, sealedEpoch rolls held (number v) = some (epoch T) ∧
    (rolls = some true → ∃ S, Rolls s S T ∧ held = epoch S)

/-- A segment opened its tenure or continues the one that its seal closed. -/
theorem Recorded.cases (r : Recorded number epoch a) {v T : Nat} (won : a.hotAt v = some T) :
    epoch T = number v ∨ ∃ S, Rolls a S T ∧ epoch T = epoch S := by
  obtain ⟨rolls, held, chosen, roll⟩ := r.rule v T won
  match rolls, chosen, roll with
  | none, chosen, _ => exact .inl (Option.some.inj chosen).symm
  | some false, chosen, _ => exact absurd chosen (by simp [sealedEpoch])
  | some true, chosen, roll =>
    obtain ⟨S, rolled, same⟩ := roll rfl
    have kept : held = epoch T := by simpa [sealedEpoch] using chosen
    exact .inr ⟨S, rolled, kept.symm.trans same⟩

/-- A seal is new only in the step that makes it. -/
theorem sealed_before (step : Step H d0 a b) {S : Nat} {sr : SealRec Nat} (shut : b.sealed S = some sr) :
    a.sealed S = some sr ∨ sr.time = a.now := by
  cases step with
  | sealTo T F E nx destination hh hcert hrep hnext hkey =>
    change upd a.sealed T (some ⟨E, F, a.now⟩) S = some sr at shut
    by_cases same : S = T
    · subst same
      rw [upd_same] at shut
      cases shut
      exact .inr rfl
    · rw [upd_of_ne _ _ same] at shut
      exact .inl shut
  | _ => exact .inl shut

/-- The records of a later state are those of an earlier one for what was installed then. -/
theorem Recorded.back (inj : ChainInjective H) (reach : Reachable H d0 a) (step : Step H d0 a b)
    (r : Recorded number epoch b) : Recorded number epoch a := by
  have inv := reachable_inv inj reach
  have versions := (reachable_key_invariants reach).2
  constructor
  intro v T won
  obtain ⟨rolls, held, chosen, roll⟩ := r.rule v T
    (_root_.Logkeeper.RegisterElection.keepsHotAt (.tail .refl step) (versions.past v T won) won).1
  refine ⟨rolls, held, chosen, fun yes => ?_⟩
  obtain ⟨S, ⟨⟨sr, shut, here⟩, g, g', genS, genT, writer⟩, same⟩ := roll yes
  obtain ⟨t, installed⟩ := versions.version_to_time v T won
  have time : t = sr.time := Option.some.inj ((step.keeps_installed installed).symm.trans here)
  have young := inv.inst_time T t installed
  rcases sealed_before step shut with old | late
  · obtain ⟨tS, installedS, _⟩ := inv.sealed_inst S sr old
    obtain ⟨h, genS'⟩ := inv.inst_gen S tS installedS
    obtain ⟨h', genT'⟩ := inv.inst_gen T t installed
    have eqS : h = g := Option.some.inj ((step.keeps_genesis genS').symm.trans genS)
    have eqT : h' = g' := Option.some.inj ((step.keeps_genesis genT').symm.trans genT)
    exact ⟨S, ⟨⟨sr, old, installed.trans (congrArg some time)⟩, g, g', genS'.trans (congrArg some eqS),
      genT'.trans (congrArg some eqT), writer⟩, same⟩
  · omega

theorem Recorded.backs (inj : ChainInjective H) (reach : Reachable H d0 a) (run : Steps H d0 a b) :
    Recorded number epoch b → Recorded number epoch a := by
  induction run with
  | refl => exact id
  | tail past step ih => exact fun r => ih (r.back inj (past.reachable reach) step)

/-- Every recorded epoch is below the one that a new tenure would record. -/
theorem Recorded.below (inj : ChainInjective H) (reach : Reachable H d0 a)
    (rise : ∀ v w, v < w → number v < number w) (r : Recorded number epoch a) (t : Nat) :
    ∀ T, a.installed T = some t → epoch T < number a.ver := by
  have versions := (reachable_key_invariants reach).2
  induction t using Nat.strongRecOn with
  | ind t ih =>
    intro T installed
    obtain ⟨v, won⟩ := versions.time_to_version T t installed
    rcases r.cases won with opened | ⟨S, ⟨⟨sr, shut, here⟩, _⟩, same⟩
    · rw [opened]
      exact rise _ _ (versions.past v T won)
    · obtain ⟨tS, installedS, before, _⟩ := (reachable_inv inj reach).sealed_inst S sr shut
      have time : sr.time = t := Option.some.inj (here.symm.trans installed)
      rw [same]
      exact ih tS (by omega) S installedS

/-! ## One installed history with the recorded epochs -/

/-- A tenure and sync map over `a` whose epochs are the recorded ones. -/
structure History (D : Type) (epoch : Nat → Nat) (a : Sys Nat W R X) where
  tenure : WriterFaithfulTenure a
  sync : AppendOp D → Nat → Option Nat
  epochs : ∀ S t, a.installed S = some t → tenure.epochOf S = epoch S

private theorem epochs_after {installed : Nat → Option Nat} {epochOf : Nat → Nat} {S e now : Nat}
    (old : ∀ T t, installed T = some t → epochOf T = epoch T) (new : e = epoch S) :
    ∀ T t, upd installed S (some now) T = some t → upd epochOf S e T = epoch T := by
  intro T t at_
  by_cases same : T = S
  · subst same
    rw [upd_same]
    exact new
  · rw [upd_of_ne _ _ same] at at_ ⊢
    exact old T t at_

/-- **One keeper step continues the history with the epoch that its head records.** -/
theorem History.next (inj : ChainInjective H) (reach : Reachable H d0 a)
    (rise : ∀ v w, v < w → number v < number w) (x : History D epoch a) (step : Step H d0 a b)
    (r : Recorded number epoch b) :
    ∃ y : History D epoch b, HistoryRunSteps H d0 a x.tenure x.sync b y.tenure y.sync := by
  by_cases same : b.installed = a.installed
  · obtain ⟨tenure, sync, run⟩ :=
      _root_.Logkeeper.Composition.HistoryRunSteps.of_same_installations inj reach x.tenure x.sync
        (Steps.tail Steps.refl step) same
    refine ⟨⟨tenure, sync, fun S t h => ?_⟩, run⟩
    rw [same] at h
    rw [run.tenureExtends.keepsEpoch S t h]
    exact x.epochs S t h
  have inv := reachable_inv inj reach
  have above : ∀ T t, a.installed T = some t → x.tenure.epochOf T < number a.ver := by
    intro T t h
    rw [x.epochs T t h]
    exact (r.back inj reach step).below inj reach rise t T h
  cases step with
  | sealTo S F E nx destination hh hcert hrep hnext hkey =>
    cases nx with
    | hot S' =>
      obtain ⟨g', hg', -, hfresh, -⟩ := id hnext
      rcases r.cases (show upd a.hotAt a.ver (some S') a.ver = some S' from upd_same _ _ _) with
        opened | ⟨P, ⟨⟨sr, shut, here⟩, p, p', genP, genS', writer⟩, kept⟩
      · have strict : ∀ T t, a.installed T = some t → x.tenure.epochOf T < epoch S' := by
          rw [opened]
          exact above
        refine ⟨⟨x.tenure.extendNewEpoch inj reach hg' hfresh strict rfl rfl, x.sync, ?_⟩,
          .tail (.refl _ _) (.newEpochSeal inj reach S F E S' destination _ g' hh hcert hrep
            hnext hkey hg' hfresh strict)⟩
        intro T t h
        exact epochs_after (installed := a.installed) (now := a.now) x.epochs rfl T t h
      · change upd a.sealed S (some ⟨E, F, a.now⟩) P = some sr at shut
        change upd a.installed S' (some a.now) S' = some sr.time at here
        rw [upd_same] at here
        have time : a.now = sr.time := Option.some.inj here
        have own : P = S := by
          by_cases eq : P = S
          · exact eq
          · rw [upd_of_ne _ _ eq] at shut
            obtain ⟨_, _, _, young⟩ := inv.sealed_inst P sr shut
            omega
        have genS : a.gen S = some p := by
          rw [← own]
          exact genP
        have genT : a.gen S' = some p' := genS'
        obtain ⟨tS, installedS⟩ : ∃ t, a.installed S = some t := by
          have ok := inv.head_ok
          unfold HeadOk at ok
          rw [hh] at ok
          exact ok.1
        have bound : (RollInput.mk a.ver S S' (.live S)).binding p'.writer = some (a.ver, S, S, S', p.writer) := by
          rw [writer]
          rfl
        refine ⟨⟨x.tenure.extendRoll inj reach hh genS genT hfresh (RollInput.sameWriter bound) rfl rfl, x.sync, ?_⟩,
          .tail (.refl _ _) (.roll inj reach S F E S' destination p p' hh hcert hrep hnext hkey genS genT hfresh
            _ bound)⟩
        intro T t h
        refine epochs_after (installed := a.installed) (now := a.now) x.epochs ?_ T t h
        rw [x.epochs S tS installedS, kept, own]
    | _ => exact (same rfl).elim
  | wake S' th root g' hh hg hb hi hc hkey =>
    rcases r.cases (show upd a.hotAt a.ver (some S') a.ver = some S' from upd_same _ _ _) with
      opened | ⟨P, ⟨⟨sr, shut, here⟩, _⟩, _⟩
    · have strict : ∀ T t, a.installed T = some t → x.tenure.epochOf T < epoch S' := by
        rw [opened]
        exact above
      refine ⟨⟨x.tenure.extendNewEpoch inj reach hg hi strict rfl rfl, x.sync, ?_⟩,
        .tail (.refl _ _) (.newEpochWake inj reach S' th _ root g' hh hg hb hi hc hkey strict)⟩
      intro T t h
      exact epochs_after (installed := a.installed) (now := a.now) x.epochs rfl T t h
    · -- A wake seals nothing, so no seal has its time.
      change a.sealed P = some sr at shut
      change upd a.installed S' (some a.now) S' = some sr.time at here
      rw [upd_same] at here
      have time : a.now = sr.time := Option.some.inj here
      obtain ⟨_, _, _, young⟩ := inv.sealed_inst P sr shut
      omega
  | _ => exact (same rfl).elim

theorem History.nexts (inj : ChainInjective H) (reach : Reachable H d0 a)
    (rise : ∀ v w, v < w → number v < number w) (x : History D epoch a) (run : Steps H d0 a b) :
    Recorded number epoch b →
      ∃ y : History D epoch b, HistoryRunSteps H d0 a x.tenure x.sync b y.tenure y.sync := by
  induction run with
  | refl => exact fun _ => ⟨x, .refl _ _⟩
  | tail past step ih =>
    intro r
    have reached := past.reachable reach
    obtain ⟨y, one⟩ := ih (r.back inj reached step)
    obtain ⟨z, two⟩ := y.next inj reached rise step r
    exact ⟨z, one.trans two⟩

/-- Every reachable state whose heads follow the rule has a rooted history with their epochs. -/
theorem History.ofReachable (inj : ChainInjective H) {key : W → Nat}
    (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) (rise : ∀ v w, v < w → number v < number w)
    (reach : Reachable H d0 a) :
    Recorded number epoch a → ∃ x : History D epoch a, HistoryRun H d0 key a x.tenure x.sync := by
  induction reach with
  | init root log0 =>
    exact fun _ => ⟨⟨_root_.Logkeeper.Ideal.Export.WriterFaithfulTenure.init root log0 key keyInj, fun _ _ => none,
      fun _ _ h => by simp [Sys.init] at h⟩, root, log0, keyInj, .refl _ _⟩
  | step past step ih =>
    intro r
    obtain ⟨x, rooted⟩ := ih (r.back inj past step)
    obtain ⟨y, run⟩ := x.next inj past rise step r
    exact ⟨y, rooted.extend run⟩

variable {key : W → Nat} {states : Nat → Sys Nat W R X}

private noncomputable def historyAt (inj : ChainInjective H) (rise : ∀ v w, v < w → number v < number w)
    (start : History D epoch (states 0)) (reach : ∀ t, Reachable H d0 (states t))
    (steps : ∀ t, Steps H d0 (states t) (states (t + 1))) (r : ∀ t, Recorded number epoch (states t)) :
    (t : Nat) → History D epoch (states t)
  | 0 => start
  | t + 1 => Classical.choose
      ((historyAt inj rise start reach steps r t).nexts inj (reach t) rise (steps t) (r (t + 1)))

/-- **A run whose heads follow the rule of `sealed_epoch` is one installed history, and its epochs are the recorded
ones.** -/
theorem timeline_of_records (inj : ChainInjective H) (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2)
    (rise : ∀ v w, v < w → number v < number w) (reach : Reachable H d0 (states 0))
    (steps : ∀ t, Steps H d0 (states t) (states (t + 1))) (r : ∀ t, Recorded number epoch (states t)) :
    ∃ line : Timeline H d0 key states,
      ∀ t S i, (states t).installed S = some i → (line.prefixAt t).tenure.epochOf S = epoch S := by
  obtain ⟨start, rooted⟩ := History.ofReachable (key := key) inj keyInj rise reach (r 0)
  have all := RTDB.Log.Logkeeper.reachable_of_steps reach steps
  exact ⟨Timeline.ofHistory (fun t => (historyAt inj rise start all steps r t).tenure)
      (fun t => (historyAt inj rise start all steps r t).sync) rooted
      (fun t => Classical.choose_spec
        ((historyAt inj rise start all steps r t).nexts inj (all t) rise (steps t) (r (t + 1)))),
    fun t => (historyAt inj rise start all steps r t).epochs⟩

/-- The owner of an installed segment is the writer of its genesis, under the key map of the history. -/
theorem owner_of_genesis (x : Prefix H d0 key a) {S i : Nat} {g : Genesis Nat W} (installed : a.installed S = some i)
    (gen : a.gen S = some g) : x.tenure.ownerOf S = key g.writer := by
  obtain ⟨root, log0, inj, run⟩ := x.rooted
  have same : x.tenure.writerKey = key := run.tenureExtends.sameWriterKey
  rw [x.tenure.ownerMatchesGenesis S i g installed gen, same]

#print axioms sealCheck_refused
#print axioms sealCheck_asks
#print axioms unsealed_keeps_tenure
#print axioms Recorded.backs
#print axioms Recorded.below
#print axioms History.next
#print axioms timeline_of_records
#print axioms owner_of_genesis

end RTDB.Log.RecordedEpochs
