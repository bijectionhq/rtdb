import RTDB.Log.FencedLog
import RTDB.Log.Port
import RTDB.Log.Settle
import RTDB.Log.Contract
import Logkeeper.Ideal.Durability
import Logkeeper.Composition
import Logkeeper.Keeper.DoubleBuffer
import Logkeeper.Keeper.Queue
import Logkeeper.QuorumDurability
import Logkeeper.Ideal.Theorems
import Logkeeper.WalNamespace

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log.Logkeeper

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure)
open _root_.Logkeeper.Composition (AppendOp OperationAckBinding)

variable {K W R D X : Type} {H : ChainHash D R} {d0 : D} {s : Sys K W R X}

open _root_.Logkeeper.Composition (HistoryRunSteps HistoryStep HistoryRun)

/-- One observation carries both indices of the same installed history. -/
structure Prefix (H : ChainHash D R) (d0 : D) (key : W → Nat) (a : Sys Nat W R X) where
  tenure : WriterFaithfulTenure a
  sync : AppendOp D → Nat → Option Nat
  rooted : HistoryRun H d0 key a tenure sync

variable {key : W → Nat} {states : Nat → Sys Nat W R X}

def Prefix.Extends {a b : Sys Nat W R X} (x : Prefix H d0 key a) (y : Prefix H d0 key b) :=
  HistoryRunSteps H d0 a x.tenure x.sync b y.tenure y.sync

/-- Only adjacent observations are inputs. Longer intervals concatenate
these exact continuations, including stuttering replica steps. -/
structure Timeline (H : ChainHash D R) (d0 : D) (key : W → Nat)
    (states : Nat → Sys Nat W R X) where
  prefixAt : ∀ t, Prefix H d0 key (states t)
  adjacent : ∀ t, (prefixAt t).Extends (prefixAt (t+1))

/-- Use the actual opening decisions, including rolls. Reconstruct the
rooted prefix from the adjacent steps instead of choosing a new partition. -/
def Timeline.ofHistory (wf : ∀ t, WriterFaithfulTenure (states t))
    (sync : Nat → AppendOp D → Nat → Option Nat)
    (start : HistoryRun H d0 key (states 0) (wf 0) (sync 0))
    (steps : ∀ t, HistoryRunSteps H d0 (states t) (wf t) (sync t)
      (states (t+1)) (wf (t+1)) (sync (t+1))) : Timeline H d0 key states where
  prefixAt t := ⟨wf t, sync t, by
    induction t with
    | zero => exact start
    | succ t ih => exact ih.extend (steps t)⟩
  adjacent := steps

theorem Timeline.interval (line : Timeline H d0 key states) {i j : Nat} (le : i ≤ j) :
    HistoryRunSteps H d0 (states i) (line.prefixAt i).tenure (line.prefixAt i).sync
      (states j) (line.prefixAt j).tenure (line.prefixAt j).sync := by
  induction le with
  | refl => exact .refl _ _
  | step _ ih => exact ih.trans (line.adjacent _)

/-! ## Every run of the ideal keepers is one installed history

`Timeline.ofHistory` takes the adjacent history steps as given. `Timeline.ofRun` derives them:
every `Ideal.Step` lifts to a `HistoryStep` continuation over one tenure and sync map. A step that
installs no segment continues the given history (`HistoryRunSteps.of_same_installations`); the two
that install one (`sealTo` to `.hot`, `wake`) open a fresh tenure numbered by the installation
time, which lies above every epoch already installed because each segment's epoch is at most its
own installation time (`Numbered`). -/

/-- A tenure and sync map over `a` in which every installed segment's epoch is at most the time
it was installed. -/
structure Numbered (D : Type) (a : Sys Nat W R X) where
  tenure : WriterFaithfulTenure a
  sync : AppendOp D → Nat → Option Nat
  numbered : ∀ S t, a.installed S = some t → tenure.epochOf S ≤ t

/-- **One keeper step, or a stutter, continues a numbered history.** -/
theorem Numbered.next (inj : ChainInjective H) {a b : Sys Nat W R X} (reach : Reachable H d0 a)
    (x : Numbered D a) (step : Step H d0 a b ∨ b = a) :
    ∃ y : Numbered D b, HistoryRunSteps H d0 a x.tenure x.sync b y.tenure y.sync := by
  rcases step with step | rfl
  rotate_left 1
  · exact ⟨x, .refl _ _⟩
  by_cases same : b.installed = a.installed
  · obtain ⟨tenure, sync, run⟩ :=
      _root_.Logkeeper.Composition.HistoryRunSteps.of_same_installations inj reach x.tenure x.sync
        (Steps.tail Steps.refl step) same
    refine ⟨⟨tenure, sync, fun S t h => ?_⟩, run⟩
    rw [same] at h
    rw [run.tenureExtends.keepsEpoch S t h]
    exact x.numbered S t h
  have above : ∀ T t, a.installed T = some t → x.tenure.epochOf T < a.now :=
    fun T t h => Nat.lt_of_le_of_lt (x.numbered T t h) ((reachable_inv inj reach).inst_time T t h)
  cases step with
  | sealTo S F E nx destination hh hcert hrep hnext hkey =>
    cases nx with
    | hot S' =>
      obtain ⟨g', hg', -, hfresh, -⟩ := id hnext
      refine ⟨⟨x.tenure.extendNewEpoch inj reach hg' hfresh above rfl rfl, x.sync, ?_⟩,
        .tail (.refl _ _) (.newEpochSeal inj reach S F E S' destination _ g' hh hcert hrep
          hnext hkey hg' hfresh above)⟩
      intro T t h
      show upd x.tenure.epochOf S' a.now T ≤ t
      change upd a.installed S' (some a.now) T = some t at h
      by_cases hT : T = S'
      · subst hT
        rw [upd_same] at h
        rw [upd_same]
        exact Nat.le_of_eq (Option.some.inj h)
      · rw [upd_of_ne _ _ hT] at h
        rw [upd_of_ne _ _ hT]
        exact x.numbered T t h
    | _ => exact (same rfl).elim
  | wake S' th root g' hh hg hb hi hc hkey =>
    refine ⟨⟨x.tenure.extendNewEpoch inj reach hg hi above rfl rfl, x.sync, ?_⟩,
      .tail (.refl _ _) (.newEpochWake inj reach S' th _ root g' hh hg hb hi hc hkey above)⟩
    intro T t h
    show upd x.tenure.epochOf S' a.now T ≤ t
    change upd a.installed S' (some a.now) T = some t at h
    by_cases hT : T = S'
    · subst hT
      rw [upd_same] at h
      rw [upd_same]
      exact Nat.le_of_eq (Option.some.inj h)
    · rw [upd_of_ne _ _ hT] at h
      rw [upd_of_ne _ _ hT]
      exact x.numbered T t h
  | _ => exact (same rfl).elim

/-- A numbered history rooted at the initial state. -/
structure Rooted (H : ChainHash D R) (d0 : D) (key : W → Nat) (a : Sys Nat W R X)
    extends Numbered D a where
  rooted : HistoryRun H d0 key a tenure sync

/-- The initial state carries the empty history. -/
theorem Rooted.init (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) (root : Nat → R)
    (log0 : Nat → Nat → R) :
    Nonempty (Rooted H d0 key (Sys.init (K := Nat) (W := W) (X := X) root log0)) :=
  ⟨{ tenure := _root_.Logkeeper.Ideal.Export.WriterFaithfulTenure.init root log0 key keyInj
     sync := fun _ _ => none
     numbered := fun _ _ h => by simp [Sys.init] at h
     rooted := ⟨root, log0, keyInj, .refl _ _⟩ }⟩

/-- Any number of keeper steps continue a numbered history. -/
theorem Numbered.nexts (inj : ChainInjective H) {a b : Sys Nat W R X} (reach : Reachable H d0 a)
    (x : Numbered D a) (run : Steps H d0 a b) :
    ∃ y : Numbered D b, HistoryRunSteps H d0 a x.tenure x.sync b y.tenure y.sync := by
  induction run with
  | refl => exact ⟨x, .refl _ _⟩
  | tail past step ih =>
    obtain ⟨y, one⟩ := ih
    obtain ⟨z, two⟩ := y.next inj (past.reachable reach) (.inl step)
    exact ⟨z, one.trans two⟩

/-- Every reachable state carries a history. A database born from its parent's image starts at such a
state, so its history includes its parent's. -/
theorem Rooted.ofReachable (inj : ChainInjective H) (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2)
    {a : Sys Nat W R X} (reach : Reachable H d0 a) : Nonempty (Rooted H d0 key a) := by
  induction reach with
  | init root log0 => exact Rooted.init keyInj root log0
  | step past step ih =>
    obtain ⟨x⟩ := ih
    obtain ⟨y, run⟩ := x.toNumbered.next inj past (.inl step)
    exact ⟨{ toNumbered := y, rooted := x.rooted.extend run }⟩

/-- Every observed state of a run from a reachable state is reachable. -/
theorem reachable_of_steps (reach : Reachable H d0 (states 0))
    (steps : ∀ t, Steps H d0 (states t) (states (t + 1))) : ∀ t, Reachable H d0 (states t)
  | 0 => reach
  | t + 1 => (steps t).reachable (reachable_of_steps reach steps t)

/-- The numbered history at each time, each one continuing the last. -/
noncomputable def numberedRun (inj : ChainInjective H) (start : Numbered D (states 0))
    (reach : ∀ t, Reachable H d0 (states t))
    (steps : ∀ t, Steps H d0 (states t) (states (t + 1))) : (t : Nat) → Numbered D (states t)
  | 0 => start
  | t + 1 => Classical.choose ((numberedRun inj start reach steps t).nexts inj (reach t) (steps t))

/-- **Every run of the ideal keepers from a reachable state is a `Timeline`.** The history is lifted
step by step (`Numbered.nexts`), so no adjacent `HistoryRunSteps` is assumed. -/
noncomputable def Timeline.ofRun (inj : ChainInjective H)
    (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) (reach : Reachable H d0 (states 0))
    (steps : ∀ t, Steps H d0 (states t) (states (t + 1))) : Timeline H d0 key states :=
  let start : Rooted H d0 key (states 0) := Classical.choice (Rooted.ofReachable inj keyInj reach)
  let all := reachable_of_steps reach steps
  Timeline.ofHistory (fun t => (numberedRun inj start.toNumbered all steps t).tenure)
    (fun t => (numberedRun inj start.toNumbered all steps t).sync) start.rooted
    (fun t => Classical.choose_spec
      ((numberedRun inj start.toNumbered all steps t).nexts inj (all t) (steps t)))

/-- `Timeline.ofRun` for a run from the empty database in which each adjacent pair is one keeper
step or a stutter. -/
noncomputable def Timeline.ofSteps (inj : ChainInjective H)
    (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2)
    (born : ∃ root log0, states 0 = Sys.init root log0)
    (steps : ∀ t, Step H d0 (states t) (states (t + 1)) ∨ states (t + 1) = states t) :
    Timeline H d0 key states :=
  Timeline.ofRun inj keyInj
    (by
      obtain ⟨root, log0, h⟩ := born
      rw [h]
      exact .init root log0)
    (fun t => by
      rcases steps t with step | same
      · exact .tail .refl step
      · rw [same]
        exact .refl)

open _root_.Logkeeper.Ideal.Export (ExportClaim ExportAttempt export_ideal_faithful)

private def claimImage (c : Writer.Claim) : ExportClaim := ⟨c.owner, c.epoch, c.cover⟩

private def attemptImage (segment : Nat) (a : Writer.AppendAttempt) : ExportAttempt :=
  ⟨segment, a.owner, a.epoch, a.first⟩

/-- The timeline already carries the installation and sync decisions.
Only call routing and the observed claim guard come from outside Sys.
A quiet interval cannot be inferred from a successor's base. -/
def Prefix.terminal {a : Sys Nat W R X} (x : Prefix H d0 key a)
    (inj : ChainInjective H) (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D))
    (guardAt : Nat → Option Writer.Guard) : Writer.TerminalLog :=
  let log := export_ideal_faithful inj x.rooted.syncTrace.reachable x.tenure id
  { claimed := fun c => log.claimed (claimImage c)
    opened := fun c => log.opened (claimImage c)
    effective := log.effective
    acknowledged := log.acknowledged
    fenced := fun attempt => ∃ e, route attempt.call = some e ∧ e.atPos = attempt.first ∧
      attempt.first ≤ e.lastPos ∧ (∃ t, a.installed e.segment = some t) ∧
      x.tenure.ownerOf e.segment = attempt.owner ∧ x.tenure.epochOf e.segment = attempt.epoch ∧
      log.fenced (attemptImage e.segment attempt)
    appended := fun a p => ∃ e, route a.call = some e ∧ e.atPos = a.first ∧
      p ≤ e.lastPos ∧ log.appended (attemptImage e.segment a) p
    headLin := log.headLin
    opening_is_claim := fun c => log.opening_is_claim (claimImage c)
    effective_has_opening := fun h => log.effective_has_opening h
    cover_bounds_earlier := fun c => log.cover_bounds_earlier (claimImage c)
    after_cover := fun c => log.after_cover (claimImage c)
    appended_effective := by
      rintro attempt index ⟨e, _, _, _, applied⟩
      exact log.appended_effective (attempt := attemptImage e.segment attempt) applied
    definite_fence := by
      rintro attempt ⟨e, sent, _, _, _, _, _, stopped⟩ p ⟨other, again, _, _, applied⟩
      have same := Option.some.inj (sent.symm.trans again)
      subst other
      exact log.definite_fence (attempt := attemptImage e.segment attempt) stopped p applied
    epochs_unique := fun h k => log.epochs_unique h k
    head_covers_acks := fun h => log.head_covers_acks h
    claimedGuarded := fun c guard => log.claimed (claimImage c) ∧
      (x.tenure.opener c.epoch).bind guardAt = some guard
    ended := log.ended
    quietHead := fun c => log.quietHead (claimImage c)
    guarded_claim_is_claim := fun _ _ h => h.1
    seal_exact := fun c => log.seal_exact (claimImage c)
    end_terminal := fun h => log.end_terminal h }

/-- Even equal covers cannot transfer a guard between opening installations.
Missing call evidence gives neither a positive append nor a definite refusal. -/
theorem Prefix.observation_controls {a : Sys Nat W R X} (x : Prefix H d0 key a)
    (inj : ChainInjective H) (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D))
    (guardAt : Nat → Option Writer.Guard) (c : Writer.Claim) (attempt : Writer.AppendAttempt)
    (missing : route attempt.call = none) :
    let port := x.terminal inj route guardAt
    (∀ g h, port.claimedGuarded c g → port.claimedGuarded c h → g = h) ∧
      ¬ port.fenced attempt ∧ ∀ p, ¬ port.appended attempt p := by
  refine ⟨fun _ _ g h => Option.some.inj (g.2.symm.trans h.2), ?_, ?_⟩
  · rintro ⟨_, sent, _⟩
    cases missing.symm.trans sent
  · rintro _ ⟨_, sent, _⟩
    cases missing.symm.trans sent

/-- At the opening CAS the predecessor's actual certificate, repair round
and successor digest determine the export's cover, even for an empty roll. -/
theorem Prefix.hot_cover {a b : Sys Nat W R X} (x : Prefix H d0 key b)
    (inj : ChainInjective H) (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D))
    (guardAt : Nat → Option Writer.Guard) {c : Writer.Claim} {S T : Nat}
    (step : Step H d0 a b) (before : a.head = .hot S) (fresh : a.installed T = none)
    (after : b.head = .hot T) (opens : x.tenure.opener c.epoch = some T)
    (won : (x.terminal inj route guardAt).claimed c) :
    ∃ sr, b.sealed S = some sr ∧ Cert a S sr.F c.cover ∧ Replicated a S c.cover ∧
      SameChain H d0 (b.log T) (a.log S) c.cover := by
  obtain ⟨⟨_, installed⟩, _⟩ := x.tenure.opener_installed _ _ opens
  obtain ⟨sr, g, sealed, gen, cert, rep, base, _, digest⟩ :=
    _root_.Logkeeper.Ideal.Export.hot_install_evidence step before fresh after installed
  have cut := (x.terminal inj route guardAt).seal_exact c won sr.E ⟨T, g, opens, gen, base⟩
  rw [cut]
  exact ⟨sr, sealed, cert, rep, digest⟩

/-- An actual acknowledgement bounds even the last interior operation
under a later writer. The quantified effective position can belong to
any roll of that later tenure. The bound is historical, not a read. -/
theorem Timeline.ack_before_successor (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {op : AppendOp D} {clock : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 (states i) (line.prefixAt i).tenure op
      (line.prefixAt i).sync clock fact)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option Writer.Guard)
    {owner epoch p : Nat} (older : ack.tenure < epoch)
    (next : ((line.prefixAt j).terminal inj route guardAt).effective owner epoch p) :
    op.pos ≤ fact.pos ∧ fact.pos < p ∧
      ¬ ((line.prefixAt j).terminal inj route guardAt).effective owner epoch op.pos := by
  obtain ⟨recorded, _, unique⟩ := ack.export_continuation inj (line.interval le) id
  exact ⟨ack.factCovers, Writer.Safety.one_effective_tenure
    ((line.prefixAt j).terminal inj route guardAt).toFencedLog
    (previous := (line.prefixAt i).tenure.writerKey ack.gen.writer) (next := owner)
    (oldEpoch := ack.tenure) (newEpoch := epoch) (p := fact.pos) (q := p) older recorded next,
    fun wrong => (Nat.ne_of_gt older) (unique owner epoch wrong).2⟩

/-- Clock arithmetic uses only the same authorized cell and the same
nonce-bound answers. Project a later roster back to the original installed
segment without claiming that the successor already existed there. -/
theorem Timeline.cellWitness (line : Timeline H d0 key states) {i j S ti : Nat}
    (le : i ≤ j) (installed : (states i).installed S = some ti)
    {zones : List Nat} {zoneOf : Nat → Nat}
    {answers : List _root_.Logkeeper.DurableTime.Answer} {nonce f : Nat}
    (later : _root_.Logkeeper.Composition.WitnessSelection H d0 (states j) S
      zones zoneOf answers nonce f) :
    _root_.Logkeeper.Composition.WitnessSelection H d0 (states i) S
      zones zoneOf answers nonce f ∧ (states j).installed S = some ti := by
  have authorized := later.toZoneSelectedAnswers
  exact ⟨.clusterZones ⟨ti, installed⟩ authorized.distinctZones authorized.distinctDomains
    (fun a ha => ⟨authorized.configuredZones a ha, authorized.named a ha⟩)
    authorized.enoughAnswers, (line.interval le).steps.keeps_installed installed⟩

/-- Installed repair is sufficient. No writer fact, original quorum or
online clock is reconstructed. The wipe budget starts at the repair round.
The second case, `CheckpointCovers`, promises no stored image. -/
theorem Timeline.repaired (line : Timeline H d0 key states) (inj : ChainInjective H)
    {i j S p : Nat} (le : i ≤ j) {«seal» : SealRec Nat}
    (sealedAt : (states i).sealed S = some «seal»)
    (positive : 0 < p) (inside : p ≤ seal.E) :
    (states j).sealed S = some «seal» ∧ history (states j) p = (states i).log S p ∧
    ∃ (g : Genesis Nat W) (b r : Sys Nat W R X),
      (states i).gen S = some g ∧ Steps H d0 b r ∧ Steps H d0 r (states i) ∧ r.now = seal.time ∧
      (((states j).erased S = false →
        ¬ Quorum g.members (fun k => (states j).gone k S && !b.gone k S)) →
        _root_.Logkeeper.Ideal.Export.OpenableReadable (states j) S p ∨
          CheckpointCovers H d0 (states j) p) := by
  have reached := (line.prefixAt i).rooted.syncTrace.reachable
  have run := line.interval le
  obtain ⟨kept, same⟩ := run.installed_prefix inj reached sealedAt positive inside
  obtain ⟨g, b, r, gen, round, path, time, routes⟩ :=
    _root_.Logkeeper.Ideal.Export.sealed_prefix_openable_or_erased inj reached sealedAt
  refine ⟨kept, same, g, b, r, gen, round, path, time, ?_⟩
  intro few
  rcases routes _ run.steps with ⟨live, read⟩ | ⟨_, _, _, u, cp, hu, path', _, verified, cover, agree, _⟩
  · exact .inl (read (few live) p inside).1
  · have le' := Nat.le_trans inside cover
    exact .inr ⟨u, hu, path', cp, verified, le', agree.mono le'⟩

/-- The ideal system numbers committed records from one. -/
def view (s : Sys K W R X) (through floor : Nat) (retained : floor ≤ through) : View R :=
  ⟨List.ofFn (fun i : Fin through => history s (i.val + 1)), floor, by simpa⟩

@[simp] theorem view_head (through floor : Nat) (retained : floor ≤ through) :
    (view s through floor retained).head = through := by
  simp [view, View.head]

theorem view_grows {first last firstFloor lastFloor : Nat}
    (firstRetained : firstFloor ≤ first) (lastRetained : lastFloor ≤ last)
    (cuts : first ≤ last) (floors : firstFloor ≤ lastFloor) :
    (view s first firstFloor firstRetained).Grows (view s last lastFloor lastRetained) := by
  refine ⟨List.prefix_iff_getElem.mpr ⟨by simpa [view] using cuts, ?_⟩, floors⟩
  intro i hi
  simp [view]

/-- Successful reads observed in real-time order, with the log's retained floor at each read. -/
structure Reads (s : Sys K W R X) (last : Nat) where
  id : Fin (last + 1) → Nat
  invoked : Fin (last + 1) → Nat
  returned : Fin (last + 1) → Nat
  cut : Fin (last + 1) → Nat
  floor : Fin (last + 1) → Nat
  starts : ∀ i, s.inv (id i) = some (invoked i)
  answers : ∀ i, s.ans (id i) = some (cut i, returned i)
  ordered : ∀ {i j}, i < j → returned i < invoked j
  retained : ∀ i, floor i ≤ cut i
  floorMonotone : ∀ {i j}, i ≤ j → floor i ≤ floor j

private def observation (last i : Nat) : Fin (last + 1) :=
  ⟨min last i, Nat.lt_succ_of_le (Nat.min_le_left _ _)⟩

/-- After the final observation, the port keeps its final view. -/
def port [DecidableEq K] (injective : ChainInjective H) (reachable : Reachable H d0 s)
    {last : Nat} (reads : Reads s last) : Port R where
  view := fun i =>
    let seen := observation last i
    view s (reads.cut seen) (reads.floor seen) (reads.retained seen)
  grows := by
    intro i j ordered
    let first := observation last i
    let next := observation last j
    have order : first ≤ next := by
      change min last i ≤ min last j
      omega
    refine view_grows _ _ ?_ (reads.floorMonotone order)
    change reads.cut first ≤ reads.cut next
    rcases Nat.eq_or_lt_of_le (show first.val ≤ next.val from order) with equal | before
    · exact Nat.le_of_eq (congrArg reads.cut (Fin.ext equal))
    · exact t2iii_fresh_reads_monotone injective reachable
        (reads.answers first) (reads.answers next) (reads.starts next) (reads.ordered before)

def AckedBefore (s : Sys K W R X) (invoked position : Nat) : Prop :=
  ∃ segment atTime, AckedAt s segment position atTime ∧ atTime < invoked

def linearizableHead [DecidableEq K] (injective : ChainInjective H) (reachable : Reachable H d0 s)
    {read cut invoked returned floor : Nat} (started : s.inv read = some invoked)
    (answered : s.ans read = some (cut, returned)) (retained : floor ≤ cut) :
    RTDB.Log.Head R (AckedBefore s invoked) where
  view := view s cut floor retained
  covers := by
    rintro position ⟨segment, atTime, acked, before⟩
    rw [view_head]
    exact t2i_fresh_read_covers_acks injective reachable answered started acked before

/-- A page response carries a proof walk for every returned position up to its checkpoint.
The bytes come from outside the run, so each proof says that the reader hashed its own walk.
`kept` says that the run hashed the chain of the history below the checkpoint. `H-inj` compares
no other inputs. -/
structure VerifiedPage (H : ChainHash D R) (d0 : D) (s : Sys K W R X) where
  checkpoint : Checkpoint D R
  verified : checkpoint.Verified H d0 s
  after : Nat
  records : List R
  available : after + records.length ≤ checkpoint.through
  proofAt : ∀ (i : Nat) (inRange : i < records.length),
    ∃ (previous : D) (extension : Nat → R),
      (H.hashed previous records[i] ∧ Walked H (H previous records[i]) extension (after + i + 1)
        (checkpoint.through - (after + i + 1))) ∧
      extend H (H previous records[i]) extension (after + i + 1)
        (checkpoint.through - (after + i + 1)) = checkpoint.chain
  kept : Hashed H d0 (history s) checkpoint.through

def VerifiedPage.view (response : VerifiedPage H d0 s) (floor : Nat)
    (retained : floor ≤ response.after) : View R :=
  Logkeeper.view s response.checkpoint.through floor
    (Nat.le_trans retained (Nat.le_trans (Nat.le_add_right _ _) response.available))

def VerifiedPage.page (response : VerifiedPage H d0 s) {floor : Nat}
    (retained : floor ≤ response.after) : Page (response.view floor retained) where
  after := response.after
  through := response.after + response.records.length
  retained := retained
  ordered := Nat.le_add_right _ _
  available := by simpa [VerifiedPage.view] using response.available

theorem page_record_committed [DecidableEq K]
    (injective : ChainInjective H) (reachable : Reachable H d0 s)
    (response : VerifiedPage H d0 s) (i : Nat) (inRange : i < response.records.length) :
    history s (response.after + i + 1) = response.records[i] ∧
      (response.after + i + 1 ≤ s.frontier ∨
        ∃ segment, s.head = .hot segment ∧ Committed s segment (response.after + i + 1)) := by
  obtain ⟨previous, extension, walked, walk⟩ := response.proofAt i inRange
  have available := response.available
  exact p1_proof_walk_sound injective reachable response.verified (by omega) (by omega)
    previous response.records[i] extension walk walked response.kept

/-- Reconstruct the individual proof walks from a certified interval.
This is a logical witness. Fetching the interval still needs a source
that retains and serves its bytes. `kept` says that the run hashed this history. -/
def VerifiedPage.ofHistory [DecidableEq K]
    (inj : ChainInjective H) (reach : Reachable H d0 s)
    {cp : Checkpoint D R} (verified : cp.Verified H d0 s)
    {after : Nat} {records : List R} (available : after + records.length ≤ cp.through)
    (matchesLog : ∀ i (hi : i < records.length), history s (after + i + 1) = records[i])
    (kept : Hashed H d0 (history s) cp.through) : VerifiedPage H d0 s where
  checkpoint := cp
  verified := verified
  after := after
  records := records
  available := available
  proofAt := by
    intro i hi
    refine ⟨chainTo H d0 (history s) (after + i), history s, ?_, ?_⟩
    · rw [← matchesLog i hi]
      exact ⟨kept (after + i) (by omega), kept.after (after + i + 1)⟩
    rw [← matchesLog i hi]
    have walk := chainTo_eq_extend H d0 (history s) (after + i + 1)
      (cp.through - (after + i + 1))
    rw [Nat.add_sub_of_le (by omega : after + i + 1 ≤ cp.through)] at walk
    exact walk.symm.trans ((reachable_inv inj reach).verified_history verified).1
  kept := kept

/-- A fixed checkpoint admits a page exactly for an in-range slice
of the committed history whose chain the run hashed. This includes empty and short pages. -/
theorem VerifiedPage.exists_iff [DecidableEq K]
    (inj : ChainInjective H) (reach : Reachable H d0 s)
    (cp : Checkpoint D R) (after : Nat) (records : List R) :
    (∃ p : VerifiedPage H d0 s, p.checkpoint = cp ∧ p.after = after ∧ p.records = records) ↔
      cp.Verified H d0 s ∧ after + records.length ≤ cp.through ∧
        (∀ i (hi : i < records.length), history s (after + i + 1) = records[i]) ∧
        Hashed H d0 (history s) cp.through := by
  constructor
  · rintro ⟨p, rfl, rfl, rfl⟩
    exact ⟨p.verified, p.available, fun i hi => (page_record_committed inj reach p i hi).1, p.kept⟩
  · rintro ⟨verified, available, matchesLog, kept⟩
    exact ⟨.ofHistory inj reach verified available matchesLog kept, rfl, rfl, rfl⟩

/-- The checkpoint and two offsets determine the entire authenticated
page, including which bytes are returned, on a fixed reachable history. -/
theorem VerifiedPage.eq_iff [DecidableEq K]
    (inj : ChainInjective H) (reach : Reachable H d0 s) (p q : VerifiedPage H d0 s) :
    p = q ↔ p.checkpoint = q.checkpoint ∧ p.after = q.after ∧
      p.records.length = q.records.length := by
  refine ⟨by rintro rfl; exact ⟨rfl, rfl, rfl⟩, ?_⟩
  rintro ⟨cert, start, size⟩
  have same : p.records = q.records := by
    apply List.ext_getElem size
    intro i hi hj
    rw [← (page_record_committed inj reach p i hi).1,
      ← (page_record_committed inj reach q i hj).1, start]
  cases p
  cases q
  simp only at cert start same
  cases cert
  cases start
  cases same
  rfl

/-- The checkpoint bounds the proof walk. Only the returned extent
locates a record, even when the checkpoint covers a longer prefix. -/
theorem VerifiedPage.record_iff [DecidableEq K] (page : VerifiedPage H d0 s)
    (inj : ChainInjective H) (reach : Reachable H d0 s) {p : Nat} {r : R}
    (same : history s p = r) :
    (r, p) ∈ page.records.zipIdx (page.after + 1) ↔
      page.after < p ∧ p ≤ page.after + page.records.length := by
  constructor
  · intro member
    have lo := (List.mem_zipIdx_iff_le_and_getElem?_sub.mp member).1
    have hi := List.snd_lt_of_mem_zipIdx member
    exact ⟨lo, by omega⟩
  · rintro ⟨lo, hi⟩
    let k := p - (page.after + 1)
    have inside : k < page.records.length := by dsimp [k]; omega
    have slot : page.after + k + 1 = p := by dsimp [k]; omega
    have read := (page_record_committed inj reach page k inside).1
    rw [slot] at read
    exact List.mem_zipIdx_iff_le_and_getElem?_sub.mpr
      ⟨lo, (List.getElem?_eq_getElem inside).trans (congrArg some (read.symm.trans same))⟩

/-- The original writer may have disappeared before delivering any reply.
An actual successor installation and original keeper responses suffice for
replay at the derived offset. Every retry retains the same seal and exact
first successor genesis. Without packet readback recovery still waits. -/
theorem Timeline.campaign_page (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j S T r first last : Nat} (later : i ≤ j)
    {source : Sys Nat W R X} (prior : Prefix H d0 key source)
    (install : HistoryStep H d0 source prior.tenure prior.sync
      (states i) (line.prefixAt i).tenure (line.prefixAt i).sync)
    (before : source.head = .hot S) (fresh : source.installed T = none)
    (after : (states i).head = .hot T)
    {g : Genesis Nat W} (gen : source.gen S = some g)
    (base : g.base ≤ first) (span : first ≤ last)
    (votes : Quorum g.members (fun k =>
      _root_.Logkeeper.QuorumDurability.originalThrough S last (source.resp r k))) :
    ∃ (sr : SealRec Nat) (next : Genesis Nat W), (states i).sealed S = some sr ∧ (states i).gen T = some next ∧
      next.base = sr.E + 1 ∧ last ≤ sr.E ∧
      (∀ k, i ≤ k → (states k).sealed S = some sr ∧ (states k).gen T = some next) ∧
      Settle.releases sr.E (first, last, Settle.readVerdict none, none) = false ∧
      (∀ own, _root_.Logkeeper.Settlement.Append.settle
        (.installed (.read sr.E first last own)) = .admitted ↔ own = true) ∧
      ∀ page : VerifiedPage H d0 (states j), ∀ p, first ≤ p → p ≤ last →
        page.after < p → p ≤ page.after + page.records.length →
        ∃ h : p - page.after - 1 < page.records.length,
          page.records[p - page.after - 1]'h = source.log S p := by
  obtain ⟨sr, next, sealed, named, _, _, start, covered, kept, _, settles⟩ :=
    _root_.Logkeeper.QuorumDurability.campaign inj prior.rooted
      install (line.interval later) before fresh after gen base span votes
  refine ⟨sr, next, sealed, named, start, covered, ?_, rfl, settles, ?_⟩
  · intro k retry
    have path := (line.interval retry).steps
    exact ⟨_root_.Logkeeper.Ideal.Export.steps_keeps_seal inj
      (line.prefixAt i).rooted.syncTrace.reachable path sealed, path.keeps_genesis named⟩
  intro page p lo hi startPage endPage
  have inside : p - page.after - 1 < page.records.length := by omega
  have read := (page_record_committed inj (line.prefixAt j).rooted.syncTrace.reachable
    page (p - page.after - 1) inside).1
  rw [show page.after + (p - page.after - 1) + 1 = p by omega] at read
  exact ⟨inside, read.symm.trans (kept p lo hi).1⟩

/-- For an effective slot recover its actual segment and original bytes.
The page offset is derived, never supplied. A declared loss can instead
truncate this slot, in which case the later port cannot report End. -/
theorem Timeline.effective_survives_to_replay_page (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option Writer.Guard)
    {owner epoch p : Nat}
    (effective : ((line.prefixAt i).terminal inj route guardAt).effective owner epoch p) :
    ∃ S, (line.prefixAt i).tenure.ownerOf S = owner ∧
      (line.prefixAt i).tenure.epochOf S = epoch ∧
      ((history (states j) p = (states i).log S p ∧
        ∀ page : VerifiedPage H d0 (states j), page.after < p →
          p ≤ page.after + page.records.length →
          ((states i).log S p, p) ∈ page.records.zipIdx (page.after + 1)) ∨
       ∃ L, (states j).lost S = some L ∧ L.through < p ∧
         (states j).frontier = L.through ∧
         ∀ z, ¬ ((line.prefixAt j).terminal inj route guardAt).ended z) := by
  obtain ⟨S, _, _, installed, own, ep, gen, base, committed⟩ := effective
  refine ⟨S, own, ep, ?_⟩
  have reached := (line.prefixAt i).rooted.syncTrace.reachable
  have pos := Nat.le_trans (_root_.Logkeeper.Ideal.Export.gen_base_pos reached gen) base
  rcases replacement_outcome inj reached installed committed pos (line.interval le).steps with
      ⟨same, _⟩ | ⟨L, lost, above, _, frontier⟩
  · refine Or.inl ⟨same, ?_⟩
    intro page lo hi
    exact (page.record_iff inj (line.prefixAt j).rooted.syncTrace.reachable same).mpr ⟨lo, hi⟩
  · refine Or.inr ⟨L, lost, above, frontier, ?_⟩
    intro z ended
    have kept : (states j).lost S = none := ended.1.2 S
    rw [lost] at kept
    contradiction

theorem page_records [DecidableEq K]
    (injective : ChainInjective H) (reachable : Reachable H d0 s)
    (response : VerifiedPage H d0 s) {floor : Nat} (retained : floor ≤ response.after) :
    (response.page retained).records = response.records := by
  refine List.ext_getElem (by simp [page_length, VerifiedPage.page]) ?_
  intro i leftBound rightBound
  simpa [Page.records, VerifiedPage.page, VerifiedPage.view, view] using
    (page_record_committed injective reachable response i rightBound).1

private theorem committed_prefix {state : Sys Nat W R X} {seg p last : Nat}
    (endCommit : Committed state seg last) (covered : p ≤ last) :
    Committed state seg p := by
  obtain ⟨gen, present, votes, quorum, accepted⟩ := endCommit
  exact ⟨gen, present, votes, quorum, fun k member vote =>
    Nat.le_trans covered (accepted k member vote)⟩

section Journal

variable {a b : Sys Nat W R X}

/-- A seal can install more than the writer learned.
On the hot segment count append admissions only, excluding repair copies. -/
def journalCovered (a : Sys Nat W R X) (p : Nat) : Prop :=
  p ≤ a.frontier ∨ ∃ S, a.head = .hot S ∧ Committed a S p

private theorem greatestCovered (a : Sys Nat W R X) (limit : Nat) :
    ∃ n, journalCovered a n ∧ n ≤ limit ∧ ∀ p, journalCovered a p → p ≤ limit → p ≤ n := by
  induction limit with
  | zero => exact ⟨0, .inl (Nat.zero_le _), Nat.le_refl _, fun _ _ h => h⟩
  | succ limit ih =>
    by_cases h : journalCovered a (limit + 1)
    · exact ⟨_, h, Nat.le_refl _, fun _ _ hp => hp⟩
    obtain ⟨n, hn, bound, greatest⟩ := ih
    refine ⟨n, hn, Nat.le_succ_of_le bound, fun p hp le => greatest p hp ?_⟩
    have ne : p ≠ limit + 1 := fun eq => h (eq ▸ hp)
    omega

private def limitAt (a : Sys Nat W R X) : Nat :=
  match a.head with
  | .hot S => max a.frontier (a.wlen S)
  | _ => a.frontier

/-- Logical history only. Floor zero grants no permission to fetch trimmed bytes. -/
noncomputable def journal (a : Sys Nat W R X) : View R :=
  view a (Classical.choose (greatestCovered a (limitAt a))) 0 (Nat.zero_le _)

theorem journal_head_iff (inv : Inv a) (p : Nat) :
    p ≤ (journal a).head ↔ p ≤ a.frontier ∨ ∃ S, a.head = .hot S ∧ Committed a S p := by
  unfold journal
  rw [view_head]
  obtain ⟨tip, _, greatest⟩ := Classical.choose_spec (greatestCovered a (limitAt a))
  constructor
  · intro le
    rcases tip with below | ⟨S, hot, effective⟩
    · exact .inl (Nat.le_trans le below)
    · exact .inr ⟨S, hot, committed_prefix effective le⟩
  · intro hp
    apply greatest p hp
    unfold limitAt
    rcases hp with below | ⟨S, hot, effective⟩
    · cases a.head with
      | hot S => exact Nat.le_trans below (Nat.le_max_left _ _)
      | cold | done => exact below
    · rw [hot]
      exact Nat.le_trans (inv.effective_written effective) (Nat.le_max_right _ _)

private theorem view_through {x y floor : Nat} (same : x = y) (left : floor ≤ x) (right : floor ≤ y) :
    view a x floor left = view a y floor right := by
  subst same
  rfl

/-- The journal is the computable `view` at any head that covers exactly the journal's positions:
a concrete run names its head once (`covers`), and every slot is then `history a (i + 1)` by
evaluation of `List.ofFn`, with no `Classical.choose` left to unfold. -/
theorem journal_eq_view (inv : Inv a) {n : Nat} (covers : ∀ p, p ≤ n ↔ journalCovered a p) :
    journal a = view a n 0 (Nat.zero_le n) := by
  have head : (journal a).head = n := Nat.le_antisymm
    ((covers _).mpr ((journal_head_iff inv _).mp (Nat.le_refl _)))
    ((journal_head_iff inv _).mpr ((covers n).mp (Nat.le_refl n)))
  unfold journal at head ⊢
  rw [view_head] at head
  exact view_through head _ _

theorem journal_loss (inv : Inv a) {S : Nat} {loss}
    (lost : a.lost S = some loss) : (journal a).head = loss.through := by
  obtain ⟨done, _, _, _, _, cut, _⟩ := inv.lost_ok _ _ lost
  apply Nat.le_antisymm
  · rcases (journal_head_iff inv _).mp (Nat.le_refl (journal a).head) with h | ⟨_, hot, _⟩
    · exact Nat.le_trans h (Nat.le_of_eq cut)
    · rw [done] at hot
      contradiction
  · exact (journal_head_iff inv _).mpr (.inl (Nat.le_of_eq cut.symm))

/-- A database born `Cold{empty}` has an empty journal: nothing is installed through position
zero and no segment is hot. -/
theorem journal_init_empty (root : Nat → R) (log0 : Nat → Nat → R) :
    (journal (Sys.init (K := Nat) (W := W) (X := X) root log0)).history = [] := by
  have inv := inv_init (K := Nat) (W := W) (X := X) root log0
  rcases (journal_head_iff inv _).mp (Nat.le_refl _) with below | ⟨_, hot, _⟩
  · exact List.eq_nil_of_length_eq_zero (Nat.le_zero.mp below)
  · simp [Sys.init] at hot

/-- Slot `i` of the journal holds the installed history at position `i + 1`. -/
theorem journal_getElem?_some {i : Nat} {r : R} (present : (journal a).history[i]? = some r) :
    history a (i + 1) = r := by
  simp only [journal, view, List.getElem?_ofFn] at present
  split at present
  · exact Option.some.inj present
  · cases present

/-- Every position from one through the journal head is a slot of the journal. -/
theorem journal_slot {p : Nat} (pos : 0 < p) (within : p ≤ (journal a).head) :
    (journal a).history[p - 1]? = some (history a p) := by
  have inside : p - 1 < (journal a).history.length := by
    simp only [View.head] at within
    omega
  obtain ⟨r, found⟩ : ∃ r, (journal a).history[p - 1]? = some r :=
    ⟨_, List.getElem?_eq_getElem inside⟩
  rw [found, ← journal_getElem?_some found, Nat.sub_add_cancel pos]

theorem journal_committed (inj : ChainInjective H) (reach : Reachable H d0 a)
    {S p t : Nat} (installed : a.installed S = some t) (effective : Committed a S p) :
    p ≤ (journal a).head ∨
      ∃ loss, a.lost S = some loss ∧ (journal a).head = loss.through ∧ loss.through < p := by
  have inv := reachable_inv inj reach
  rcases inv.current_or_sealed installed with hot | ⟨_, sealedAt⟩ | ⟨loss, lost⟩
  · exact .inl ((journal_head_iff inv p).mpr (.inr ⟨_, hot, effective⟩))
  · exact .inl ((journal_head_iff inv p).mpr (.inl
      (Nat.le_trans (inv.committed_le_E sealedAt effective) (inv.history_agree sealedAt).2)))
  · have cut := journal_loss inv lost
    by_cases kept : p ≤ loss.through
    · exact .inl (Nat.le_trans kept (Nat.le_of_eq cut.symm))
    · exact .inr ⟨_, lost, cut, Nat.lt_of_not_ge kept⟩

theorem journal_ack (inj : ChainInjective H) (reach : Reachable H d0 a)
    {S p t : Nat} (ack : AckedAt a S p t) :
    p ≤ (journal a).head ∨
      ∃ loss, a.lost S = some loss ∧ (journal a).head = loss.through ∧ loss.through < p := by
  obtain ⟨f, member, _, rfl, rfl, _⟩ := ack
  have inv := reachable_inv inj reach
  obtain ⟨_, _, _, installed, _⟩ := inv.facts_ok f member
  exact journal_committed inj reach installed (inv.fact_committed member)

private theorem frontier_interval (inj : ChainInjective H) (reach : Reachable H d0 a)
    (run : Steps H d0 a b) :
    a.frontier ≤ b.frontier ∧ Agree (history a) (history b) a.frontier := by
  have inv := reachable_inv inj reach
  rcases inv.frontier_src with empty | ⟨S, sr, sealedAt, cut, _⟩ | done
  · rw [empty]
    exact ⟨Nat.zero_le _, fun _ pos le => False.elim (by omega)⟩
  · obtain ⟨kept, _, same⟩ := sealed_prefix_is_history inj reach sealedAt run
    rw [← cut]
    exact ⟨((reachable_inv inj (run.reachable reach)).history_agree kept).2,
      (inv.history_agree sealedAt).1.trans same.symm⟩
  · have fixed : b.head = .done ∧ b.frontier = a.frontier ∧ b.hist = a.hist := by
      induction run with
      | refl => exact ⟨done, rfl, rfl⟩
      | tail _ step ih =>
        obtain ⟨last, _, cut, same, _⟩ := done_has_no_successor_step step ih.1
        exact ⟨last, cut.trans ih.2.1, same.trans ih.2.2⟩
    unfold history
    rw [fixed.1, done, fixed.2.1, fixed.2.2]
    exact ⟨Nat.le_refl _, Agree.refl _ _⟩

private theorem journal_prefix (le : (journal a).head ≤ (journal b).head)
    (same : Agree (history a) (history b) (journal a).head) :
    (journal a).history <+: (journal b).history := by
  refine List.prefix_iff_getElem.mpr ⟨le, ?_⟩
  intro i hi
  have eq := same (i + 1) (Nat.succ_pos _) hi
  simpa [journal, view] using eq

/-- An interval may contain no writer return, arbitrarily many retries, or a terminal cut. -/
theorem journal_interval (inj : ChainInjective H) (reach : Reachable H d0 a)
    (run : Steps H d0 a b) :
    (journal a).Grows (journal b) ∨
      ∃ S loss, b.lost S = some loss ∧ (journal b).head = loss.through ∧
        (journal b).history <+: (journal a).history ∧ loss.through < (journal a).head := by
  have inv := reachable_inv inj reach
  have later := run.reachable reach
  have last := reachable_inv inj later
  rcases (journal_head_iff inv _).mp (Nat.le_refl (journal a).head) with below | ⟨S, hot, eff⟩
  · obtain ⟨bound, same⟩ := frontier_interval inj reach run
    exact .inl ⟨journal_prefix ((journal_head_iff last _).mpr (.inl (Nat.le_trans below bound)))
      (same.mono below), Nat.le_refl _⟩
  have ok := inv.head_ok
  unfold HeadOk at ok
  rw [hot] at ok
  obtain ⟨t, installed⟩ := ok.1
  have kept := run.keeps_installed installed
  have effective := run.keeps_commit inj reach eff
  obtain ⟨g, gen⟩ := inv.inst_gen S t installed
  have same : Agree (history a) (b.log S) (journal a).head := by
    unfold history
    rw [hot]
    intro p _ hp
    exact (run.keeps_written gen (Nat.le_trans hp (inv.effective_written eff))).1.symm
  rcases last.current_or_sealed kept with current | ⟨sr, sealedAt⟩ | ⟨loss, lost⟩
  · have bound := (journal_head_iff last _).mpr (.inr ⟨S, current, effective⟩)
    refine .inl ⟨journal_prefix bound ?_, Nat.le_refl _⟩
    unfold history
    rw [current]
    exact same
  · have bound := last.committed_le_E sealedAt effective
    obtain ⟨agree, through⟩ := last.history_agree sealedAt
    exact .inl ⟨journal_prefix ((journal_head_iff last _).mpr (.inl (Nat.le_trans bound through)))
      (same.trans (agree.symm.mono bound)), Nat.le_refl _⟩
  · obtain ⟨done, _, _, _, _, _, agree, _⟩ := last.lost_ok S loss lost
    have cut := journal_loss last lost
    have records : Agree (b.log S) (history b) loss.through := by
      unfold history
      rw [done]
      exact agree
    by_cases within : (journal a).head ≤ loss.through
    · exact .inl ⟨journal_prefix (Nat.le_trans within (Nat.le_of_eq cut.symm))
        (same.trans (records.mono within)), Nat.le_refl _⟩
    · have short : loss.through < (journal a).head := Nat.lt_of_not_ge within
      refine .inr ⟨S, loss, lost, cut,
        journal_prefix (Nat.le_trans (Nat.le_of_eq cut) (Nat.le_of_lt short)) ?_, short⟩
      rw [cut]
      exact ((same.mono (Nat.le_of_lt short)).trans records).symm

theorem Timeline.journal_step (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j) :
    (journal (states i)).Grows (journal (states j)) ∨
      ∃ S loss, (states j).lost S = some loss ∧ (journal (states j)).head = loss.through ∧
        (journal (states j)).history <+: (journal (states i)).history ∧
          loss.through < (journal (states i)).head :=
  journal_interval inj (line.prefixAt i).rooted.syncTrace.reachable (line.interval le).steps

/-- Test the next slot against the installed roster itself.
A growing writer buffer, duplicate replies or an increased repair watermark
without append admissions cannot satisfy the second alternative. -/
theorem Timeline.journal_advance_iff (line : Timeline H d0 key states)
    (inj : ChainInjective H) (i : Nat) :
    (journal (states i)).head < (journal (states (i+1))).head ↔
      (journal (states i)).head < (states (i+1)).frontier ∨
      ∃ S g, (states (i+1)).head = .hot S ∧ (states (i+1)).gen S = some g ∧
        Quorum g.members (fun k => decide ((journal (states i)).head < (states (i+1)).aacc k S)) := by
  have inv := reachable_inv inj (line.prefixAt (i+1)).rooted.syncTrace.reachable
  have next := journal_head_iff inv ((journal (states i)).head + 1)
  constructor
  · intro advance
    rcases next.mp advance with installed | ⟨S, hot, g, gen, A, votes, accepted⟩
    · exact .inl installed
    · exact .inr ⟨S, g, hot, gen, votes.mono fun k member yes =>
        decide_eq_true (show (journal (states i)).head < (states (i+1)).aacc k S from
          accepted k member yes)⟩
  · rintro (installed | ⟨S, g, hot, gen, votes⟩)
    · exact next.mpr (.inl installed)
    · exact next.mpr (.inr ⟨S, hot, g, gen, _, votes, fun _ _ yes => of_decide_eq_true yes⟩)

/-- The first uncovered position distinguishes growth from a retry that leaves
the logical journal unchanged. A terminal loss can instead remove the old tip. -/
theorem journal_stutter_iff (inj : ChainInjective H) (reach : Reachable H d0 a)
    (run : Steps H d0 a b) :
    (journal a).history = (journal b).history ↔
      journalCovered b (journal a).head ∧ ¬ journalCovered b ((journal a).head + 1) := by
  have inv := reachable_inv inj (run.reachable reach)
  unfold journalCovered
  rw [← journal_head_iff inv, ← journal_head_iff inv]
  constructor
  · intro same
    have eq : (journal a).head = (journal b).head := congrArg List.length same
    omega
  · rintro ⟨le, noNext⟩
    rcases journal_interval inj reach run with ⟨⟨suffix, same⟩, _⟩ | ⟨_, _, _, cut, _, short⟩
    · have length := congrArg List.length same
      rw [List.length_append] at length
      unfold View.head at le noNext
      have empty : suffix.length = 0 := by omega
      simpa [List.eq_nil_of_length_eq_zero empty] using same
    · omega

/-- Even when delivery failed, the writer fact fixes a lower bound through
any later retry, with the precise exception of a cut on that segment. -/
theorem Timeline.journal_retry (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j) {S p t : Nat}
    (ack : AckedAt (states i) S p t) :
    p ≤ (journal (states j)).head ∨
      ∃ loss, (states j).lost S = some loss ∧ (journal (states j)).head = loss.through ∧
        loss.through < p := by
  obtain ⟨f, member, _, rfl, rfl, _⟩ := ack
  have reach := (line.prefixAt i).rooted.syncTrace.reachable
  have inv := reachable_inv inj reach
  obtain ⟨_, _, _, installed, _⟩ := inv.facts_ok f member
  have run := (line.interval le).steps
  exact journal_committed inj (run.reachable reach) (run.keeps_installed installed)
    (run.keeps_commit inj reach (inv.fact_committed member))

end Journal

/-- The authenticated page selects the same slots in the logical journal.
The physical retention condition stays with the request. -/
theorem Timeline.journal_page (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i : Nat} (response : VerifiedPage H d0 (states i)) :
    response.checkpoint.through ≤ (journal (states i)).head ∧
      ((journal (states i)).history.drop response.after).take response.records.length =
        response.records := by
  have reach := (line.prefixAt i).rooted.syncTrace.reachable
  have inv := reachable_inv inj reach
  have bound := (journal_head_iff inv _).mpr (inv.verified_history response.verified).2
  have growth : (response.view 0 (Nat.zero_le _)).Grows (journal (states i)) := by
    unfold journal at bound ⊢
    rw [view_head] at bound
    exact view_grows _ _ bound (Nat.le_refl _)
  have stable := (page_stable growth (response.page (Nat.zero_le _))).trans
    (page_records inj reach response (Nat.zero_le _))
  exact ⟨bound, by simpa [VerifiedPage.page] using stable⟩

/-- A single writer fact at the end of a group covers interior records of
that segment. Each member that accepted the end accepted those positions
too. The lower bound excludes positions belonging to an earlier segment.
`seen` is what the comparison of `sent` with the log rests on: they are the same
records, or the run hashed both chains. -/
theorem acknowledged_range_survives
    (injective : ChainInjective H) {before later : Sys Nat W R X}
    {tenure : WriterFaithfulTenure before} {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : chainTo H d0 sent op.pos = op.chainDigest)
    (seen : Compared H d0 sent (before.log op.seg) op.pos)
    (run : Steps H d0 before later) (unlost : later.lost op.seg = none)
    {p : Nat} (localSlot : ack.gen.base ≤ p) (covered : p ≤ op.pos) :
    history later p = sent p := by
  obtain ⟨_, installed⟩ := ack.installed injective
  have committed := committed_prefix (ack.committed injective) covered
  have positive : 0 < p := Nat.le_trans
    (_root_.Logkeeper.Ideal.Export.gen_base_pos ack.trace.reachable ack.hasGen) localSlot
  have kept := effective_is_history injective ack.trace.reachable installed committed positive run unlost
  exact kept.trans (ack.content_unique injective digest seen p positive covered).symm

/-- Locate the evidence for an interior record without assuming a page was
returned. A live segment needs a surviving untrimmed member and its key.
Trim or key erasure can leave a verified checkpoint at an earlier cut.
After erasure no bound on member wipes is required.
`CheckpointCovers` holds of every sealed segment, because the model builds the
checkpoint from the log. So that case names no stored image. For the image
see `System.StandingImage.a_key_goes_on_an_image_that_stands`. -/
theorem acknowledged_range_readable
    (injective : ChainInjective H) {before later : Sys Nat W R X}
    {tenure : WriterFaithfulTenure before} {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : chainTo H d0 sent op.pos = op.chainDigest)
    (seen : Compared H d0 sent (before.log op.seg) op.pos)
    (run : Steps H d0 before later) (unlost : later.lost op.seg = none)
    (few : later.erased op.seg = false → ¬ Quorum ack.gen.members (fun k => later.gone k op.seg))
    {p : Nat} (localSlot : ack.gen.base ≤ p) (covered : p ≤ op.pos) :
    history later p = sent p ∧
      ((SegmentOpenable later op.seg p ∧
        _root_.Logkeeper.Ideal.Export.OpenableReadable later op.seg p) ∨
        CheckpointCovers H d0 later p) := by
  refine ⟨acknowledged_range_survives injective ack digest seen run unlost localSlot covered, ?_⟩
  have reached := run.reachable ack.trace.reachable
  have inv := reachable_inv injective reached
  have committed := run.keeps_commit injective ack.trace.reachable
    (committed_prefix (ack.committed injective) covered)
  have readable : SuccessorReadable H d0 later op.seg p := by
    cases erased : later.erased op.seg with
    | true =>
      obtain ⟨sr, «seal»⟩ := (reachable_kinv reached).erased_sealed op.seg erased
      exact Or.inr ((reachable_historyInv injective reached).erased_covered op.seg sr p
        erased «seal» (inv.committed_le_E «seal» committed))
    | false =>
      obtain ⟨_, installed⟩ := ack.installed injective
      have present := run.keeps_genesis ack.hasGen
      rcases inv.current_or_sealed (run.keeps_installed installed) with hot | ⟨sr, «seal»⟩ | ⟨_, lost⟩
      · exact hot_committed_successor_readable injective reached hot present localSlot
          committed (few erased)
      · obtain ⟨gen, _, _, named, _, _, _, read⟩ :=
          sealed_prefix_successor_readable injective reached «seal»
        have same : gen = ack.gen := Option.some.inj (named.symm.trans present)
        subst gen
        refine read later .refl ?_ p localSlot (inv.committed_le_E «seal» committed)
        intro wiped
        apply few erased
        refine wiped.mono fun _ _ vote => ?_
        simp only [Bool.and_eq_true] at vote
        exact vote.1
      · rw [unlost] at lost
        contradiction
  rcases readable with direct | checkpoint
  · exact Or.inl ⟨direct, _root_.Logkeeper.Ideal.Export.segment_openable_opens_records reached direct⟩
  · exact Or.inr checkpoint

/-- A retained successor page can overlap only part of the acknowledged group.
The offset is relative to that page, even after the writer changes. -/
theorem acknowledged_range_on_successor_page
    (injective : ChainInjective H) {before later : Sys Nat W R X}
    {tenure : WriterFaithfulTenure before} {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : chainTo H d0 sent op.pos = op.chainDigest)
    (seen : Compared H d0 sent (before.log op.seg) op.pos)
    (run : Steps H d0 before later) (unlost : later.lost op.seg = none)
    (response : VerifiedPage H d0 later) {floor : Nat} (retained : floor ≤ response.after)
    (i : Nat) (inside : i < response.records.length)
    (localSlot : ack.gen.base ≤ response.after + i + 1)
    (covered : response.after + i + 1 ≤ op.pos) :
    (response.page retained).records[i]? = some (sent (response.after + i + 1)) := by
  have reached := run.reachable ack.trace.reachable
  have kept := acknowledged_range_survives injective ack digest seen run unlost localSlot covered
  have returned := (page_record_committed injective reached response i inside).1
  rw [page_records injective reached response retained, List.getElem?_eq_getElem inside]
  exact congrArg some (returned.symm.trans kept)

/-- A later verified page covering an acknowledged operation returns the record
from the submitted prefix, even if a different writer now owns the head.
The operation fixes the digest and the original segment. A declared loss of
that segment is outside this guarantee. -/
theorem acknowledged_record_on_successor_page
    (injective : ChainInjective H) {before later : Sys Nat W R X}
    {tenure : WriterFaithfulTenure before} {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : chainTo H d0 sent op.pos = op.chainDigest)
    (seen : Compared H d0 sent (before.log op.seg) op.pos)
    (run : Steps H d0 before later) (unlost : later.lost op.seg = none)
    (response : VerifiedPage H d0 later) {floor : Nat} (retained : floor ≤ response.after)
    (i : Nat) (inside : i < response.records.length) (slot : response.after + i + 1 = op.pos) :
    (response.page retained).records[i]? = some (sent op.pos) := by
  have readback := acknowledged_range_on_successor_page injective ack digest seen run unlost
    response retained i inside (by rw [slot]; exact ack.inRange) (Nat.le_of_eq slot)
  rw [slot] at readback
  exact readback

open _root_.Logkeeper.DurableTime (Answer ClockBounds DurableAt OnlineBounds holds)
open _root_.Logkeeper.Composition (BoundFreshPostSyncRound effective_append_durable_round)

/-- The *same* instant works for the entire acknowledged interval. The clock
round can come from the successor. The storage quorum and the operation
digest at every position still come from the original segment. -/
theorem acknowledged_range_before_cutoff
    (injective : ChainInjective H) {before : Sys Nat W R X}
    {tenure : WriterFaithfulTenure before} {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : chainTo H d0 sent op.pos = op.chainDigest)
    (seen : Compared H d0 sent (before.log op.seg) op.pos)
    {zones : List Nat} {zoneOf : Nat → Nat} {answers : List Answer} {nonce f elapsed rate : Nat}
    {signedAt : Answer → Int} {bad : Nat → Bool} {policy : ClockBounds}
    {origin finished cutoff : Int} {bounds : OnlineBounds}
    (round : BoundFreshPostSyncRound H d0 before op.seg stepTime fact.time zones zoneOf answers nonce f elapsed rate
      signedAt bad policy origin finished bounds)
    (early : bounds.latestBeginUs < cutoff) (segOf : Nat → Nat) :
    ack.gen.members.Nodup ∧
    (∃ w, w < cutoff ∧ ∀ p, ack.gen.base ≤ p → p ≤ op.pos →
      DurableAt ack.gen.members (ack.opSyncedAt ⟨op.seg, p, chainTo H d0 sent p⟩)
        (ack.gen.members.length / 2 + 1) w) ∧
    (∀ later, Steps H d0 before later → later.lost op.seg = none →
      ∀ p, ack.gen.base ≤ p → p ≤ op.pos → history later p = sent p) ∧
    (∀ other, Compared H d0 other (before.log op.seg) op.pos →
      chainTo H d0 other op.pos = op.chainDigest → Agree other sent op.pos) ∧
    (∀ p, ack.gen.base ≤ p → p ≤ op.pos →
      (export_ideal_faithful injective ack.trace.reachable tenure segOf).effective
        (tenure.writerKey ack.gen.writer) ack.tenure p) ∧
    bounds.policyFloor = policy ∧ bounds.bounds.Covers policy ∧
    (∀ a ∈ answers, bounds.bounds.Covers a.bounds) := by
  obtain ⟨distinct, ⟨w, lt, durable⟩, _, unique, _, floorEq, covers, signed⟩ :=
    effective_append_durable_round injective ack (round.toFreshPostSyncRound ack.stepTimeMono) early segOf
  have same := unique sent seen digest
  obtain ⟨ti, installed⟩ := ack.installed injective
  refine ⟨distinct, ⟨w, lt, ?_⟩,
    fun _ run unlost _ lower upper =>
      acknowledged_range_survives injective ack digest seen run unlost lower upper,
    fun other own eq => (unique other own eq).trans same.symm,
    fun _ lower upper =>
      ⟨op.seg, ti, ack.gen, installed,
        tenure.ownerMatchesGenesis op.seg ti ack.gen installed ack.hasGen,
        ack.tenureMatches.symm, ack.hasGen, lower, committed_prefix (ack.committed injective) upper⟩,
    floorEq, covers, signed⟩
  intro p lower upper
  rw [chainTo_congr H d0 (same.mono upper)]
  refine Nat.le_trans durable (List.countP_mono_left ?_)
  intro k _ held
  unfold holds at held ⊢
  cases last : ack.opSyncedAt op k with
  | none => simp [last] at held
  | some t =>
    have byTime : t ≤ w := by simpa [last] using held
    have lastSync : ack.opSyncedAt ⟨op.seg, op.pos, chainTo H d0 (before.log op.seg) op.pos⟩ k =
        some t := by
      rw [← ack.digestMatches]
      exact last
    obtain ⟨u, synced, earlier⟩ := ack.sync_monotone injective lower upper lastSync
    simp [synced, Int.le_trans earlier byTime]

/-! A recovered writer can inspect an acknowledgement from an earlier cut.
Use the same installed history at both cuts. An installation time in the past
cannot have been invented by a later step. -/

private theorem prior_installation {before later : Sys Nat W R X} {seg t : Nat}
    (step : Step H d0 before later) (prior : t < before.now)
    (installed : later.installed seg = some t) : before.installed seg = some t := by
  have preserve (fresh : Nat)
      (h : upd before.installed fresh (some before.now) seg = some t) :
      before.installed seg = some t := by
    by_cases same : seg = fresh
    · subst fresh
      rw [upd_same] at h
      exact False.elim ((Nat.ne_of_lt prior) (Option.some.inj h).symm)
    · simpa only [upd_apply, ite_eq_right same] using h
  cases step with
  | sealTo _ _ _ next _ _ _ _ _ _ =>
    cases next with
    | hot fresh => exact preserve fresh installed
    | cold => exact installed
    | done => exact installed
  | wake fresh _ _ _ _ _ _ _ _ _ => exact preserve fresh installed
  | _ => exact installed

private theorem prefix_installation {before later : Sys Nat W R X}
    (run : Steps H d0 before later) :
    before.now ≤ later.now ∧
    ∀ seg t, t < before.now → later.installed seg = some t → before.installed seg = some t := by
  induction run with
  | refl => exact ⟨Nat.le_refl _, fun _ _ _ h => h⟩
  | @tail mid last _ step ih =>
    have tick : last.now = mid.now + 1 := by cases step <;> rfl
    refine ⟨by rw [tick]; exact Nat.le_succ_of_le ih.1, ?_⟩
    intro seg t prior installed
    exact ih.2 seg t prior (prior_installation step (Nat.lt_of_lt_of_le prior ih.1) installed)

private def installedOpener (state : Sys Nat W R X) (opener : Nat → Option Nat)
    (epoch : Nat) : Option Nat :=
  match opener epoch with
  | none => none
  | some seg => if (state.installed seg).isSome then some seg else none

/-- Restrict one authenticated tenure assignment to an earlier cut. The
opener of an already installed segment must have been present at that cut,
even when the acknowledged segment was a later roll in the same tenure. -/
def tenureAtPrefix (injective : ChainInjective H) {before later : Sys Nat W R X}
    (reached : Reachable H d0 before) (run : Steps H d0 before later)
    (current : WriterFaithfulTenure later) : WriterFaithfulTenure before where
  ownerOf := current.ownerOf
  epochOf := current.epochOf
  opener := installedOpener before current.opener
  opener_installed := by
    intro epoch seg opened
    cases named : current.opener epoch with
    | none => simp [installedOpener, named] at opened
    | some first =>
      cases seen : before.installed first with
      | none => simp [installedOpener, named, seen] at opened
      | some atTime =>
        have same : first = seg := by simpa [installedOpener, named, seen] using opened
        subst seg
        exact ⟨⟨atTime, seen⟩, (current.opener_installed epoch first named).2⟩
  segment_in_tenure := by
    intro seg t installed
    obtain ⟨first, start, named, opened, order, owner⟩ :=
      current.segment_in_tenure seg t (run.keeps_installed installed)
    have prior := Nat.lt_of_le_of_lt order ((reachable_inv injective reached).inst_time seg t installed)
    have old := (prefix_installation run).2 first start prior opened
    exact ⟨first, start, by simp [installedOpener, named, old], old, order, owner⟩
  epoch_order := fun first second t u seen won =>
    current.epoch_order first second t u (run.keeps_installed seen) (run.keeps_installed won)
  writerKey := current.writerKey
  writerKeyInjective := current.writerKeyInjective
  ownerMatchesGenesis := fun seg t gen seen declared =>
    current.ownerMatchesGenesis seg t gen (run.keeps_installed seen) (run.keeps_genesis declared)

private theorem installed_before_opening
    (injective : ChainInjective H) {before later : Sys Nat W R X}
    (reached : Reachable H d0 before) (run : Steps H d0 before later)
    (current : WriterFaithfulTenure later) {segment t next : Nat}
    (installed : before.installed segment = some t) (fresh : before.installed next = none)
    (opens : current.opener (current.epochOf next) = some next) :
    current.epochOf segment < current.epochOf next := by
  have kept := run.keeps_installed installed
  obtain ⟨⟨u, won⟩, _⟩ := current.opener_installed _ _ opens
  have after : before.now ≤ u := by
    apply Nat.le_of_not_gt
    intro earlier
    have old := (prefix_installation run).2 next u earlier won
    rw [fresh] at old
    contradiction
  have order := Nat.lt_of_lt_of_le ((reachable_inv injective reached).inst_time segment t installed) after
  rcases Nat.lt_trichotomy (current.epochOf segment) (current.epochOf next) with lt | eq | gt
  · exact lt
  · obtain ⟨first, start, named, seen, prior, _⟩ := current.segment_in_tenure segment t kept
    rw [eq, opens] at named
    have same := Option.some.inj named
    subst first
    rw [won] at seen
    have sameTime := Option.some.inj seen
    omega
  · exact False.elim (Nat.not_lt_of_ge (Nat.le_of_lt order)
      (current.epoch_order next segment u t won kept gt))

/-- A new opening after the acknowledged cut fences the original epoch,
even when the same writer returns. A roll in place has the old opener
and therefore does not meet the new-opening premise. -/
theorem acknowledged_epoch_before_reopening
    (injective : ChainInjective H) {before later : Sys Nat W R X}
    (reached : Reachable H d0 before) (run : Steps H d0 before later)
    (current : WriterFaithfulTenure later) {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before (tenureAtPrefix injective reached run current)
      op syncTime stepTime fact)
    {next : Nat} (fresh : before.installed next = none)
    (opens : current.opener (current.epochOf next) = some next) :
    current.ownerOf op.seg = current.writerKey ack.gen.writer ∧
      ack.tenure < current.epochOf next := by
  obtain ⟨t, installed⟩ := ack.installed injective
  have kept := run.keeps_installed installed
  refine ⟨current.ownerMatchesGenesis op.seg t ack.gen kept (run.keeps_genesis ack.hasGen), ?_⟩
  have original : ack.tenure = current.epochOf op.seg := ack.tenureMatches
  rw [original]
  exact installed_before_opening injective reached run current installed fresh opens

/-- A dropped segment is covered by a verified checkpoint, or the database is final. In the second case no
seal recorded an end of the segment, and its key went before its bytes. -/
theorem dropped_segment_covered [DecidableEq K]
    (injective : ChainInjective H) (reachable : Reachable H d0 s)
    {next : Sys K W R X} (step : Step H d0 s next) {segment : Nat}
    (kept : s.dropped segment = false) (dropped : next.dropped segment = true) :
    (∃ checkpoint : Checkpoint D R, checkpoint.Verified H d0 s ∧
      ∀ position, 0 < position → Committed s segment position →
        position ≤ checkpoint.through ∧ checkpoint.root position = s.log segment position) ∨
    (s.keys segment = .deleted ∧ s.head = .done ∧ s.sealed segment = none) := by
  refine (drop_requires_cover step kept dropped).imp_left ?_
  intro ⟨checkpoint, _, sealed, verified, covers⟩
  exact ⟨checkpoint, verified, fun _ positive committed =>
    drop_safe injective reachable sealed verified covers committed positive⟩

theorem logkeeper_view_sound [DecidableEq K]
    (injective : ChainInjective H) (reachable : Reachable H d0 s)
    (response : VerifiedPage H d0 s) {pageFloor : Nat} (pageRetained : pageFloor ≤ response.after)
    {read cut invoked returned headFloor : Nat} (started : s.inv read = some invoked)
    (answered : s.ans read = some (cut, returned)) (headRetained : headFloor ≤ cut) :
    (response.page pageRetained).records = response.records ∧
      ∀ position, AckedBefore s invoked position →
        position ≤ (linearizableHead injective reachable started answered headRetained).view.head :=
  ⟨page_records injective reachable response pageRetained,
    (linearizableHead injective reachable started answered headRetained).covers⟩

section Packet
open _root_.Logkeeper.Composition
variable {M C : Type} {plainHash : _root_.Logkeeper.Plain.HashInput C D → D}
  {sealPayload : Nat → M → R} {authentic : W → Nat → BatchSeal D → Prop}
  {expected : AppendExpectationModel D} {inputs : List (_root_.Logkeeper.Plain.Input M C)}
  {batch : BatchSeal D} {sr : SealRec Nat} {g : Genesis Nat W}

/-- The local fold is over the input to keeper encryption (masking bit
and bytes). The signed plain root supplies the separate commitments.
The writer hashed both folds. -/
private theorem preparedInputs {F : ChainHash D M} (binding : ChainInjective F)
    (left right : List (_root_.Logkeeper.Plain.Input M C)) (a b : D)
    (ownLeft : Folded F a (left.map _root_.Logkeeper.Plain.Input.message))
    (ownRight : Folded F b (right.map _root_.Logkeeper.Plain.Input.message))
    (claims : left.map _root_.Logkeeper.Plain.Input.commitment =
      right.map _root_.Logkeeper.Plain.Input.commitment)
    (same : left.foldl (fun d x => F d x.message) a =
      right.foldl (fun d x => F d x.message) b) : a = b ∧ left = right := by
  induction left generalizing right a b with
  | nil =>
    cases right with
    | nil => exact ⟨same, rfl⟩
    | cons => cases claims
  | cons x xs ih =>
    cases right with
    | nil => cases claims
    | cons y ys =>
      obtain ⟨head, tail⟩ := List.cons.inj claims
      obtain ⟨step, rest⟩ := ih ys (F a x.message) (F b y.message)
        ownLeft.tail ownRight.tail tail same
      obtain ⟨seed, message⟩ := binding a b x.message y.message
        (ownLeft 0 (by simp)) (ownRight 0 (by simp)) step
      have eq : x = y := by
        rcases x with ⟨m, c⟩
        rcases y with ⟨n, d⟩
        change m = n at message
        change c = d at head
        rw [message, head]
      exact ⟨seed, by rw [eq, rest]⟩

theorem Prefix.voteSync {a : Sys Nat W R X} (prior : Prefix H d0 key a)
    (inj : ChainInjective H) {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    (v : VerifiedBatch H plainHash sealPayload authentic a.gen expected inputs batch links acks)
    (x : SignedAcceptance D) (hx : x ∈ acks)
    (bound : x.accepted ≤ a.aacc x.keeper expected.segment)
    (chain : x.chain = chainTo H d0 (a.log expected.segment) x.accepted) :
    ∃ t, prior.sync ⟨expected.segment, x.accepted, x.chain⟩ x.keeper = some t := by
  have base := v.atInRange
  have span := v.lastEq
  have size := v.nonempty
  have last := v.sealLast
  have lower : v.gen.base ≤ x.accepted := by
    rcases v.linksValid.vote (v.acceptancesValid x hx).2.2.2.1 with ⟨eq, _⟩ | ⟨lt, _⟩ <;> omega
  obtain ⟨t, sync, _⟩ := (prior.rooted.syncTrace.invariant inj).aacc_has_sync
    expected.segment v.gen x.keeper x.accepted v.hasGen lower bound
  exact ⟨t, by rw [chain]; exact sync⟩

/-- The keeper encryption writes one ciphertext per input, at its own position. -/
private theorem encryptedLength (f : Nat → M → R) (first : Nat) :
    ∀ xs : List (_root_.Logkeeper.Plain.Input M C),
      (_root_.Logkeeper.Plain.encrypt f first xs).length = xs.length
  | [] => rfl
  | _ :: rest => congrArg Nat.succ (encryptedLength f (first + 1) rest)

private theorem encryptedAt (f : Nat → M → R) :
    ∀ (first : Nat) (xs : List (_root_.Logkeeper.Plain.Input M C)) (n : Nat)
      (stored : n < (_root_.Logkeeper.Plain.encrypt f first xs).length) (h : n < xs.length),
      ((_root_.Logkeeper.Plain.encrypt f first xs)[n]'stored).bytes = f (first + n) (xs[n]'h).message
  | _, [], _, _, h => absurd h (Nat.not_lt_zero _)
  | _, _ :: _, 0, _, _ => rfl
  | first, _ :: rest, n + 1, stored, h => by
    have tail := encryptedAt f (first + 1) rest n
      (Nat.lt_of_succ_lt_succ stored) (Nat.lt_of_succ_lt_succ h)
    rw [show first + 1 + n = first + (n + 1) by omega] at tail
    exact tail

/-- The record half of a verified packet comes from the ciphertext chain.
The plaintext tree is not consulted, so no premise about its digest is needed. -/
theorem evidenceRecord {a : Sys Nat W R X} {tenure : WriterFaithfulTenure a}
    {sync : AppendOp D → Nat → Option Nat} {clock : Nat → Int}
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic a tenure sync clock
      expected inputs batch links acks fact)
    {p : Nat} (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos) :
    ∃ h : p - expected.atPos < inputs.length,
      a.log expected.segment p = sealPayload p (inputs[p - expected.atPos]'h).message := by
  have size := ev.nonempty
  have span := ev.lastEq
  have h : p - expected.atPos < inputs.length := by omega
  have stored : p - expected.atPos <
      (_root_.Logkeeper.Plain.encrypt sealPayload expected.atPos inputs).length := by
    rw [encryptedLength]
    exact h
  have bytes := ev.logMatchesEncrypted (p - expected.atPos) stored
  have sealed := encryptedAt sealPayload expected.atPos inputs (p - expected.atPos) stored h
  rw [Nat.add_sub_of_le lo] at bytes sealed
  exact ⟨h, bytes.trans sealed⟩

/-- Each counted voter synced every position of the packet before the fact. -/
theorem evidenceVoter (inj : ChainInjective H)
    {a : Sys Nat W R X} {tenure : WriterFaithfulTenure a}
    {sync : AppendOp D → Nat → Option Nat} {clock : Nat → Int}
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic a tenure sync clock
      expected inputs batch links acks fact)
    {x : SignedAcceptance D} (hx : x ∈ acks)
    {p : Nat} (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos) :
    x.keeper ∈ ev.gen.members ∧ ∃ time,
      sync ⟨expected.segment, p, chainTo H d0 (a.log expected.segment) p⟩ x.keeper = some time ∧
        time < fact.time := by
  have member := (ev.acceptancesValid x hx).1
  have counted : fact.A x.keeper = true := by
    rw [ev.factMatchesAcceptances x.keeper member]
    exact decide_eq_true (List.mem_map.mpr ⟨x, hx, rfl⟩)
  obtain ⟨time, ticket, before⟩ := (ev.trace.invariant inj).fact_synced_before
    fact ev.factRecorded ev.gen (by rw [ev.factSeg]; exact ev.hasGen) p
    (Nat.le_trans ev.atInRange lo) (Nat.le_trans hi (Nat.le_of_eq ev.factEnd))
    x.keeper member counted
  rw [ev.factSeg] at ticket
  exact ⟨member, time, ticket, before⟩

/-- An installed packet fixes its records without its acceptances, again by
the ciphertext chain alone. -/
theorem installedRecord (inj : ChainInjective H) {a : Sys Nat W R X}
    (packet : InstalledPacket H d0 plainHash sealPayload authentic a expected inputs batch sr g)
    {p : Nat} (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos) :
    ∃ h : p - expected.atPos < inputs.length,
      a.log expected.segment p = sealPayload p (inputs[p - expected.atPos]'h).message := by
  obtain ⟨_, _, tip⟩ := packet.accepted
  have size := packet.size
  have first := packet.first
  have last := packet.last
  have h : p - expected.atPos < inputs.length := by omega
  have length := encryptedLength sealPayload expected.atPos inputs
  have stored : p - expected.atPos <
      (_root_.Logkeeper.Plain.encrypt sealPayload expected.atPos inputs).length := by
    rw [length]
    exact h
  have whole := packet.writer.symm.trans tip
  rw [show batch.last = batch.previousLast +
    (_root_.Logkeeper.Plain.encrypt sealPayload expected.atPos inputs).length by
      rw [length]; omega] at whole
  have bytes := packet.compared.records inj (by
    unfold batchChainAt
    rw [List.take_length]
    exact whole) _ stored
  have sealed := encryptedAt sealPayload expected.atPos inputs (p - expected.atPos) stored h
  rw [first, Nat.add_sub_of_le lo] at bytes
  rw [Nat.add_sub_of_le lo] at sealed
  exact ⟨h, bytes.trans sealed⟩

theorem Timeline.installedRecord (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    (packet : InstalledPacket H d0 plainHash sealPayload authentic (states i) expected inputs batch sr g)
    {p : Nat} (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos) :
    ∃ h : p - expected.atPos < inputs.length,
      history (states j) p = sealPayload p (inputs[p - expected.atPos]'h).message := by
  obtain ⟨h, bytes⟩ := Logkeeper.installedRecord inj packet lo hi
  have first := packet.first
  have kept := ((line.interval le).installed_prefix inj
    (line.prefixAt i).rooted.syncTrace.reachable packet.hs (p := p) (by omega)
    (Nat.le_trans hi packet.inCut)).2
  exact ⟨h, kept.trans bytes⟩

/-- The leaf digests of an ordered commitment list, starting at `first`. -/
abbrev plainLeaves (hash : _root_.Logkeeper.Plain.HashInput C D → D) (first : Nat)
    (commits : List C) : List D :=
  (_root_.Logkeeper.Plain.atPositions first commits).map (fun e => hash (.leaf e.1 e.2))

private theorem plainLeaves_length (hash : _root_.Logkeeper.Plain.HashInput C D → D) (first : Nat) :
    ∀ commits : List C, (plainLeaves hash first commits).length = commits.length
  | [] => rfl
  | _ :: rest => congrArg Nat.succ (plainLeaves_length hash (first + 1) rest)

private theorem plainLeaves_at (hash : _root_.Logkeeper.Plain.HashInput C D → D) :
    ∀ (first : Nat) (commits : List C) (n : Nat) (h : n < commits.length),
      (plainLeaves hash first commits)[n]? = some (hash (.leaf (first + n) (commits[n]'h)))
  | _, [], _, h => absurd h (Nat.not_lt_zero _)
  | _, _ :: _, 0, _ => rfl
  | first, _ :: rest, n + 1, h => by
    have tail := plainLeaves_at hash (first + 1) rest n (Nat.lt_of_succ_lt_succ h)
    rw [show first + 1 + n = first + (n + 1) by omega] at tail
    exact tail

/-- `RunHash.all` counts every input as hashed, so these three facts hold of any digest.
They say nothing about collisions: only an injectivity premise does. -/
theorem hashedPath (hash : _root_.Logkeeper.Plain.HashInput C D → D) :
    ∀ (sides : List _root_.Logkeeper.Plain.Path.Side) (current : D) (siblings : List D),
      _root_.Logkeeper.Plain.Path.HashedPath (RunHash.all hash) sides current siblings
  | [], _, _ => trivial
  | _ :: _, _, [] => trivial
  | _ :: rest, _, _ :: siblings => And.intro trivial (hashedPath hash rest _ siblings)

theorem hashedTree (hash : _root_.Logkeeper.Plain.HashInput C D → D) :
    ∀ leaves : List D, _root_.Logkeeper.Plain.Path.HashedTree (RunHash.all hash) leaves
  | [] => by
    rw [_root_.Logkeeper.Plain.Path.HashedTree]
    exact trivial
  | [_] => by
    rw [_root_.Logkeeper.Plain.Path.HashedTree]
    exact trivial
  | a :: b :: rest => by
    have left := hashedTree hash
      ((a :: b :: rest).take (_root_.Logkeeper.Plain.split (a :: b :: rest).length))
    have right := hashedTree hash
      ((a :: b :: rest).drop (_root_.Logkeeper.Plain.split (a :: b :: rest).length))
    rw [_root_.Logkeeper.Plain.Path.HashedTree]
    exact And.intro left (And.intro right trivial)
termination_by leaves => leaves.length
decreasing_by
  all_goals
    simp_wf
    have bounds := _root_.Logkeeper.Plain.split_bounds (size := rest.length + 1 + 1) (by omega)
    omega

theorem hashedVector (hash : _root_.Logkeeper.Plain.HashInput C D → D) (first : Nat) (commits : List C) :
    _root_.Logkeeper.Plain.Path.HashedVector (RunHash.all hash) first commits where
  leaves := fun _ _ => trivial
  tree := hashedTree hash _

/-- A signed root always has a verifying path to each of its commitments.
Only the converse, that no other commitment verifies, needs a digest premise,
so the path is stated over `RunHash.all`. -/
theorem packetPath {commits : List C} {start : Nat}
    {header : _root_.Logkeeper.Plain.Path.PublicHeader W}
    (first : batch.previousLast + 1 = start) (span : batch.SpanValid header.base)
    (signed : authentic header.key header.segment batch)
    (size : commits.length = batch.last - batch.previousLast)
    (limit : batch.last - batch.previousLast ≤ 4096)
    (root : _root_.Logkeeper.Plain.merkle plainHash
      ((_root_.Logkeeper.Plain.atPositions start commits).map
        (fun e => plainHash (.leaf e.1 e.2))) = batch.plainRoot)
    {p : Nat} (lo : start ≤ p) (hi : p ≤ batch.last) :
    ∃ (h : p - start < commits.length) (path : _root_.Logkeeper.Plain.Path.Witness D),
      _root_.Logkeeper.Plain.Path.Verifies (RunHash.all plainHash) authentic header batch p
        (commits[p - start]'h) path := by
  subst first
  have h : p - (batch.previousLast + 1) < commits.length := by omega
  have leaf := plainLeaves_at plainHash (batch.previousLast + 1) commits _ h
  rw [Nat.add_sub_of_le lo] at leaf
  obtain ⟨inside, digest⟩ := List.getElem?_eq_some_iff.mp leaf
  have folded := _root_.Logkeeper.Plain.Path.fold_buildSiblings plainHash
    (plainLeaves plainHash (batch.previousLast + 1) commits) (p - (batch.previousLast + 1)) inside
  rw [digest, plainLeaves_length, size, root] at folded
  exact ⟨h, ⟨p - (batch.previousLast + 1), _root_.Logkeeper.Plain.Path.buildSiblings plainHash
    (plainLeaves plainHash (batch.previousLast + 1) commits) (p - (batch.previousLast + 1))⟩,
    span, signed, lo, hi, limit, rfl, folded, trivial, hashedPath plainHash _ _ _⟩

/-- The inner nodes hashed for the root of these leaves. -/
inductive NodeInput (hash : _root_.Logkeeper.Plain.HashInput C D → D) :
    List D → _root_.Logkeeper.Plain.HashInput C D → Prop where
  | root {leaves : List D} (large : 1 < leaves.length) :
      NodeInput hash leaves (.node
        (_root_.Logkeeper.Plain.merkle hash (leaves.take (_root_.Logkeeper.Plain.split leaves.length)))
        (_root_.Logkeeper.Plain.merkle hash (leaves.drop (_root_.Logkeeper.Plain.split leaves.length))))
  | left {leaves : List D} {x : _root_.Logkeeper.Plain.HashInput C D} (large : 1 < leaves.length)
      (inner : NodeInput hash (leaves.take (_root_.Logkeeper.Plain.split leaves.length)) x) :
      NodeInput hash leaves x
  | right {leaves : List D} {x : _root_.Logkeeper.Plain.HashInput C D} (large : 1 < leaves.length)
      (inner : NodeInput hash (leaves.drop (_root_.Logkeeper.Plain.split leaves.length)) x) :
      NodeInput hash leaves x

/-- Everything hashed for one plaintext root: at most one input per leaf and
fewer nodes than leaves. A fixed-width digest can be injective here. -/
def TreeInput (hash : _root_.Logkeeper.Plain.HashInput C D → D) (first : Nat) (commits : List C)
    (x : _root_.Logkeeper.Plain.HashInput C D) : Prop :=
  (∃ e ∈ _root_.Logkeeper.Plain.atPositions first commits, x = .leaf e.1 e.2) ∨
    NodeInput hash (plainLeaves hash first commits) x

/-- Control: injectivity over every input is a premise no fixed-width digest
meets. Here the digest is one bit, and two of three nodes already collide. -/
theorem plain_digest_collides (hash : _root_.Logkeeper.Plain.HashInput C Bool → Bool) :
    ¬ ∀ x y, hash x = hash y → x = y := by
  intro free
  have a := free (.node false false) (.node false true)
  have b := free (.node false false) (.node true false)
  have c := free (.node false true) (.node true false)
  cases one : hash (.node false false) <;> cases two : hash (.node false true) <;>
    cases three : hash (.node true false) <;> simp [one, two, three] at a b c

private theorem merkle_node (hash : _root_.Logkeeper.Plain.HashInput C D → D) :
    ∀ {leaves : List D}, 1 < leaves.length →
      _root_.Logkeeper.Plain.merkle hash leaves = hash (.node
        (_root_.Logkeeper.Plain.merkle hash (leaves.take (_root_.Logkeeper.Plain.split leaves.length)))
        (_root_.Logkeeper.Plain.merkle hash (leaves.drop (_root_.Logkeeper.Plain.split leaves.length))))
  | [], large => absurd large (Nat.not_lt_zero _)
  | [_], large => absurd large (Nat.lt_irrefl _)
  | _ :: _ :: _, _ => by
    conv => lhs; rw [_root_.Logkeeper.Plain.merkle]

private theorem roots_bind {hash : _root_.Logkeeper.Plain.HashInput C D → D}
    {used : _root_.Logkeeper.Plain.HashInput C D → Prop}
    (free : ∀ x y, used x → used y → hash x = hash y → x = y) (n : Nat) :
    ∀ left right : List D, left.length = n → left.length = right.length →
      (∀ x, NodeInput hash left x → used x) → (∀ x, NodeInput hash right x → used x) →
      _root_.Logkeeper.Plain.merkle hash left = _root_.Logkeeper.Plain.merkle hash right →
      left = right := by
  induction n using Nat.strongRecOn with
  | ind n ih =>
    intro left right size same ours theirs root
    by_cases large : 1 < left.length
    · have wide : 1 < right.length := by omega
      have cut := _root_.Logkeeper.Plain.split_bounds large
      rw [merkle_node hash large, merkle_node hash wide] at root
      have pair := free _ _ (ours _ (.root large)) (theirs _ (.root wide)) root
      obtain ⟨front, back⟩ := _root_.Logkeeper.Plain.HashInput.node.inj pair
      have heads := ih (_root_.Logkeeper.Plain.split left.length) (by omega) _ _
        (by rw [List.length_take]; omega)
        (by rw [List.length_take, List.length_take, same])
        (fun x inner => ours x (.left large inner)) (fun x inner => theirs x (.left wide inner)) front
      have tails := ih (left.length - _root_.Logkeeper.Plain.split left.length) (by omega) _ _
        List.length_drop (by rw [List.length_drop, List.length_drop, same])
        (fun x inner => ours x (.right large inner)) (fun x inner => theirs x (.right wide inner)) back
      calc
        left = left.take (_root_.Logkeeper.Plain.split left.length) ++
            left.drop (_root_.Logkeeper.Plain.split left.length) := (List.take_append_drop _ _).symm
        _ = right.take (_root_.Logkeeper.Plain.split right.length) ++
            right.drop (_root_.Logkeeper.Plain.split right.length) := by rw [heads, tails]
        _ = right := List.take_append_drop _ _
    · cases left with
      | nil =>
        cases right with
        | nil => rfl
        | cons => simp at same
      | cons _ left =>
        cases left with
        | nil =>
          cases right with
          | nil => simp at same
          | cons _ right =>
            cases right with
            | nil =>
              simp only [_root_.Logkeeper.Plain.merkle] at root
              rw [root]
            | cons => simp at same
        | cons => exact absurd (by simp) large

private theorem leaves_bind {hash : _root_.Logkeeper.Plain.HashInput C D → D}
    {used : _root_.Logkeeper.Plain.HashInput C D → Prop}
    (free : ∀ x y, used x → used y → hash x = hash y → x = y) :
    ∀ (first : Nat) (left right : List C),
      (∀ e ∈ _root_.Logkeeper.Plain.atPositions first left, used (.leaf e.1 e.2)) →
      (∀ e ∈ _root_.Logkeeper.Plain.atPositions first right, used (.leaf e.1 e.2)) →
      plainLeaves hash first left = plainLeaves hash first right → left = right
  | _, [], [], _, _, _ => rfl
  | _, [], _ :: _, _, _, same => by
    have size := congrArg List.length same
    rw [plainLeaves_length, plainLeaves_length] at size
    simp at size
  | _, _ :: _, [], _, _, same => by
    have size := congrArg List.length same
    rw [plainLeaves_length, plainLeaves_length] at size
    simp at size
  | first, c :: left, d :: right, ours, theirs, same => by
    change hash (.leaf first c) :: plainLeaves hash (first + 1) left =
      hash (.leaf first d) :: plainLeaves hash (first + 1) right at same
    obtain ⟨head, tail⟩ := List.cons.inj same
    have leaf : (_root_.Logkeeper.Plain.HashInput.leaf first c : _root_.Logkeeper.Plain.HashInput C D) =
        .leaf first d :=
      free _ _ (ours (first, c) List.mem_cons_self) (theirs (first, d) List.mem_cons_self) head
    rw [(_root_.Logkeeper.Plain.HashInput.leaf.inj leaf).2, leaves_bind free (first + 1) left right
      (fun e member => ours e (List.mem_cons_of_mem _ member))
      (fun e member => theirs e (List.mem_cons_of_mem _ member)) tail]

/-- Equal roots of equally long packets carry equal ordered commitments,
provided the two trees themselves contain no collision. -/
theorem commitments_bind {hash : _root_.Logkeeper.Plain.HashInput C D → D} {first : Nat}
    {left right : List C}
    (free : ∀ x y, TreeInput hash first left x ∨ TreeInput hash first right x →
      TreeInput hash first left y ∨ TreeInput hash first right y → hash x = hash y → x = y)
    (size : left.length = right.length)
    (root : _root_.Logkeeper.Plain.merkle hash (plainLeaves hash first left) =
      _root_.Logkeeper.Plain.merkle hash (plainLeaves hash first right)) : left = right :=
  leaves_bind (used := fun x => TreeInput hash first left x ∨ TreeInput hash first right x)
    free first left right
    (fun e member => Or.inl (Or.inl ⟨e, member, rfl⟩))
    (fun e member => Or.inr (Or.inl ⟨e, member, rfl⟩))
    (roots_bind (used := fun x => TreeInput hash first left x ∨ TreeInput hash first right x)
      free _ _ _ rfl (by rw [plainLeaves_length, plainLeaves_length, size])
      (fun _ inner => Or.inl (Or.inr inner)) (fun _ inner => Or.inr (Or.inr inner)) root)

open _root_.Logkeeper.Keeper.DoubleBuffer
  (Barriers Flight Install Queue Service.Responsive Service.Trace Service.turns) in
/-- Export the advance at the sending prefix, before any observer polls
the result. The selected report determines the detached cut on each lane.
Candidates are authenticated lane observations for
the original extending pushes, before the worker outcome is projected.
X-3 maps a barriered Accepted body to the accepted prefix and chain.
The rooted trace supplies its time. Certified loss can split a packet.
Only the comparison with a prepared vector needs the plaintext digest, and
only among the inputs of the two trees compared (X-1). -/
theorem Prefix.recordVerified {a : Sys Nat W R X} (prior : Prefix H d0 key a)
    (inj : ChainInjective H)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int}
    (v : VerifiedBatch H plainHash sealPayload authentic a.gen expected inputs batch links acks)
    (hashed : BatchHashed H d0 (a.log expected.segment)
      (_root_.Logkeeper.Plain.encrypt sealPayload expected.atPos inputs) batch links acks)
    (mono : ∀ i j, i ≤ j → clock i ≤ clock j)
    (ordered : a.wcommit expected.segment ≤ expected.lastPos)
    (queues : Nat → Queue) (flight : Nat → Flight) (index : Nat → Nat)
    (memberStore : Nat → Nat) (signedStore : SignedAcceptance D → Nat) (delivered : Nat → Bool)
    (encode : Nat → SignedAcceptance D → List UInt8)
    (candidates : List (SignedAcceptance D))
    (selected : acks = candidates.filter fun x =>
      Receipt.reports (queues x.keeper) (flight x.keeper) (index x.keeper)
        (memberStore x.keeper) (signedStore x) (delivered x.keeper))
    (pushed : ∀ x ∈ acks, _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered expected.segment (encode expected.segment x)
      (index x.keeper) (queues x.keeper))
    (detached : ∀ x ∈ acks,
      Install (flight x.keeper).file (flight x.keeper).names .active ∧
      (flight x.keeper).detached = (queues x.keeper).flight)
    (physical : ∀ x ∈ acks, memberStore x.keeper = signedStore x →
      (flight x.keeper).origin = (queues x.keeper).origin →
      Barriers (flight x.keeper) →
      (flight x.keeper).visible[index x.keeper - (queues x.keeper).durable]? =
        some (encode expected.segment x) →
        x.accepted ≤ a.aacc x.keeper expected.segment ∧
        x.chain = chainTo H d0 (a.log expected.segment) x.accepted) :
    ∃ next : Prefix H d0 key (recordBatch a expected acks),
      prior.Extends next ∧
      next.tenure.epochOf expected.segment = prior.tenure.epochOf expected.segment ∧
      Nonempty (VerifiedAppendEvidence H d0 plainHash sealPayload authentic
        (recordBatch a expected acks) next.tenure next.sync clock expected inputs batch links acks
        (writerFact a expected acks)) ∧
      (∀ x ∈ acks, (x.accepted = batch.last ∧ x.chain = batch.chain) ∨
        (batch.last < x.accepted ∧ ∃ link ∈ links, x.accepted = link.last ∧ x.chain = link.chain)) ∧
      (∀ {b : Sys Nat W R X} (later : Prefix H d0 key b), next.Extends later →
        ∀ T, b.head = .hot T → expected.segment ≠ T →
          later.tenure.epochOf expected.segment = prior.tenure.epochOf expected.segment ∧
          ∃ cut : SealRec Nat, cut.E ≤ b.frontier ∧
            InstalledPacket H d0 plainHash sealPayload authentic b
              { expected with sealedChain := some (batch.previous, batch.chain) }
              inputs batch cut v.gen) ∧
      (∀ (prepared : List (_root_.Logkeeper.Plain.Input M C)) (F : ChainHash D M) (seed : D),
        ChainInjective F → Folded F seed (prepared.map _root_.Logkeeper.Plain.Input.message) →
        Folded F seed (inputs.map _root_.Logkeeper.Plain.Input.message) →
        expected.atPos + prepared.length - 1 = batch.last →
        (∀ x y,
          TreeInput plainHash expected.atPos (prepared.map _root_.Logkeeper.Plain.Input.commitment) x ∨
            TreeInput plainHash expected.atPos (inputs.map _root_.Logkeeper.Plain.Input.commitment) x →
          TreeInput plainHash expected.atPos (prepared.map _root_.Logkeeper.Plain.Input.commitment) y ∨
            TreeInput plainHash expected.atPos (inputs.map _root_.Logkeeper.Plain.Input.commitment) y →
          plainHash x = plainHash y → x = y) →
        _root_.Logkeeper.Plain.merkle plainHash
          ((_root_.Logkeeper.Plain.atPositions expected.atPos
            (prepared.map _root_.Logkeeper.Plain.Input.commitment)).map
            (fun row => plainHash (.leaf row.1 row.2))) = batch.plainRoot →
        prepared.foldl (fun d x => F d x.message) seed =
          inputs.foldl (fun d x => F d x.message) seed →
        prepared = inputs) ∧
      ∀ p, expected.atPos ≤ p → p ≤ expected.lastPos →
        ∃ h : p - expected.atPos < inputs.length,
          (∀ x ∈ acks, x.keeper ∈ v.gen.members ∧ ∃ time,
            prior.sync ⟨expected.segment, p, chainTo H d0 (a.log expected.segment) p⟩ x.keeper = some time ∧
            time < a.now) ∧
          ∀ b : Sys Nat W R X,
          Steps H d0 (recordBatch a expected acks) b →
          (history b p = sealPayload p (inputs[p - expected.atPos]'h).message ∧
            ∀ loss, b.lost expected.segment = some loss → p ≤ loss.through) ∨
          ∃ loss, b.lost expected.segment = some loss ∧ loss.through < p ∧
            b.head = .done ∧ b.frontier = loss.through := by
  obtain ⟨wf, step, ⟨ev⟩⟩ := VerifiedBatch.commit (s := a) v inj hashed prior.tenure
    prior.rooted.syncTrace mono ordered (by
      intro x hx
      obtain ⟨active, moved⟩ := detached x hx
      have candidate := hx
      rw [selected] at candidate
      obtain ⟨_, store, origin, bars, body, _⟩ :=
        (pushed x hx).reported_member (g := flight x.keeper) active moved (List.mem_filter.mp candidate).2
      obtain ⟨bound, chain⟩ := physical x hx store origin bars body
      exact prior.voteSync inj v x hx bound chain)
  have nonempty := ev.nonempty
  have last := ev.lastEq
  obtain ⟨ti, origin⟩ := (ev.toOperationAckBinding expected.lastPos (by omega) (Nat.le_refl _)).installed inj
  have installed : a.installed expected.segment = some ti := origin
  have run := (HistoryRunSteps.refl prior.tenure prior.sync).tail step
  have epoch := step.tenureExtends.keepsEpoch _ _ installed
  refine ⟨⟨wf, prior.sync, prior.rooted.extend run⟩, run, epoch, ⟨ev⟩,
    fun x hx => v.linksValid.vote (v.acceptancesValid x hx).2.2.2.1, ?_, ?_, ?_⟩
  · intro b later path T hot changed
    obtain ⟨same, cut, frontier, packet⟩ := ev.installed_packet inj path hot changed
    have genesis : ev.gen = v.gen := Option.some.inj (ev.hasGen.symm.trans v.hasGen)
    rw [genesis] at packet
    exact ⟨same.trans epoch, cut, frontier, packet⟩
  · intro prepared F seed binding ownPrepared ownInputs endAt free root folded
    have started := ev.receipt_bound.first
    have ended := ev.sealLast
    have claims := commitments_bind free (by rw [List.length_map, List.length_map]; omega)
      (root.trans (v.sealPlainRoot.trans v.expectedPlainRoot))
    exact (preparedInputs binding prepared inputs seed seed ownPrepared ownInputs claims folded).2
  intro p lo hi
  have committed : Committed (recordBatch a expected acks) expected.segment p :=
    (ev.toOperationAckBinding p lo hi).committed inj
  obtain ⟨h, bytes⟩ := evidenceRecord ev lo hi
  refine ⟨h, ?_, ?_⟩
  · intro x hx
    obtain ⟨_, time, ticket, before⟩ := evidenceVoter inj ev hx lo hi
    exact ⟨(v.acceptancesValid x hx).1, time, ticket, before⟩
  intro b path
  have positive := (ev.toOperationAckBinding p lo hi).pos_pos
  rcases replacement_outcome inj ev.trace.reachable installed committed positive path with
    ⟨kept, bound⟩ | lost
  · exact .inl ⟨kept.trans bytes, bound⟩
  · exact .inr lost

/-- The WAL producer gives a possible writer step, not a received reply.
At any sampled continuation, including one skipping that step, the
original fact is necessary and sufficient for its packet evidence.
The log at the sending prefix already fixes the entire encrypted span. -/
theorem Timeline.recorded (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)} {clock : Nat → Int}
    (next : Prefix H d0 key (recordBatch (states i) expected acks))
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic
      (recordBatch (states i) expected acks) next.tenure next.sync clock expected inputs batch
      links acks (writerFact (states i) expected acks)) :
    Nonempty (VerifiedAppendEvidence H d0 plainHash sealPayload authentic
      (states j) (line.prefixAt j).tenure (line.prefixAt j).sync clock
      expected inputs batch links acks (writerFact (states i) expected acks)) ↔
      writerFact (states i) expected acks ∈ (states j).facts := by
  constructor
  · rintro ⟨observed⟩
    exact observed.factRecorded
  intro recorded
  have run := (line.interval le).steps
  have named : (states i).gen expected.segment = some ev.gen := ev.hasGen
  have span := ev.lastEq
  have size := ev.nonempty
  have ordered : expected.atPos ≤ expected.lastPos := by omega
  have written : expected.lastPos ≤ (states i).wlen expected.segment :=
    (reachable_inv inj ev.trace.reachable).effective_written
      ((ev.toOperationAckBinding expected.lastPos ordered (Nat.le_refl _)).committed inj)
  have kept (p : Nat) (inside : p ≤ expected.lastPos) :
      (states j).log expected.segment p = (states i).log expected.segment p :=
    (run.keeps_written named (Nat.le_trans inside written)).1
  refine ⟨{
    toVerifiedBatch := { ev.toVerifiedBatch with hasGen := run.keeps_genesis named }
    prevChainMatches := ev.prevChainMatches.trans (chainTo_congr H d0 ?_)
    logMatchesEncrypted := fun n hn => ?_
    trace := (line.prefixAt j).rooted.syncTrace
    stepTimeMono := ev.stepTimeMono
    factRecorded := recorded
    factWriter := rfl
    factSeg := rfl
    factEnd := rfl
    factMatchesAcceptances := fun _ _ => rfl }⟩
  · intro p _ upper
    exact (kept p (by omega)).symm
  · have small : n < inputs.length := by
      rw [← ev.stored_length]
      exact hn
    exact (kept (expected.atPos + n) (by omega)).trans (ev.logMatchesEncrypted n hn)

/-- Even if the writer never records the advance, the verified reports
already locate the packet in the logical journal. Recording changes facts,
not the installation, log or accepted prefixes used below. Only a declared
loss removes such a position from the journal, independently of access. -/
theorem Timeline.packet_journal (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)} {clock : Nat → Int}
    (next : Prefix H d0 key (recordBatch (states i) expected acks))
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic
      (recordBatch (states i) expected acks) next.tenure next.sync clock expected inputs batch
      links acks (writerFact (states i) expected acks)) :
    (Nonempty (VerifiedAppendEvidence H d0 plainHash sealPayload authentic
      (states j) (line.prefixAt j).tenure (line.prefixAt j).sync clock
      expected inputs batch links acks (writerFact (states i) expected acks)) ↔
      writerFact (states i) expected acks ∈ (states j).facts) ∧
    ∀ p, expected.atPos ≤ p → p ≤ expected.lastPos →
      ∃ h : p - expected.atPos < inputs.length,
        ((journal (states j)).history[p-1]? =
            some (sealPayload p (inputs[p - expected.atPos]'h).message) ∧
          ∀ loss, (states j).lost expected.segment = some loss → p ≤ loss.through) ∨
        (∃ loss, (states j).lost expected.segment = some loss ∧ loss.through < p ∧
          (journal (states j)).head = loss.through ∧
          (journal (states j)).history[p-1]? = none) := by
  refine ⟨line.recorded inj le next ev, ?_⟩
  intro p lo hi
  have reach := (line.prefixAt i).rooted.syncTrace.reachable
  have run := (line.interval le).steps
  have later := run.reachable reach
  let ack := ev.toOperationAckBinding p lo hi
  obtain ⟨t, installed⟩ := ack.installed inj
  have sent : (states i).installed expected.segment = some t := installed
  have positive : 0 < p := ack.pos_pos
  obtain ⟨h, bytes⟩ := evidenceRecord ev lo hi
  have effective : Committed (states i) expected.segment p := ack.committed inj
  refine ⟨h, ?_⟩
  rcases replacement_outcome inj reach sent effective positive run with
    ⟨same, bound⟩ | ⟨loss, lost, short, _⟩
  · have covered : p ≤ (journal (states j)).head := by
      rcases journal_committed inj later (run.keeps_installed sent)
        (run.keeps_commit inj reach effective) with inside | ⟨loss, lost, _, short⟩
      · exact inside
      · exact False.elim (Nat.not_lt_of_ge (bound loss lost) short)
    refine .inl ⟨?_, bound⟩
    unfold View.head at covered
    have inside : p - 1 < (journal (states j)).history.length := by omega
    rw [List.getElem?_eq_getElem inside]
    have exactBytes : history (states j) p = sealPayload p (inputs[p - expected.atPos]'h).message :=
      same.trans bytes
    simp [journal, view, Nat.sub_add_cancel positive, exactBytes]
  · have cut := journal_loss (reachable_inv inj later) lost
    refine .inr ⟨loss, lost, short, cut, List.getElem?_eq_none ?_⟩
    unfold View.head at cut
    omega

open _root_.Logkeeper.Keeper.DoubleBuffer
  (Barriers Flight Install Queue Service.Responsive Service.Trace Service.turns) in
/-- Scheduled extending pushes, with actual keeper-to-writer delivery.
X-3 binds each released body to its own authenticated accepted prefix.
No sync timestamp, writer step or successful recovery is an input. -/
theorem Timeline.serviced_packet (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)} {clock : Nat → Int}
    (v : VerifiedBatch H plainHash sealPayload authentic (states i).gen expected inputs batch links acks)
    (hashed : BatchHashed H d0 ((states i).log expected.segment)
      (_root_.Logkeeper.Plain.encrypt sealPayload expected.atPos inputs) batch links acks)
    (mono : ∀ a b, a ≤ b → clock a ≤ clock b)
    (ordered : (states i).wcommit expected.segment ≤ expected.lastPos)
    (queues : Nat → Queue) (index : Nat → Nat)
    (encode : Nat → SignedAcceptance D → List UInt8)
    (scheduled : ∀ x ∈ acks, ∃ q n fs,
      _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered expected.segment (encode expected.segment x) (index x.keeper) q ∧
      q.failed = false ∧ q.durable < index x.keeper + 1 ∧
      Service.Trace q n fs (queues x.keeper) ∧
      (∀ g ∈ fs, Service.Responsive q.origin g) ∧
      Service.turns q (index x.keeper + 1) ≤ n)
    (delivered : Nat → Bool) (transport : ∀ x ∈ acks, delivered x.keeper = true)
    (physical : ∀ x ∈ acks, ∀ start cut g,
      (start, cut, g) ∈ (queues x.keeper).receipts →
      g.origin = (queues x.keeper).origin → Barriers g →
      ∀ k, start ≤ k → k < cut → g.visible[k - start]? = some (encode expected.segment x) →
        x.accepted ≤ (states i).aacc x.keeper expected.segment ∧
        x.chain = chainTo H d0 ((states i).log expected.segment) x.accepted) :
    (states j).gen expected.segment = some v.gen ∧
    Quorum v.gen.members (acceptingSet acks) ∧
    (Nonempty (VerifiedAppendEvidence H d0 plainHash sealPayload authentic
      (states j) (line.prefixAt j).tenure (line.prefixAt j).sync clock
      expected inputs batch links acks (writerFact (states i) expected acks)) ↔
      writerFact (states i) expected acks ∈ (states j).facts) ∧
    ∀ p, expected.atPos ≤ p → p ≤ expected.lastPos →
      ∃ h : p - expected.atPos < inputs.length,
        ((journal (states j)).history[p-1]? =
          some (sealPayload p (inputs[p - expected.atPos]'h).message) ↔
          ∀ loss, (states j).lost expected.segment = some loss → p ≤ loss.through) ∧
        ((journal (states j)).history[p-1]? = none ↔
          ∃ loss, (states j).lost expected.segment = some loss ∧ loss.through < p) := by
  let prior := line.prefixAt i
  obtain ⟨wf, step, ⟨ev⟩⟩ := VerifiedBatch.commit_from_service (s := states i)
    v inj hashed prior.tenure prior.rooted.syncTrace mono ordered queues index encode scheduled
    delivered transport (by
      intro x hx start cut g receipt origin barriers k lo hi body
      obtain ⟨bound, chain⟩ := physical x hx start cut g receipt origin barriers k lo hi body
      exact prior.voteSync inj v x hx bound chain)
  let run := (HistoryRunSteps.refl prior.tenure prior.sync).tail step
  let next : Prefix H d0 key (recordBatch (states i) expected acks) :=
    ⟨wf, prior.sync, prior.rooted.extend run⟩
  obtain ⟨recorded, slots⟩ := line.packet_journal inj le next ev
  refine ⟨(line.interval le).steps.keeps_genesis v.hasGen,
    acceptingSet_quorum v.uniqueKeepers (fun x hx => (v.acceptancesValid x hx).1) v.quorumCount,
    recorded, ?_⟩
  intro p lo hi
  obtain ⟨h, result⟩ := slots p lo hi
  refine ⟨h, ?_⟩
  rcases result with ⟨present, bounds⟩ | ⟨loss, lost, short, _, absent⟩
  · refine ⟨⟨fun _ => bounds, fun _ => present⟩, ?_⟩
    rw [present]
    constructor
    · intro impossible
      contradiction
    · rintro ⟨loss, lost, short⟩
      exact False.elim (Nat.not_lt_of_ge (bounds loss lost) short)
  · refine ⟨?_, ⟨fun _ => ⟨loss, lost, short⟩, fun _ => absent⟩⟩
    rw [absent]
    constructor
    · intro impossible
      contradiction
    · intro bounds
      exact False.elim (Nat.not_lt_of_ge (bounds loss lost) short)

/-- At every continuation the original roster still defines durability.
The writer acknowledges only the packet end. Every interior has its own
sync quorum, even if a subsequent declaration cuts the packet in two.
Physical access additionally requires the live failure bound. Where the answer
is `CheckpointCovers`, no image is promised (`acknowledged_range_readable`). -/
theorem Prefix.storage {a b : Sys Nat W R X} (origin : Prefix H d0 key a)
    (later : Prefix H d0 key b) (path : origin.Extends later)
    (inj : ChainInjective H)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic a
      origin.tenure origin.sync clock expected inputs batch links acks fact) :
    b.gen expected.segment = some ev.gen ∧
    Quorum ev.gen.members (acceptingSet acks) ∧
    AckedAt b expected.segment expected.lastPos fact.time ∧
    ∀ p, expected.atPos ≤ p → p ≤ expected.lastPos →
      ∃ h : p - expected.atPos < inputs.length,
        _root_.Logkeeper.DurableTime.DurableAt ev.gen.members
          (fun k => (later.sync (ev.opAt p) k).map clock)
          (ev.gen.members.length / 2 + 1) (clock fact.time) ∧
        (b.lost expected.segment = none →
          (b.erased expected.segment = false →
            ¬ Quorum ev.gen.members (fun k => b.gone k expected.segment)) →
          (SegmentOpenable b expected.segment p ∧
            _root_.Logkeeper.Ideal.Export.OpenableReadable b expected.segment p) ∨
            CheckpointCovers H d0 b p) ∧
        ((history b p = sealPayload p (inputs[p - expected.atPos]'h).message ∧
            ∀ loss, b.lost expected.segment = some loss → p ≤ loss.through) ∨
          ∃ loss, b.lost expected.segment = some loss ∧ loss.through < p ∧
            b.head = .done ∧ b.frontier = loss.through) := by
  have run : HistoryRunSteps H d0 a origin.tenure origin.sync b later.tenure later.sync := path
  have recorded := (run.syncExtends inj ev.trace).keepsFacts fact ev.factRecorded
  refine ⟨run.steps.keeps_genesis ev.hasGen, ev.acceptances_quorum,
    ⟨fact, recorded, ev.factWriter, ev.factSeg, ev.factEnd.symm, rfl⟩, ?_⟩
  intro p lo hi
  let ack := ev.toOperationAckBinding p lo hi
  have committed : Committed a expected.segment p := ack.committed inj
  have digest := ev.batchDigestAt_eq_chainTo lo hi
  obtain ⟨h, bytes⟩ := evidenceRecord ev lo hi
  refine ⟨h, ((ack.liftContinuation inj run).acknowledged inj).durable, ?_, ?_⟩
  · intro kept few
    exact (acknowledged_range_readable inj ack (sent := a.log expected.segment)
      digest.symm (.inl (.refl _ _)) run.steps kept few (p := p) ack.inRange (Nat.le_refl p)).2
  obtain ⟨_, installed⟩ := ack.installed inj
  rcases replacement_outcome inj ev.trace.reachable installed committed ack.pos_pos run.steps with
    ⟨same, bound⟩ | lost
  · exact .inl ⟨same.trans bytes, bound⟩
  · exact .inr lost

/-- Use a recorded advance at its actual observation, without assuming
that the request returned or that a subsequent read succeeds. A later
completed head covers the writer fact, but even its logical view can only
be used for the surviving part of the packet. -/
theorem Timeline.storage (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)} {clock : Nat → Int}
    {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync clock expected inputs batch links acks fact) :
    (states j).gen expected.segment = some ev.gen ∧
    Quorum ev.gen.members (acceptingSet acks) ∧
    AckedAt (states j) expected.segment expected.lastPos fact.time ∧
    (∀ current end_ installed through,
      Settle.retainedRelease true installed ((line.prefixAt i).tenure.epochOf expected.segment)
        current end_ expected.atPos expected.lastPos (Settle.readVerdict none) through = false ∧
      Settle.retainedRelease true installed ((line.prefixAt i).tenure.epochOf expected.segment)
        current end_ expected.atPos expected.lastPos (Settle.readVerdict (some .lost)) through = false) ∧
    ∀ p, expected.atPos ≤ p → p ≤ expected.lastPos →
      ∃ h : p - expected.atPos < inputs.length,
        _root_.Logkeeper.DurableTime.DurableAt ev.gen.members
          (fun k => ((line.prefixAt j).sync (ev.opAt p) k).map clock)
          (ev.gen.members.length / 2 + 1) (clock fact.time) ∧
        ((∀ loss, (states j).lost expected.segment = some loss → p ≤ loss.through) ∧
          history (states j) p = sealPayload p (inputs[p - expected.atPos]'h).message ∧
          (∀ {last} (reads : Reads (states j) last) (n : Fin (last + 1)),
            fact.time < reads.invoked n →
            let seen := (port inj (line.prefixAt j).rooted.syncTrace.reachable reads).view n.val
            expected.lastPos ≤ seen.head ∧
            seen.history[p-1]? = some (sealPayload p (inputs[p - expected.atPos]'h).message)) ∨
         ∃ loss, (states j).lost expected.segment = some loss ∧ loss.through < p ∧
           (states j).head = .done ∧ (states j).frontier = loss.through ∧
           ∀ current installed verdict through,
             Settle.retainedRelease true installed ((line.prefixAt i).tenure.epochOf expected.segment)
               current loss.through expected.atPos expected.lastPos verdict through = false) := by
  obtain ⟨gen, quorum, acked, slots⟩ := (line.prefixAt i).storage (line.prefixAt j)
    (line.interval le) inj ev
  refine ⟨gen, quorum, acked, ?_, ?_⟩
  · intro current end_ installed through
    simp [Settle.retainedRelease, Settle.readVerdict, Settle.releases,
      _root_.Logkeeper.Settlement.Append.Settled.verdict]
  intro p lo hi
  obtain ⟨h, durable, _, outcome⟩ := slots p lo hi
  refine ⟨h, durable, ?_⟩
  rcases outcome with ⟨bytes, bound⟩ | ⟨loss, lost, short, doneHead, cut⟩
  · refine .inl ⟨bound, bytes, ?_⟩
    intro last reads n before
    have reach := (line.prefixAt j).rooted.syncTrace.reachable
    have covers : expected.lastPos ≤ reads.cut n :=
      t2i_fresh_read_covers_acks inj reach (reads.answers n) (reads.starts n) acked before
    have positive : 0 < p := (ev.toOperationAckBinding p lo hi).pos_pos
    have index : observation last n.val = n := Fin.ext (Nat.min_eq_right (Nat.le_of_lt_succ n.isLt))
    change expected.lastPos ≤ (view (states j) (reads.cut (observation last n.val))
      (reads.floor (observation last n.val)) (reads.retained (observation last n.val))).head ∧
      (view (states j) (reads.cut (observation last n.val))
        (reads.floor (observation last n.val)) (reads.retained (observation last n.val))).history[p-1]? = _
    rw [index, view_head]
    refine ⟨covers, ?_⟩
    have inside : p - 1 < reads.cut n := by omega
    have inView : p - 1 < (view (states j) (reads.cut n) (reads.floor n)
        (reads.retained n)).history.length := by simpa [view] using inside
    rw [List.getElem?_eq_getElem inView]
    simp [view, Nat.sub_add_cancel positive, bytes]
  · refine .inr ⟨loss, lost, short, doneHead, cut, ?_⟩
    intro current installed verdict through
    apply Bool.eq_false_iff.mpr
    intro ok
    have cover := (Settle.retained_verified_admitted ok).2.2
    omega

/-- The selected writer occurrence lies above the installed predecessor.
Its physical partition therefore has a last send, even if a signed vote
also reaches a later packet. Delivery itself remains an external event. -/
theorem Prefix.deliveredPacket {a : Sys Nat W R X} (origin : Prefix H d0 key a)
    (inj : ChainInjective H) {f : Fact Nat} (recorded : f ∈ a.facts)
    (writer : f.src = .writer) (gen : a.gen f.seg = some g)
    {packets : List (BatchSeal D)}
    (run : _root_.Logkeeper.Ideal.Export.PacketRun H d0 (a.log f.seg)
      (g.base - 1) f.pos packets) :
    ∃ packet, packets.head? = some packet ∧ packet ∈ packets ∧ packet.last = f.pos ∧
      packet.previousLast < packet.last := by
  have reached := origin.rooted.syncTrace.reachable
  obtain ⟨installed, _, named, _, _, _, _, _, bound⟩ :=
    (reachable_inv inj reached).facts_ok f recorded
  have same : installed = g := Option.some.inj (named.symm.trans gen)
  have lower := bound writer
  rw [same] at lower
  have positive := _root_.Logkeeper.Ideal.Export.gen_base_pos reached gen
  have above : g.base - 1 < f.pos := by omega
  generalize f.pos = tip at above run ⊢
  cases run with
  | start => exact False.elim (Nat.lt_irrefl _ above)
  | append packet _ grows _ _ => exact ⟨packet, rfl, List.mem_cons_self, rfl, grows⟩

/-- The suffix of the sent packet is strictly shorter than that packet.
The endpoint and the suffix count determine the slot. The unique packet
at that slot follows from the actual writer partition, even if an earlier
vote already covered the endpoint. -/
theorem packetMember {log : Nat → R} {after tip p remaining : Nat}
    {packets : List (BatchSeal D)}
    (run : _root_.Logkeeper.Ideal.Export.PacketRun H d0 log after tip packets)
    (member : batch ∈ packets) (endAt : p + remaining = batch.last)
    (short : remaining < batch.last - batch.previousLast) :
    after < p ∧ _root_.Logkeeper.Ideal.Export.PacketRun.Holds packets p batch ∧
      ∀ other, _root_.Logkeeper.Ideal.Export.PacketRun.Holds packets p other → other = batch := by
  obtain ⟨accepted, bound, _⟩ := run.bounds.2 batch member
  have base := accepted.1.1
  have lo : after < p := by omega
  have held : _root_.Logkeeper.Ideal.Export.PacketRun.Holds packets p batch :=
    ⟨member, by omega, by omega⟩
  obtain ⟨_, _, unique⟩ := run.cover lo (by omega)
  exact ⟨lo, held, fun other h => (unique other h).symm.trans (unique batch held)⟩

/-- The selected send extends the earlier partition. Recover the exact
writer step even if later facts have displaced it from the head.
This statement has no mailbox or waiter premise. -/
theorem Prefix.writerPacket {a : Sys Nat W R X} (origin : Prefix H d0 key a)
    {links packets : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic a
      origin.tenure origin.sync clock expected inputs batch links acks fact)
    (prior : _root_.Logkeeper.Ideal.Export.PacketRun H d0 (a.log expected.segment)
      (ev.gen.base - 1) batch.previousLast packets) (index : Fin inputs.length) :
    let p := expected.atPos + index.val
    _root_.Logkeeper.Ideal.Export.PacketRun H d0 (a.log expected.segment)
      (ev.gen.base - 1) fact.pos (batch :: packets) ∧
    _root_.Logkeeper.Ideal.Export.PacketRun.Holds (batch :: packets) p batch ∧
    p + (inputs.drop (index.val + 1)).length = fact.pos ∧
    (∀ other, _root_.Logkeeper.Ideal.Export.PacketRun.Holds (batch :: packets) p other →
      other = batch) ∧
    ∃ before after t, Reachable H d0 before ∧ Step H d0 before after ∧ Steps H d0 after a ∧
      after.facts = fact :: before.facts ∧ fact.time = before.now ∧
      before.installed expected.segment = some t ∧ Quorum ev.gen.members fact.A ∧
      ∀ k ∈ ev.gen.members, fact.A k = true → p ≤ before.aacc k expected.segment := by
  obtain ⟨run, held, endpoint, short⟩ :=
    PacketOpening.sent_position (hash := RunHash.all plainHash) ev prior index
  have last := ev.sealLast.trans ev.factEnd
  obtain ⟨_, _, unique⟩ := packetMember run held.1 (endpoint.trans last.symm) short
  obtain ⟨before, after, g, t, root, step, tail, added, time, gen, installed, quorum, accepted, _⟩ :=
    _root_.Logkeeper.Ideal.Export.writer_origin origin.rooted.syncTrace.reachable
      ev.factRecorded ev.factWriter
  rw [ev.factSeg] at gen installed accepted
  have same := Option.some.inj ((tail.keeps_genesis (step.keeps_genesis gen)).symm.trans ev.hasGen)
  subst g
  refine ⟨run, held, endpoint, unique, before, after, t, root, step, tail, added, time,
    installed, quorum, ?_⟩
  intro k member voted
  exact Nat.le_trans (Nat.le_trans held.2.2 (Nat.le_of_eq last)) (accepted k member voted)

/-- The encrypted ordinal comes from the actual writer partition.
Reading those same bytes later needs no inversion of a plaintext commitment.
The continuation can cross a trim, or terminate below this very member. -/
theorem Timeline.writerMember (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links packets : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync clock expected inputs batch links acks fact)
    (prior : _root_.Logkeeper.Ideal.Export.PacketRun H d0 ((states i).log expected.segment)
      (ev.gen.base - 1) batch.previousLast packets) (index : Fin inputs.length) :
    let p := expected.atPos + index.val
    _root_.Logkeeper.Ideal.Export.PacketRun.Holds (batch :: packets) p batch ∧
    p + (inputs.drop (index.val + 1)).length = fact.pos ∧
    (∀ other, _root_.Logkeeper.Ideal.Export.PacketRun.Holds (batch :: packets) p other →
      other = batch) ∧
    ∃ h : index.val < ev.stored.length,
      (history (states j) p = (ev.stored[index.val]'h).bytes ∧
        ∀ loss, (states j).lost expected.segment = some loss → p ≤ loss.through) ∨
      ∃ loss, (states j).lost expected.segment = some loss ∧ loss.through < p ∧
        (states j).head = .done ∧ (states j).frontier = loss.through := by
  intro p
  obtain ⟨_, held, endpoint, unique, _⟩ := (line.prefixAt i).writerPacket ev prior index
  have within : index.val < ev.stored.length := by rw [ev.stored_length]; exact index.isLt
  have hi : p ≤ expected.lastPos := Nat.le_trans held.2.2 (Nat.le_of_eq ev.sealLast)
  let ack := ev.toOperationAckBinding p (Nat.le_add_right _ _) hi
  obtain ⟨_, installed⟩ := ack.installed inj
  refine ⟨held, endpoint, unique, within, ?_⟩
  rcases replacement_outcome inj ev.trace.reachable installed (ack.committed inj)
      ack.pos_pos (line.interval le).steps with ⟨same, bound⟩ | lost
  · exact .inl ⟨same.trans (ev.logMatchesEncrypted index.val within), bound⟩
  · exact .inr lost

/-- Endpoints belong to the signed group, not the submitting call. The
    physical offset is relative to the group, not relative to genesis. -/
theorem Timeline.packetExtent {i : Nat}
    (packet : InstalledPacket H d0 plainHash sealPayload authentic (states i) expected inputs batch sr g)
    {p : Nat} (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos) :
    g.base ≤ expected.atPos ∧ expected.atPos + inputs.length = expected.lastPos + 1 ∧
    expected.lastPos ≤ sr.E ∧ p - expected.atPos < inputs.length := by
  have base := packet.accepted.1.1
  have first := packet.first
  have last := packet.last
  have size := packet.size
  have cut := packet.inCut
  omega

/-- The suffix after an interior slot determines exactly the signed end.
    Neither a member index witness nor a separate end observation is needed. -/
theorem Timeline.packetThrough {i : Nat}
    (packet : InstalledPacket H d0 plainHash sealPayload authentic (states i) expected inputs batch sr g)
    {p : Nat} (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos) :
    p + (inputs.drop (p - expected.atPos + 1)).length = expected.lastPos := by
  obtain ⟨_, span, _, inside⟩ := Timeline.packetExtent (states := states) (i := i) packet lo hi
  rw [List.length_drop]
  omega

/-- The packet domain is the signed interval, independently of response
delivery. Identify the same input in every later installed history. -/
theorem Timeline.indexedPacket (line : Timeline H d0 key states)
    (inj : ChainInjective H)
    {i j : Nat} (le : i ≤ j)
    (packet : InstalledPacket H d0 plainHash sealPayload authentic (states i) expected inputs batch sr g)
    {p : Nat} (lo : batch.previousLast < p) (hi : p ≤ batch.last) :
    ∃ item, (item, p) ∈ inputs.zipIdx (batch.previousLast + 1) ∧
      history (states j) p = sealPayload p item.message ∧
      ∀ other, (other, p) ∈ inputs.zipIdx (batch.previousLast + 1) → other = item := by
  obtain ⟨item, member, unique⟩ := (packet.indexed p).mp ⟨lo, hi⟩
  have first := packet.first
  have last := packet.last
  obtain ⟨h, bytes⟩ := line.installedRecord inj le packet (p := p) (by omega) (by omega)
  have atPos := (List.mem_zipIdx_iff_le_and_getElem?_sub.mp member).2
  rw [first, List.getElem?_eq_getElem h] at atPos
  exact ⟨item, member, bytes.trans (congrArg (fun input : _root_.Logkeeper.Plain.Input M C =>
    sealPayload p input.message) (Option.some.inj atPos)), unique⟩

/-- A verified writer observation on this very prefix. Retain the lost
    exclusion here, without fabricating a reader or a sync deadline. -/
theorem Timeline.observedPosition (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {stepTime : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync stepTime expected inputs batch links acks fact)
    (kept : (states j).lost expected.segment = none)
    {p : Nat} (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos) :
    ev.gen.base ≤ p ∧ expected.lastPos = expected.atPos + inputs.length - 1 ∧
    ∃ h : p - expected.atPos < inputs.length,
      history (states j) p = sealPayload p (inputs[p - expected.atPos]'h).message := by
  obtain ⟨_, _, _, _, slots⟩ := line.storage inj le ev
  obtain ⟨h, _, outcome⟩ := slots p lo hi
  refine ⟨Nat.le_trans ev.atInRange lo, ev.lastEq, h, ?_⟩
  rcases outcome with ⟨_, same, _⟩ | ⟨_, loss, _⟩
  · exact same
  · rw [kept] at loss
    contradiction

/-- A later page reuses the actual encrypted vector of this report.
The packet end and callback epoch remain those of the original evidence.
No injectivity assumption on the plaintext projection is needed. -/
theorem Timeline.reported_page (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync clock expected inputs batch links acks fact)
    (page : VerifiedPage H d0 (states j)) (kept : (states j).lost expected.segment = none) :
    batch.last = fact.pos ∧
    (∀ current cut, Settle.retainedRelease true true
        ((line.prefixAt i).tenure.epochOf expected.segment) current cut
        expected.atPos expected.lastPos (.decided .admitted) none = true ↔
      (line.prefixAt i).tenure.epochOf expected.segment = current ∧ fact.pos ≤ cut) ∧
    ∀ p, expected.atPos ≤ p → p ≤ expected.lastPos →
      ∃ h : p - expected.atPos < ev.stored.length,
        ((ev.stored[p - expected.atPos]'h).bytes, p) ∈ page.records.zipIdx (page.after + 1) ↔
          page.after < p ∧ p ≤ page.after + page.records.length := by
  refine ⟨ev.sealLast.trans ev.factEnd, ?_, ?_⟩
  · intro current cut
    simp [Settle.retainedRelease, Settle.releases, Settle.endAgrees, ev.factEnd]
  intro p lo hi
  have within : p - expected.atPos < ev.stored.length := by
    rw [ev.stored_length]
    have span := ev.lastEq
    have size := ev.nonempty
    omega
  let ack := ev.toOperationAckBinding p lo hi
  obtain ⟨_, installed⟩ := ack.installed inj
  refine ⟨within, page.record_iff inj (line.prefixAt j).rooted.syncTrace.reachable ?_⟩
  rcases replacement_outcome inj ev.trace.reachable installed (ack.committed inj)
      ack.pos_pos (line.interval le).steps with ⟨same, _⟩ | ⟨_, loss, _⟩
  · have bytes := ev.logMatchesEncrypted (p - expected.atPos) within
    rw [Nat.add_sub_of_le lo] at bytes
    exact same.trans bytes
  · have notLost : (states j).lost (ev.opAt p).seg = none := kept
    rw [notLost] at loss
    contradiction

/-- Two adjacent groups in one segment. At the second reply the first
group still has its original binding. Recovery classifies every position
of the union, even if a declared loss splits the submission. -/
theorem Timeline.linked_recovery (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j k : Nat} (ij : i ≤ j) (jk : j ≤ k)
    {next : AppendExpectationModel D} {ys : List (_root_.Logkeeper.Plain.Input M C)}
    {second : BatchSeal D} {us vs : List (BatchSeal D)}
    {left right : List (SignedAcceptance D)} {clock : Nat → Int} {f h : Fact Nat}
    (a : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync clock expected inputs batch us left f)
    (b : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states j)
      (line.prefixAt j).tenure (line.prefixAt j).sync clock next ys second vs right h)
    (same : next.segment = expected.segment) (adjacent : next.atPos = expected.lastPos + 1) :
    b.gen = a.gen ∧
    (line.prefixAt j).tenure.epochOf next.segment = (line.prefixAt i).tenure.epochOf expected.segment ∧
    second.previousLast = batch.last ∧ second.previous = batch.chain ∧
    ∀ p, expected.atPos ≤ p → p ≤ next.lastPos →
      (history (states k) p = (states j).log expected.segment p ∧
        ∀ loss, (states k).lost expected.segment = some loss → p ≤ loss.through) ∨
      ∃ loss, (states k).lost expected.segment = some loss ∧ loss.through < p ∧
        (states k).head = .done ∧ (states k).frontier = loss.through := by
  obtain ⟨gen, epoch, span, link⟩ := a.linked_continuation b inj (line.interval ij) same adjacent
  refine ⟨gen, epoch, span, link, ?_⟩
  intro p lo hi
  by_cases inside : p ≤ expected.lastPos
  · let ack := (a.toOperationAckBinding p lo inside).liftContinuation inj (line.interval ij)
    obtain ⟨_, installed⟩ := ack.installed inj
    exact replacement_outcome inj ack.trace.reachable installed (ack.committed inj)
      ack.pos_pos (line.interval jk).steps
  · let ack := b.toOperationAckBinding p (by omega) hi
    obtain ⟨_, installed⟩ := ack.installed inj
    rw [← same]
    exact replacement_outcome inj ack.trace.reachable installed (ack.committed inj)
      ack.pos_pos (line.interval jk).steps

/-- Use the pre-reply expectation of this call. A later vote may cover
more slots, but none beyond the original packet belongs to this call. -/
theorem Timeline.routed_packet (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {stepTime : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync stepTime expected inputs batch links acks fact)
    (route : Nat → Option (AppendExpectationModel D)) (guardAt : Nat → Option Writer.Guard)
    {call : Nat} (sent : route call = some expected) (p : Nat) :
    let wf := (line.prefixAt i).tenure
    let attempt : Writer.AppendAttempt := ⟨call, wf.writerKey ev.gen.writer,
      wf.epochOf expected.segment, expected.atPos⟩
    ((line.prefixAt j).terminal inj route guardAt).appended attempt p ↔
      expected.atPos ≤ p ∧ p ≤ expected.lastPos := by
  constructor
  · rintro ⟨e, found, _, upper, lower, _⟩
    have same := Option.some.inj (found.symm.trans sent)
    subst e
    exact ⟨lower, upper⟩
  · rintro ⟨lo, hi⟩
    let ack := ev.toOperationAckBinding p lo hi
    let run := line.interval le
    let later := ack.liftContinuation inj run
    obtain ⟨ti, installed⟩ := ack.installed inj
    refine ⟨expected, sent, rfl, hi, lo, ti, ev.gen, run.steps.keeps_installed installed,
      ?_, run.tenureExtends.keepsEpoch _ _ installed, later.hasGen, later.inRange, later.committed inj⟩
    exact (run.tenureExtends.keepsOwner _ _ installed).trans
      ((line.prefixAt i).tenure.ownerMatchesGenesis _ _ ev.gen installed ev.hasGen)

/-- The writer fact ends at this packet even when a vote or takeover
covers more. The packet identity check remains essential at that cover.
A missing settlement read is pending, even when the end is admissible. -/
theorem Timeline.packet_settlement (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {stepTime : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync stepTime expected inputs batch links acks fact)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option Writer.Guard)
    {claim : Writer.Claim} (won : ((line.prefixAt j).terminal inj route guardAt).claimed claim)
    (later : (line.prefixAt i).tenure.epochOf expected.segment < claim.epoch) :
    let verdict := fun own => Settle.readVerdict (some (_root_.Logkeeper.Settlement.Append.settle
      (.installed (.read claim.cover expected.atPos expected.lastPos own))))
    expected.lastPos = fact.pos ∧ fact.pos ≤ claim.cover ∧
    verdict true = .decided .admitted ∧
    Settle.endAgrees (verdict true) none false expected.atPos expected.lastPos claim.cover = true ∧
    verdict false = .decided .corrupted ∧
    Settle.endAgrees (verdict false) none false expected.atPos expected.lastPos claim.cover = false ∧
    Settle.readVerdict none = .pending := by
  have first : expected.atPos ≤ expected.lastPos := by
    have size := ev.nonempty
    have last := ev.lastEq
    omega
  let binding := ev.toOperationAckBinding expected.lastPos first (Nat.le_refl _)
  have recorded := (binding.export_continuation inj (line.interval le) id).1
  have bound : fact.pos ≤ claim.cover := Writer.Safety.acks_survive_takeover
    ((line.prefixAt j).terminal inj route guardAt).toFencedLog (claim := claim)
    (owner := (line.prefixAt i).tenure.writerKey ev.gen.writer)
    (epoch := (line.prefixAt i).tenure.epochOf expected.segment) won later recorded
  have last := Nat.le_trans (Nat.le_of_eq ev.factEnd) bound
  have start := Nat.le_trans first last
  have cut (own : Bool) : _root_.Logkeeper.Settlement.Append.CutEnd.read
      claim.cover expected.atPos expected.lastPos own = .covers own := by
    rw [_root_.Logkeeper.Settlement.Append.CutEnd.read, ite_eq_right (Nat.not_lt_of_ge start),
      ite_eq_right (Nat.not_lt_of_ge last)]
  dsimp only
  rw [cut true, cut false]
  exact ⟨ev.factEnd, bound, rfl, decide_eq_true last, rfl, rfl, rfl⟩

/-- Classify the actual claim without a supplied epoch comparison.
An opener already installed at send time need not be a replacement.
A new opener covers the packet even if observation was cancelled, but
cannot release the old callback even on an exact admitted read. -/
theorem Timeline.replacement_claim (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {stepTime : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync stepTime expected inputs batch links acks fact)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option Writer.Guard)
    {claim : Writer.Claim} (won : ((line.prefixAt j).terminal inj route guardAt).claimed claim) :
    ∃ opener, (line.prefixAt j).tenure.opener claim.epoch = some opener ∧
      ((∃ t, (states i).installed opener = some t) ∨
       ((line.prefixAt i).tenure.epochOf expected.segment < claim.epoch ∧
        expected.lastPos ≤ claim.cover ∧
        Settle.retainedRelease true true ((line.prefixAt i).tenure.epochOf expected.segment)
          claim.epoch claim.cover expected.atPos expected.lastPos (.decided .admitted) none = false)) := by
  have original := won
  obtain ⟨opener, _, named, _⟩ := original
  have opens : (line.prefixAt j).tenure.opener claim.epoch = some opener := named
  refine ⟨opener, opens, ?_⟩
  cases fresh : (states i).installed opener with
  | some t => exact .inl ⟨t, rfl⟩
  | none =>
    have first : expected.atPos ≤ expected.lastPos := by
      have size := ev.nonempty
      have last := ev.lastEq
      omega
    obtain ⟨t, installed⟩ := (ev.toOperationAckBinding expected.lastPos first (Nat.le_refl _)).installed inj
    have sent : (states i).installed expected.segment = some t := installed
    have epoch := ((line.prefixAt j).tenure.opener_installed _ _ opens).2
    have starts : (line.prefixAt j).tenure.opener ((line.prefixAt j).tenure.epochOf opener) = some opener := by
      rw [epoch]
      exact opens
    have later := installed_before_opening inj ev.trace.reachable (line.interval le).steps
      (line.prefixAt j).tenure sent fresh starts
    rw [epoch, (line.interval le).tenureExtends.keepsEpoch _ _ sent] at later
    obtain ⟨packet, cover, _⟩ := line.packet_settlement inj le ev route guardAt won later
    refine .inr ⟨later, Nat.le_trans (Nat.le_of_eq packet) cover, ?_⟩
    cases ok : Settle.retainedRelease true true ((line.prefixAt i).tenure.epochOf expected.segment)
        claim.epoch claim.cover expected.atPos expected.lastPos (.decided .admitted) none with
    | false => rfl
    | true => exact False.elim (Nat.ne_of_lt later (Settle.retained_verified_admitted ok).1)

section Physical

open _root_.Logkeeper.Keeper.DoubleBuffer (Barriers Flight Queue Queue.initial Reach Step frameEnd learned reach_inv)
open _root_.Logkeeper.Ideal.WalNamespace (Segment interval_scan openInterval recover successorEnd)
open _root_.Logkeeper.Ideal.WalRestart

/-- The selected active file comes from the manifest-relative interval.
File sync and directory sync are the successful publication case. No independent
name, scan result or promise of a successful open is needed.
The singleton projection is used only after all predecessor checks. -/
theorem interval_open {State : Type} (cut : Nat) (images : List Nat)
    (files : List (Segment State)) (f : Segment State) (index : Nat) :
    let scan := openInterval cut images (files ++ [f])
    (scan.bind fun _ => Receipt.reopen (cut + 1 + files.length) f true true index) =
      scan.map (fun _ => Receipt.bodyAt f.codec f.disk index 24) := by
  dsimp only
  cases h : openInterval cut images (files ++ [f]) with
  | none => rfl
  | some notes =>
    have tail (prior : List (Segment State)) (start : Nat) {opened : List Nat}
        (ok : recover start (prior ++ [f]) = some opened) :
        ∃ ns, recover (start + prior.length) [f] = some ns := by
      induction prior generalizing start opened with
      | nil => exact ⟨opened, ok⟩
      | cons g rest ih =>
        rw [List.cons_append, recover] at ok
        split at ok
        · cases scan : physical g.codec (successorEnd (rest ++ [f])) g.machine g.disk with
          | none => simp [scan] at ok
          | some read =>
            have nonempty : (rest ++ [f]).isEmpty = false := by simp
            simp only [scan, Option.bind_some, nonempty, Bool.false_eq_true, ite_false] at ok
            obtain ⟨ns, found, _⟩ := Option.map_eq_some_iff.mp ok
            rw [List.length_cons, ← Nat.add_assoc, Nat.add_right_comm]
            exact ih (start + 1) found
        · contradiction
    obtain ⟨_, finalScan⟩ := tail files (cut + 1) (interval_scan h)
    simp [Receipt.reopen_active, finalScan]

/-- Even a successful manifest scan cannot expose a ticket if either
publication barrier failed. The scan itself need not have succeeded. -/
theorem interval_barrier_failed {State : Type} (cut : Nat) (images : List Nat)
    (files : List (Segment State)) (f : Segment State) (index : Nat)
    (syncOk directory : Bool) (lost : syncOk = false ∨ directory = false) :
    let scan := openInterval cut images (files ++ [f])
    (scan.bind fun _ => Receipt.reopen (cut + 1 + files.length) f syncOk directory index) = none := by
  dsimp only
  cases openInterval cut images (files ++ [f]) <;>
    simp [Receipt.barrier_failed _ f index syncOk directory lost]

/-- Count actual publication intervals, including repeated entries if there were any.
The slot's current dependency can already refer to a different push. -/
def ticketReleases (q : Queue) (index : Nat) : Nat :=
  (q.receipts.filter fun r => decide (r.1 ≤ index ∧ index < r.2.1)).length

private theorem ticket_count {q : Queue} (reach : Reach q) (index : Nat) :
    ticketReleases q index = if index < q.durable then 1 else 0 := by
  induction reach with
  | initial | fresh => simp [ticketReleases, Queue.initial]
  | @step q _ reach step ih =>
    cases step with
    | decide | detach | syncFails => exact ih
    | syncOk t g staged _ _ =>
      have advance := ((reach_inv reach).frontier_ok t staged).1
      unfold ticketReleases at ih ⊢
      dsimp only
      rw [List.filter_cons]
      by_cases old : index < q.durable
      · rw [decide_eq_false (by omega : ¬ (q.durable ≤ index ∧ index < t))]
        simp only [Bool.false_eq_true, ite_false, ih, ite_eq_left old, ite_eq_left (Nat.lt_trans old advance)]
      · by_cases inside : index < t
        · rw [decide_eq_true (by omega : q.durable ≤ index ∧ index < t)]
          simp only [ite_true, List.length_cons, ih, ite_eq_right old, ite_eq_left inside]
        · rw [decide_eq_false (by omega : ¬ (q.durable ≤ index ∧ index < t))]
          simp only [Bool.false_eq_true, ite_false, ih, ite_eq_right old, ite_eq_right inside]

/-- The selected flight retains both identity lookups and the original bytes.
Delivery and the current value of the slot are immaterial. -/
def releasedTicket (q : Queue) (index : Nat) (sent : List UInt8) : Prop :=
  index < q.durable ∧ ticketReleases q index = 1 ∧
  ∃ start cut g, (start, cut, g) ∈ q.receipts ∧ g.origin = q.origin ∧
    Barriers g ∧ start ≤ index ∧ index < cut ∧ g.visible[index - start]? = some sent

/-- Partition a real push, including detached, failed and cancelled waits.
An outstanding dependency can be covered by a newer ticket, never by
a receipt for an earlier occupant of the slot. -/
theorem ticket_transfer {slot index : Nat} {sent : List UInt8} {q : Queue}
    (ordered : _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered slot sent index q) :
    (ticketReleases q index = 0 ∧ q.durable ≤ index ∧ index < q.ids slot ∧
      ∀ delivered, learned q (index + 1) delivered = none) ∨
    releasedTicket q index sent := by
  have reach := ordered.position.1
  have count := ticket_count reach index
  by_cases published : index < q.durable
  · obtain ⟨start, cut, g, mem, origin, bars, lo, hi, bytes⟩ := ordered.published_body published
    exact Or.inr ⟨published, count.trans (ite_eq_left published), start, cut, g, mem, origin, bars, lo, hi,
      by rw [bars.2.2]; exact bytes⟩
  · have recorded : (slot, index + 1) ∈ q.log := by
      clear count reach published
      induction ordered with
      | push q _ _ atPush => simp [atPush]
      | later _ step ih =>
        cases step with
        | decide => exact List.mem_cons_of_mem _ ih
        | detach | syncOk | syncFails => exact ih
    have dep := ((reach_inv reach).covers slot (index + 1) recorded).resolve_left published
    refine Or.inl ⟨count.trans (ite_eq_right published), Nat.le_of_not_lt published, dep, ?_⟩
    intro delivered
    have short : ¬ index + 1 ≤ q.durable := published
    cases failed : q.failed <;>
      simp [learned, _root_.Logkeeper.Keeper.GroupCommit.waitForTicket, failed, short]

/-- Two actual pushes reuse the slot. Neither disappearance of the first
slot value nor failure of the worker constitutes release. -/
theorem reused_slot_control (first second : List UInt8) :
    ∃ q : Queue, _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered 7 first 0 q ∧ _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered 7 second 1 q ∧
      q.ids 7 = 2 ∧ q.failed = true ∧ ticketReleases q 0 = 0 ∧ ticketReleases q 1 = 0 := by
  let a := { Queue.initial with
    latest := 1
    ids := _root_.Logkeeper.Keeper.GroupCommit.pushTicket Queue.initial.ids 7 1
    log := [(7, 1)]
    pending := [first] }
  have one : _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered 7 first 0 a := .push Queue.initial .initial rfl rfl
  let b := { a with
    latest := 2
    ids := _root_.Logkeeper.Keeper.GroupCommit.pushTicket a.ids 7 2
    log := (7, 2) :: a.log
    pending := a.pending ++ [second] }
  have two : _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered 7 second 1 b := .push a one.position.1 rfl rfl
  have both : _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered 7 first 0 b := .later one (.decide a 7 second rfl)
  let c := { b with frontier := some 2, flight := b.pending, pending := [] }
  have detach : _root_.Logkeeper.Keeper.DoubleBuffer.Step b c := .detach b rfl rfl (Nat.zero_lt_succ 1)
  exact ⟨{ c with failed := true }, .later (.later both detach) (.syncFails c 2 rfl),
    .later (.later two detach) (.syncFails c 2 rfl), rfl, rfl, rfl, rfl⟩

/-- The claimant supplies the original Accepted event through the decoder.
A release determines the recovered bytes even if the waiter never ran.
Without release the physical tail remains open. Refusal to open remains possible.
Replacement covers the acknowledged packet independently of this local ticket. -/
theorem Timeline.replayed_before_replacement (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {stepTime : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync stepTime expected inputs batch links acks fact)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option Writer.Guard)
    {claim : Writer.Claim} (won : ((line.prefixAt j).terminal inj route guardAt).claimed claim)
    {State : Type} {q : Queue} (f : Segment State)
    (cut : Nat) (images : List Nat) (files : List (Segment State))
    {priorTickets initialEnd n : Nat} {sentBody : List UInt8} {prior : List Nat}
    (ordered : _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered fact.seg sentBody (priorTickets + n) q)
    (earlier : Frames (_root_.Logkeeper.WalPrefix.readTicket f.codec f.old) 24 prior initialEnd)
    (extent : frameEnd initialEnd (_root_.Logkeeper.Keeper.DoubleBuffer.Receipt.bodies q priorTickets) (q.durable - priorTickets) ≤ f.codec.extent)
    (writes : Receipt.Writes q priorTickets initialEnd f.codec f.old)
    (power : PowerLoss f.old f.disk (frameEnd initialEnd (_root_.Logkeeper.Keeper.DoubleBuffer.Receipt.bodies q priorTickets) (q.durable - priorTickets)))
    (accepted : List UInt8 → List (Nat × BatchSeal D))
    (sent : (fact.seg, batch) ∈ accepted sentBody) :
    let x : Receipt.Claim fact.seg batch := ⟨expected, ev.receipt_bound⟩
    let scan := openInterval cut images (files ++ [f])
    let opened := scan.bind fun _ => Receipt.reopen (cut + 1 + files.length) f true true (prior.length + n)
    (∃ opener, (line.prefixAt j).tenure.opener claim.epoch = some opener ∧
      ((∃ t, (states i).installed opener = some t) ∨
       ((line.prefixAt i).tenure.epochOf expected.segment < claim.epoch ∧
        expected.lastPos ≤ claim.cover ∧
        Settle.retainedRelease true true ((line.prefixAt i).tenure.epochOf expected.segment)
          claim.epoch claim.cover expected.atPos expected.lastPos (.decided .admitted) none = false))) ∧
    ((ticketReleases q (priorTickets + n) = 0 ∧ q.durable ≤ priorTickets + n ∧
      priorTickets + n < q.ids fact.seg ∧
      ∀ delivered, learned q (priorTickets + n + 1) delivered = none) ∨
    (releasedTicket q (priorTickets + n) sentBody ∧
    (∀ (start stop : Nat) (g : Flight), (start, stop, g) ∈ q.receipts → start ≤ priorTickets + n →
      priorTickets + n < stop → Barriers g → g.generation = f.codec.generation) ∧
    (∀ bytes, opened = some (some bytes) → (fact.seg, batch) ∈ accepted bytes) ∧
    Receipt.reload true none sentBody x opened =
      scan.map (fun _ => some (Receipt.read true x)) ∧
    (∀ recovered, Receipt.reload true none sentBody x opened = some (some recovered) →
      recovered = Receipt.read true x ∧
      ∀ end_ epoch,
        Settle.retainedRelease true true epoch epoch end_
          recovered.atPos recovered.lastPos (.decided .excluded) (some end_) = false ∧
        ∀ reports : List Bool,
          (Settle.observePacket true (Settle.retainPacket
            (reports.foldl Settle.retainPacket (Settle.observePacket false [true])) true)).all
              (fun verified => Settle.retainedRelease verified true epoch epoch end_
                recovered.atPos recovered.lastPos (.decided .excluded) (some end_)) = false))) := by
  let x : Receipt.Claim fact.seg batch := ⟨expected, ev.receipt_bound⟩
  let scan := openInterval cut images (files ++ [f])
  let opened := scan.bind fun _ => Receipt.reopen (cut + 1 + files.length) f true true (prior.length + n)
  refine ⟨line.replacement_claim inj le ev route guardAt won, ?_⟩
  rcases ticket_transfer ordered with pending | published
  · exact Or.inl pending
  have released := published.1
  have exactBody := (Receipt.ticket_reload (expected := cut + 1 + files.length)
    f ordered earlier extent writes power released false x).2.1
  have physical : opened = scan.map (fun _ => some sentBody) := by
    have atEnd := interval_open cut images files f (prior.length + n)
    rw [exactBody] at atEnd
    exact atEnd
  have ticket : Receipt.reload true none sentBody x opened =
      scan.map (fun _ => some (Receipt.read true x)) := by
    rw [Receipt.reload_completion, physical]
    cases scan <;> simp [Receipt.publication, _root_.Logkeeper.Catalog.Factors.publish]
  refine Or.inr ⟨published, ?_, ?_, ticket, ?_⟩
  · intro start stop g mem _ hi bars
    obtain ⟨pinned, groups⟩ := writes.2
    have named := (groups start stop g mem (by omega)).1
    rw [bars.1.1.1] at named
    exact congrArg Prod.fst (Option.some.inj named)
  · intro bytes found
    change opened = some (some bytes) at found
    rw [physical] at found
    cases h : scan <;> simp [h] at found
    subst bytes
    exact sent
  · intro recovered found
    change Receipt.reload true none sentBody x opened = some (some recovered) at found
    rw [ticket] at found
    cases h : scan <;> simp [h] at found
    refine ⟨found.symm, ?_⟩
    intro end_ epoch
    refine ⟨by simp [Settle.retainedRelease], ?_⟩
    intro reports
    have restored := Settle.restored_verified reports end_ recovered.atPos recovered.lastPos
      epoch epoch (.decided .excluded) (some end_)
    rw [restored.1]
    simp [Settle.retainedRelease]

end Physical

/-- The suffix counts records after the caller, including controls. A split
before the last packet cannot be opened by that packet's writer fact.
The original voter tickets and the replacement opening use one position. -/
theorem Timeline.replacedMember (line : Timeline H d0 key states)
    (inj : ChainInjective H)
    {i j k T p remaining : Nat} {links : List (BatchSeal D)} {votes : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync clock expected inputs batch links votes fact)
    (endpoint : fact.pos = p + remaining)
    (before : i ≤ j) (hot : (states j).head = .hot T) (changed : expected.segment ≠ T)
    (later : j ≤ k) :
    remaining < inputs.length ↔
      ∃ index : Fin inputs.length, expected.atPos + index.val = p ∧
        (∀ other : Fin inputs.length, expected.atPos + other.val = p → other = index) ∧
        fact.pos = batch.last ∧
        (∃ cut, (states j).sealed expected.segment = some cut ∧
          (states k).sealed expected.segment = some cut ∧ batch.last ≤ cut.E ∧ cut.E ≤ (states j).frontier) ∧
        history (states k) p = sealPayload p (inputs[index.val]'index.isLt).message ∧
        (∀ a ∈ votes, a.keeper ∈ ev.gen.members ∧ ∃ time,
          (line.prefixAt i).sync ⟨expected.segment, p, chainTo H d0 ((states i).log expected.segment) p⟩
            a.keeper = some time ∧ time < fact.time) ∧
        ∃ path, _root_.Logkeeper.Plain.Path.Verifies (RunHash.all plainHash) authentic
          ⟨ev.gen.writer, expected.segment, ev.gen.base⟩ batch p (inputs[index.val]'index.isLt).commitment path := by
  have endAt := ev.factEnd.trans endpoint
  have width := ev.lastEq
  constructor
  · intro fits
    let index : Fin inputs.length := ⟨p - expected.atPos, by omega⟩
    have position : expected.atPos + index.val = p := by
      dsimp [index]
      omega
    have lo : expected.atPos ≤ p := by omega
    have hi : p ≤ expected.lastPos := by omega
    have ended := ev.sealLast
    have started := ev.sealPrevLast
    have positive : 0 < expected.atPos :=
      (ev.toOperationAckBinding expected.atPos (Nat.le_refl _) (Nat.le_trans lo hi)).pos_pos
    obtain ⟨_, cut, frontier, packet⟩ := ev.installed_packet inj (line.interval before) hot changed
    obtain ⟨_, bytes⟩ := Logkeeper.installedRecord inj packet lo hi
    obtain ⟨retained, kept⟩ := (line.interval later).installed_prefix inj
      (line.prefixAt j).rooted.syncTrace.reachable packet.hs (p := p) (by omega)
      (Nat.le_trans hi packet.inCut)
    obtain ⟨_, path, verified⟩ := packetPath (plainHash := plainHash) (authentic := authentic)
      (header := ⟨ev.gen.writer, expected.segment, ev.gen.base⟩)
      (commits := inputs.map _root_.Logkeeper.Plain.Input.commitment) (start := expected.atPos)
      (by omega) ev.seal_span_valid ev.sealAuthentic (by rw [List.length_map]; omega)
      (by have := ev.maxRecords; omega) (ev.expectedPlainRoot.symm.trans ev.sealPlainRoot.symm)
      lo (Nat.le_trans hi (Nat.le_of_eq ended.symm))
    rw [List.getElem_map] at verified
    exact ⟨index, position, fun other same => Fin.ext (by omega), ev.factEnd.symm.trans ended.symm,
      ⟨cut, packet.hs, retained, Nat.le_trans (Nat.le_of_eq ended) packet.inCut, frontier⟩,
      kept.trans bytes, fun a ha => evidenceVoter inj ev ha lo hi, path, verified⟩
  · rintro ⟨index, position, _⟩
    have := index.isLt
    omega

/-- Independent replay has no sender vector. A page is an actual read,
    separate from existence of a checkpoint. Pass the certified commitment
    to the partial opener even when opening will fail. -/
theorem Timeline.openPagePosition (line : Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    {S : Nat} {commits : List C}
    (hs : (states i).sealed S = some sr) (_hg : (states i).gen S = some g)
    (covered : batch.last ≤ sr.E) (accepted : batch.Accepted H d0 g.base ((states i).log S))
    (signed : authentic g.writer S batch)
    (size : commits.length = batch.last - batch.previousLast)
    (limit : batch.last - batch.previousLast ≤ 4096)
    (root : _root_.Logkeeper.Plain.merkle plainHash
      ((_root_.Logkeeper.Plain.atPositions (batch.previousLast + 1) commits).map
        (fun e => plainHash (.leaf e.1 e.2))) = batch.plainRoot)
    (page : VerifiedPage H d0 (states j)) (k : Nat) (inside : k < page.records.length)
    (lo : batch.previousLast + 1 ≤ page.after + k + 1)
    (hi : page.after + k + 1 ≤ batch.last)
    (openAt : Nat → Nat → R → C → Option M) :
    let p := page.after + k + 1
    let n := p - (batch.previousLast + 1)
    ∃ (h : n < commits.length) (path : _root_.Logkeeper.Plain.Path.Witness D),
      _root_.Logkeeper.Plain.Path.Verifies (RunHash.all plainHash) authentic ⟨g.writer, S, g.base⟩
        batch p (commits[n]'h) path ∧
      openAt S p page.records[k] (commits[n]'h) =
        openAt S p ((states i).log S p) (commits[n]'h) := by
  intro p n
  obtain ⟨h, path, verified⟩ := packetPath (plainHash := plainHash) (authentic := authentic)
    (header := ⟨g.writer, S, g.base⟩) rfl accepted.1 signed size limit root lo hi
  have same := ((line.interval le).installed_prefix inj
    (line.prefixAt i).rooted.syncTrace.reachable hs (p := page.after + k + 1) (Nat.succ_pos _)
    (Nat.le_trans hi covered)).2
  rw [(page_record_committed inj (line.prefixAt j).rooted.syncTrace.reachable page k inside).1] at same
  exact ⟨h, path, verified, congrArg (fun bytes => openAt S p bytes (commits[n]'h)) same⟩

end Packet

section AppendClock

open _root_.Logkeeper.DurableTime

/-- The witness rows of an `RTE` or `RTZ` record store the original through position and the widened lower and
offline sample upper. Only the first two fields enter deadline decisions. -/
def reloadFloor (wire : Nat × Int × Int) : Option (Nat × Int) :=
  if wire.2.1 ≤ wire.2.2 then some (wire.1, wire.2.1) else none

/-- The fault rank travels with the signed group. Reload preserves its
position and every subsequent maximum, including a future deadline tie.
The physical conclusion is about round completion only. -/
theorem append_floor_reload (r : IdleAppendRound) (through : Nat)
    {members : List Nat} {signedAt : Answer → Int} {bad : Nat → Bool}
    {origin finished : Int} {floor : ClockBounds} {lo : SafeLowerBound}
    (sel : SelectedAnswers members r.answers 0 r.faulty)
    (round : BoundedRound members r.answers 0 signedAt bad r.faulty origin finished)
    (derived : deriveAppendLower? r.answers r.faulty floor = some lo)
    (sampleHi : Int) :
    let wire := (through, lo.atUs, max sampleHi lo.atUs)
    reloadFloor wire = some (through, lo.atUs) ∧ lo.atUs ≤ finished ∧
    ∀ future : List Int, ∀ deadline : Int,
      ((reloadFloor wire).map (fun x => decide (deadline ≤ future.foldl max x.2))) =
        some (decide (deadline ≤ future.foldl max lo.atUs)) := by
  have sound := (deriveAppendLower_sound sel round derived).1
  simp [reloadFloor, sound, Int.le_max_right]

/-- Same signed times, different assumed fault budgets. With one fast
member a deadline at 11 must not be discharged from the high reading. -/
example :
    let answers : List Answer := [⟨1, 0, 10, .exact⟩, ⟨2, 0, 12, .exact⟩]
    roundEarliestEnd? answers 1 .exact = some 10 ∧
    roundEarliestEnd? answers 0 .exact = some 12 := by decide

end AppendClock

end RTDB.Log.Logkeeper
