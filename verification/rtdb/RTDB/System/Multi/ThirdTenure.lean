import RTDB.Log.Contract
import Logkeeper.Ideal.RepeatedFence
import Logkeeper.ControlPackets
import Logkeeper.PhysicalRetirement
import RTDB.System.Compose.ClaimRefinement
import RTDB.System.Multi.SuccessorRun

set_option autoImplicit false

namespace RTDB.System.Multi.ThirdTenure

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open SuccessorRun (liveGen)
open HistoryA (votes)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

abbrev Keeper (R : Type) := Sys Nat Nat R Nat

variable {R : Type} {s : Keeper R} {n : Nat}

/-- A quiet, acknowledged tip with two surviving holders. No responses,
fence certificate, seal, register observation or successor are supplied. -/
structure Input (s : Keeper R) (n : Nat) : Prop where
  reached : Reachable HistoryA.hash [] s
  hot : s.head = .hot 2
  version : s.ver = 2
  header : s.gen 2 = some liveGen
  tip : s.wlen 2 = n
  counted : s.wcommit 2 = n
  ack : Acked s 2 n
  free : s.inv 2 = none
  left : s.Present 1 2
  right : s.Present 2 2
  first : s.acc 1 2 = n
  second : s.acc 2 2 = n
  fresh : s.gen 3 = none
  absent : s.keys 3 = .absent
  unused : 3 ∉ s.drawn
  prior : ∃ wf : WriterFaithfulTenure s, wf.writerKey = id ∧
    ∀ i t, s.installed i = some t → wf.epochOf i < 3

theorem roundInput (h : Input s n) : RepeatedFence.Input HistoryA.hash [] s 2 2 n :=
  ⟨h.reached, h.hot, ⟨liveGen, h.header, rfl⟩, h.tip, h.ack, h.free,
    h.left, h.right, h.first, h.second⟩

def collected (s : Keeper R) := RepeatedFence.collected s 2 2

def installed (s : Keeper R) (n : Nat) :=
  Successor.installed (collected s) 2 3 n 49 3 3 votes

theorem collect (h : Input s n) : Steps HistoryA.hash [] s (collected s) :=
  RepeatedFence.collect (roundInput h)

private theorem voters {P : Nat → Prop} (one : P 1) (two : P 2) :
    ∀ k ∈ [1,2,3], votes k = true → P k := by
  intro k _ h
  unfold votes at h
  rcases of_decide_eq_true h with rfl | rfl
  · exact one
  · exact two

theorem guards (h : Input s n) :
    Cert (collected s) 2 votes n ∧ Replicated (collected s) 2 n :=
  RepeatedFence.guards HistoryA.inj (roundInput h)

theorem path (h : Input s n) : Steps HistoryA.hash [] s (installed s n) :=
  (RepeatedFence.successor 49 3 3 HistoryA.inj (roundInput h) h.fresh h.absent h.unused).1

theorem opened (h : Input s n) :
    _root_.Logkeeper.HotPublication.Opened HistoryA.hash [] (installed s n) 2 3 n 3 3 := by
  have ver : (collected s).ver = 2 := h.version
  have a := _root_.Logkeeper.HotPublication.publish (T := 3) 49 3 3 HistoryA.inj
    ((collect h).reachable h.reached) h.hot (guards h).1 (guards h).2 h.fresh h.absent h.unused
    (by rw [ver]; decide)
  rw [ver] at a
  exact a

/-- Neither trimming old bytes nor collecting responses renumbers installs. -/
def retain {t : Keeper R} (wf : WriterFaithfulTenure s)
    (times : t.installed = s.installed) (gens : t.gen = s.gen) : WriterFaithfulTenure t where
  ownerOf := wf.ownerOf
  epochOf := wf.epochOf
  opener := wf.opener
  opener_installed := by rw [times]; exact wf.opener_installed
  segment_in_tenure := by rw [times]; exact wf.segment_in_tenure
  epoch_order := by rw [times]; exact wf.epoch_order
  writerKey := wf.writerKey
  writerKeyInjective := wf.writerKeyInjective
  ownerMatchesGenesis := by rw [times, gens]; exact wf.ownerMatchesGenesis

/-- Preserve the chosen predecessor partition across the actual collection
and seal. A later consumer may supply the partition of its own trace. -/
theorem tenurePath (h : Input s n) (old : WriterFaithfulTenure s) (key : old.writerKey = id)
    (strict : ∀ i t, s.installed i = some t → old.epochOf i < 3) :
    ∃ wf : WriterFaithfulTenure (installed s n),
      TenureHistorySteps HistoryA.hash [] s old (installed s n) wf ∧
      wf.writerKey = id ∧ wf.epochOf 3 = 3 ∧ wf.opener 3 = some 3 ∧ wf.ownerOf 3 = 3 := by
  obtain ⟨prior, round⟩ := RepeatedFence.collect_history HistoryA.inj (roundInput h) old
  have above : ∀ i t, (collected s).installed i = some t → prior.epochOf i < 3 := by
    intro i t active
    rw [round.extends.keepsEpoch i t active]
    exact strict i t active
  obtain ⟨wf, install, epoch, opener, owner⟩ := Successor.takeover (T := 3) 49 3 3 HistoryA.inj
    ((collect h).reachable h.reached) h.hot (guards h).1 (guards h).2 h.fresh h.absent h.unused
    prior 3 above
  have path := round.trans install
  exact ⟨wf, path, path.extends.sameWriterKey.trans key, epoch, opener,
    owner.trans (congrFun (round.extends.sameWriterKey.trans key) 3)⟩

theorem tenure (h : Input s n) :
    ∃ wf : WriterFaithfulTenure (installed s n), wf.epochOf 3 = 3 ∧
      wf.opener 3 = some 3 ∧ wf.ownerOf 3 = 3 := by
  obtain ⟨old, key, strict⟩ := h.prior
  obtain ⟨wf, _, _, props⟩ := tenurePath h old key strict
  exact ⟨wf, props⟩

/-- All future tenures keep the original tip fact and logical prefix.
The quorum predicate below the base does not imply a physical copy there. -/
theorem predecessor (h : Input s n) {t : Keeper R}
    (later : Steps HistoryA.hash [] (installed s n) t) :
    (∀ p, Committed t 2 p ↔ p ≤ n) ∧ Acked t 2 n ∧
    Agree (history t) (history s) n ∧ n ≤ t.frontier ∧
    (∀ f ∈ s.facts, f ∈ t.facts) :=
  (RepeatedFence.successor 49 3 3 HistoryA.inj (roundInput h)
    h.fresh h.absent h.unused).2.2.2 t later

theorem excluded (h : Input s n) {t : Keeper R} {p : Nat}
    (later : Steps HistoryA.hash [] (installed s n) t) (commit : Committed t 2 p) : p ≤ n :=
  ((predecessor h later).1 p).mp commit

theorem anchor (h : Input s n) {cut : Nat} (behind : cut < n) :
    (installed s n).frontier = n ∧
    (installed s n).gen 3 = some (Successor.genesis 3 n 49) ∧
    cut + 1 < (Successor.genesis 3 n 49).base ∧
    ∀ p ≤ n, history (installed s n) p = history s p := by
  refine ⟨rfl, rfl, Nat.succ_lt_succ behind, ?_⟩
  intro p bound
  change (if p ≤ n then s.log 2 p else s.log 3 p) = history s p
  simp [history, h.hot, bound]

open Compose

theorem claim {V : Type} {backend : Backend V} {d : State backend}
    {apps : DatabaseId → Database.Replica} {db : DatabaseId}
    (h : Input s n) (live : d.nodes 0 = .running 3 apps)
    (follower : (apps db).writer = ⟨.follower, 2, n⟩)
    (ticket : d.nextProposal ≤ maxProposal)
    (turn : SuccessorClaim.Turn) (delivery : SuccessorClaim.Delivery)
    (observed : SuccessorClaim.Observed turn 2 3 3)
    (delivered : delivery db 3 3 turn.nonce = some d.nextProposal) :
    Next d (.replica db 0 (.claim .none none)) (d.applyCommand db ⟨0,3⟩ apps (.claim .none none)) ∧
    SuccessorClaim.Won (installed s n) turn delivery
      (emitted d (.replica db 0 (.claim .none none))) 3 3 3 db ⟨0,3⟩ .none 3 n d.nextProposal := by
  obtain ⟨step, issued, _⟩ := SuccessorClaim.issue (s := d) (id := ⟨0,3⟩) (db := db)
    (v := 2) (a := n) .none live follower (by decide) ticket
  obtain ⟨old, identity, strict⟩ := h.prior
  obtain ⟨wf, _, keys, _, opener, _⟩ := tenurePath h old identity strict
  have key : wf.writerKey 3 = 3 := congrFun keys 3
  have won := (SuccessorClaim.refine_issued (opened h) HistoryA.inj
    ((path h).reachable h.reached) wf opener issued turn delivery observed
    (by rw [key]; exact delivered)).2
  rw [key] at won
  exact ⟨step, won⟩

open _root_.Logkeeper.ControlPackets (Ready report)

def Synchronized (s : Keeper R) (n p : Nat) : Prop :=
  ∃ time, Ready s 3 3 time p (Successor.genesis 3 n 49) votes

theorem initial (h : Input s n) : Synchronized (installed s n) n n := by
  have available : ∀ k, s.gone k 3 = false := by
    intro k
    cases eq : s.gone k 3 with
    | false => rfl
    | true =>
      obtain ⟨_, gen⟩ := (reachable_inv HistoryA.inj h.reached).gone_gen k 3 eq
      rw [h.fresh] at gen
      cases gen
  obtain ⟨time, active⟩ := (opened h).installed
  refine ⟨time, rfl, (opened h).atVersion, active, rfl, ?_, ?_, ?_, ?_,
    ⟨rfl, available 1⟩, ⟨rfl, available 2⟩, rfl, rfl, rfl, rfl, rfl, Nat.le_refl _, Nat.zero_le _⟩
  · change Quorum [1,2,3] votes
    unfold Quorum
    decide
  · exact voters (P := fun k => k = 1 ∨ k = 2) (.inl rfl) (.inr rfl)
  · exact List.mem_cons_self
  · exact List.mem_cons_of_mem _ List.mem_cons_self

/-- The first control and the next data packet use the same rule.
The latter starts with the votes and length of the former. -/
theorem packet {p : Nat} (a : Synchronized s n p) (r : R) (room : p + 1 ≤ n + 49) :
    let t := report s 3 p r votes
    Steps HistoryA.hash [] s t ∧ Synchronized t n (p+1) ∧
    Committed t 3 (p+1) ∧ Acked t 3 (p+1) ∧
    t.log 3 (p+1) = r ∧ history t (p+1) = r := by
  intro t
  obtain ⟨time, h⟩ := a
  obtain ⟨w, x, y, committed, _, z, _, ack⟩ := h.packet HistoryA.hash [] r room
  have hot : t.head = .hot 3 := h.hot
  refine ⟨.tail (.tail (.tail (.tail .refl w) x) y) z, ⟨time, h.advance r⟩,
    committed, ⟨_, ack⟩, h.slot r, ?_⟩
  unfold history
  rw [hot]
  exact h.slot r

open _root_.Logkeeper.Composition.Published (removeSegment trimMember)
open SuccessorRun (through15)

/-- The retirement path supplies reachability. Trimming voter one through
the checkpoint leaves the acknowledged suffix on both live voters. -/
theorem survivors (row : Nat → R) (first data : R) (suffix : Nat → R)
    (run : Steps HistoryA.hash [] (through15 row first data suffix)
      (removeSegment (trimMember (through15 row first data suffix) 1 2 11) 1)) :
    Input (removeSegment (trimMember (through15 row first data suffix) 1 2 11) 1) 15 := by
  let old := ((SuccessorRun.line row first data suffix).prefixAt 6).tenure
  let t := removeSegment (trimMember (through15 row first data suffix) 1 2 11) 1
  refine ⟨run.reachable (SuccessorRun.reachable15 row first data suffix), rfl, rfl,
    rfl, rfl, rfl, ?_, rfl, ⟨rfl,rfl⟩, ⟨rfl,rfl⟩, rfl, rfl, rfl, rfl,
    show 3 ∉ [2,1] by decide, retain (t := t) old rfl rfl, rfl, ?_⟩
  · exact ⟨75, ⟨2,15,votes,75,.writer⟩, List.mem_cons_self, rfl, rfl, rfl, rfl⟩
  · intro i time active
    change upd (upd (fun _ => none) 1 (some 4)) 2 (some 39) i = some time at active
    by_cases second : i = 2
    · subst i; exact Nat.lt_succ_self 2
    by_cases one : i = 1
    · subst i; exact show 1 < 3 by decide
    simp [upd, second, one] at active

end
end RTDB.System.Multi.ThirdTenure
