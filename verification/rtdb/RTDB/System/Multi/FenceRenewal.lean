import RTDB.Log.Contract
import Logkeeper.FiniteRenewal
import RTDB.System.Multi.RegisteredTrim

set_option autoImplicit false

namespace RTDB.System.Multi.FenceRenewal

open _root_.Logkeeper
open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open ThirdTenure (Keeper)

noncomputable section
set_option maxRecDepth 32768
set_option maxHeartbeats 8000000

variable {R : Type} {s t u : Keeper R} {n p : Nat}

def stopped (t : Keeper R) := RepeatedFence.interrupted t 3 3

def successor (t : Keeper R) (p : Nat) :=
  HotPublication.nextState (stopped t) 3 4 4 p 49 4 4

/-- The ceiling applies from the second fence, including executions that
never restart. Only the selected successful path consumes the next round. -/
structure Renewed (s t : Keeper R) (p : Nat) : Prop where
  stop : Steps HistoryA.hash [] t (stopped t)
  blocked : ∀ z, Steps HistoryA.hash [] (RepeatedFence.fencedPair t 3 3) z →
    (∀ A, Quorum [1,2,3] A → ∃ k ∈ [1,2,3], A k = true ∧
      z.fenced k 3 = true ∧ z.aacc k 3 = t.aacc k 3) ∧
    ∀ pos, Committed z 3 pos → pos ≤ p
  opened : HotPublication.Opened HistoryA.hash [] (successor t p) 3 4 p 4 4
  line : ∃ old wf mid next,
    TenureHistorySteps HistoryA.hash [] s old t wf ∧
    TenureHistorySteps HistoryA.hash [] t wf (stopped t) mid ∧
    TenureHistorySteps HistoryA.hash [] (stopped t) mid (successor t p) next ∧
    next.ownerOf 3 = 3 ∧ next.epochOf 3 = 3 ∧
    next.ownerOf 4 = 4 ∧ next.epochOf 4 = 4 ∧ next.opener 4 = some 4
  retained : ∀ z, Steps HistoryA.hash [] (successor t p) z →
    (∀ pos, Committed z 3 pos ↔ pos ≤ p) ∧ Acked z 3 p ∧
    Agree (history z) (history t) p ∧ p ≤ z.frontier ∧
    (∀ f ∈ t.facts, f ∈ z.facts)

/-- The old tenure, current epoch bound, register room, roster and
successor opening all come from the same handoff and reported tip. -/
theorem renew (handoff : RecoveryLoss.DurableHandoff s n t)
    (sync : ThirdTenure.Synchronized t n p) (ack : Acked t 3 p)
    (available : t.inv 3 = none) (free : FiniteRenewal.Free t 4 4 4) :
    Renewed s t p := by
  obtain ⟨_, a⟩ := sync
  have round : RepeatedFence.Input HistoryA.hash [] t 3 3 p :=
    ⟨handoff.reached, a.hot, ⟨_, handoff.nextGen, rfl⟩, a.tip, ack, available,
      a.present₁, a.present₂, a.first, a.second⟩
  obtain ⟨old, wf, prior, key, epoch, _, owner⟩ := handoff.tenure
  have room : t.ver < HeadAnnex.lastVersion := by rw [a.version]; decide
  have result := FiniteRenewal.resume 49 4 4 HistoryA.inj round wf
    (Nat.le_of_eq (epoch.trans a.version.symm)) free (by decide) room
  obtain ⟨mid, next, left, right, opener, current, identity, keptEpoch, keptOwner⟩ := result.tenure
  have opened := result.opened
  rw [a.version] at opened opener current
  rw [key] at identity
  exact ⟨(RepeatedFence.interrupt round).1, fun _ path => RepeatedFence.blocked HistoryA.inj round path,
    opened, ⟨old, wf, mid, next, prior, left, right, keptOwner.trans owner, keptEpoch.trans epoch,
      identity, current, opener⟩, result.retained⟩

/-- The stale seat may still match the old observation. Only a read
of the successor disqualifies it here. This local test is separate from
the earlier durable fence. Choose the schedule returning the exact put. -/
theorem Renewed.seats (h : Renewed s t p) (prior : HeadAnnex.Observation Nat)
    (head : prior.record.head = 3) (version : prior.record.version = 3)
    (epoch : prior.record.writerEpoch = some 3) :
    let proposal := HeadAnnex.sealCandidate prior 4 (prior.record.nonce + 1) true
    let sent := proposal.replacement
    let old : WriterLifecycle.Core (Nat × Nat) := ⟨.live (3,3), false⟩
    let boot := WriterLifecycle.start (some (4,4)) (HotPublication.judge sent sent)
    HeadAnnex.comparePut prior proposal = some sent ∧
    HotPublication.lease 3 old prior.record = some ((3,3),3) ∧
    HotPublication.lease 3 old sent = none ∧
    boot.bind (fun core => HotPublication.lease sent.version core sent) = some ((4,4),4) := by
  intro proposal sent old boot
  obtain ⟨put, _, _, _, leased⟩ := h.opened.delivered prior prior (prior.record.nonce + 1)
    sent sent head (congrArg Nat.succ version) (fun _ => rfl) rfl (.refl _) (.refl _)
  exact ⟨put, by simp [HotPublication.lease, old, head, version, epoch],
    by simp [HotPublication.lease, old, sent, proposal, HeadAnnex.sealCandidate], leased⟩

private def lose (t : Keeper R) (k : Nat) :=
  { t with gone := fun j i => if j = k ∧ i = 3 then true else t.gone j i
           now := t.now + 1 }

def alone (t : Keeper R) := lose (lose (stopped t) 2) 3

/-- A wiped slot cannot contribute a new segment-three reply. Replies
about other segments may overwrite the same cell. -/
private theorem silent {k : Nat} (gone : t.gone k 3 = true)
    (prior : ∀ q sn, t.resp q k = some sn → sn.seg ≠ 3)
    (path : Steps HistoryA.hash [] t u) :
    ∀ q sn, u.resp q k = some sn → sn.seg ≠ 3 := by
  induction path with
  | refl => exact prior
  | @tail a b run edge ih =>
    cases edge with
    | respond r j T _ _ _ _ _ alive =>
      intro q sn seen
      change (if q = r ∧ k = j then some (⟨T, a.acc j T, a.cseen j T, a.fenced j T⟩ : Snap)
        else a.resp q k) = some sn at seen
      split at seen
      · rename_i hit
        cases seen
        intro same
        have lost := run.keeps_gone gone
        change T = 3 at same
        rw [hit.2, ← same, alive.2] at lost
        contradiction
      · exact ih q sn seen
    | _ => exact ih

/-- No earlier segment-three responses on the selected path. Consequently
even a mixed-time response table cannot supply the replication guard. -/
theorem noReplication (h : ThirdTenure.Input s n)
    (header : t.gen 3 = some (Successor.genesis 3 n 49))
    (same : t.resp = (ThirdTenure.collected s).resp)
    (path : Steps HistoryA.hash [] (alone t) u) (endAt : Nat) :
    ¬ Replicated u 3 endAt := by
  have before := (ThirdTenure.collect h).reachable h.reached
  have missing : (ThirdTenure.collected s).gen 3 = none := h.fresh
  have noReply (k q : Nat) (sn : Snap) (seen : (alone t).resp q k = some sn) : sn.seg ≠ 3 := by
    change t.resp q k = some sn at seen
    rw [same] at seen
    obtain ⟨_, _, gen, _⟩ := (reachable_inv HistoryA.inj before).resp_ok q k sn seen
    intro eq
    rw [eq, missing] at gen
    contradiction
  intro copies
  obtain ⟨g, A, q, gen, majority, answers⟩ := copies
  have initial : (alone t).gen 3 = some (Successor.genesis 3 n 49) := header
  have kept := path.keeps_genesis initial
  rw [gen] at kept
  cases kept
  have lost : Quorum (Successor.genesis 3 n 49).members (fun k => (alone t).gone k 3) := by
    have pair : Quorum [1,2,3] (fun k => decide (k = 2 ∨ k = 3)) := by
      unfold Quorum
      decide
    refine pair.mono ?_
    intro k _ yes
    rcases of_decide_eq_true yes with rfl | rfl <;> rfl
  obtain ⟨k, member, gone, yes⟩ := quorum_intersect lost majority
  obtain ⟨sn, seen, seg, _⟩ := answers k member yes
  exact silent gone (noReply k) path q sn seen seg

/-- Two continuations of one interruption, with the same reported pair.
The second wipes slots two and three before a response about segment
three exists. The surviving first slot is readable but cannot complete
any round, even by combining answers across different times. -/
theorem at24 (row : Nat → R) (boundary b : R) (suffix : Nat → R) (first data : R)
    (h : ThirdTenure.Input (RecoveryLoss.partialState row boundary b suffix) 22) :
    let s := RecoveryLoss.partialState row boundary b suffix
    let t := RegisteredTrim.tip24 row boundary b suffix first data
    Reachable HistoryA.hash [] t ∧ Renewed s t 24 ∧
    (∀ z, Steps HistoryA.hash [] (successor t 24) z →
      history z 23 = first ∧ history z 24 = data) ∧
    Steps HistoryA.hash [] (stopped t) (alone t) ∧
    history (alone t) = history t ∧ Acked (alone t) 3 24 ∧
    SegmentOpenable (alone t) 3 23 ∧ SegmentOpenable (alone t) 3 24 ∧
    ∀ z, Steps HistoryA.hash [] (alone t) z → ∀ e, ¬ Replicated z 3 e := by
  intro s t
  obtain ⟨one, ready, _, _, _, at23⟩ := ThirdTenure.packet (ThirdTenure.initial h) first (by decide)
  obtain ⟨two, sync, _, ack, _, atEnd⟩ := ThirdTenure.packet ready data (by decide)
  have handoff : RecoveryLoss.DurableHandoff s 22 t :=
    RecoveryLoss.durableHandoff h (one.trans two) rfl
  have free : FiniteRenewal.Free t 4 4 4 :=
    ⟨rfl, rfl, rfl, show 4 ∉ [3,2,1] by decide⟩
  have result := renew handoff sync ack rfl free
  have loss : Steps HistoryA.hash [] (stopped t) (alone t) :=
    (Steps.tail .refl (.wipe (stopped t) 2 3 (Successor.genesis 3 22 49) handoff.nextGen)).tail
      (.wipe (lose (stopped t) 2) 3 3 (Successor.genesis 3 22 49) handoff.nextGen)
  refine ⟨handoff.reached, result, ?_, loss, rfl, ack, ?_, ?_,
    fun _ path => noReplication h handoff.nextGen rfl path⟩
  · intro z path
    have same := (result.retained z path).2.2.1
    have kept : history t 23 = first := at23
    exact ⟨(same 23 (by decide) (by decide)).trans kept,
      (same 24 (by decide) (by decide)).trans atEnd⟩
  · exact ⟨rfl, ⟨3, rfl⟩, Successor.genesis 3 22 49, rfl, 1, List.mem_cons_self,
      rfl, rfl, Nat.le_refl 23, Nat.le_succ 23⟩
  · exact ⟨rfl, ⟨3, rfl⟩, Successor.genesis 3 22 49, rfl, 1, List.mem_cons_self,
      rfl, rfl, Nat.le_succ 23, Nat.le_refl 24⟩

end
end RTDB.System.Multi.FenceRenewal
