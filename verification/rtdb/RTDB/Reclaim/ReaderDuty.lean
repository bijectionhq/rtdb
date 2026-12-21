import RTDB.Reclaim.Log

/-!
A live replay reservation is keyed by session, root ID and predecessor.
The release command carries only the ID. Attribution therefore needs the
matching live entry at the point of cancellation.
-/

namespace RTDB.Reclaim.ReaderDuty

open Replacement

def Due (s : State) (id : RootId) (owner : Incarnation) (prior : Nat) : Prop :=
  s.live id ⟨.session owner, replayTarget prior⟩

def seat (s : State) (epoch : Epoch) : State := { s with epoch := some epoch }

theorem identity {s : State} {id : RootId} {a b : Incarnation} {p q : Nat}
    (first : Due s id a p) (second : Due s id b q) : a = b ∧ p = q := by
  have same := Option.some.inj (first.1.symm.trans second.1)
  have owner := congrArg Root.owner same
  have cut := congrArg (fun r : Root => r.target.suffix) same
  exact ⟨Owner.session.inj owner, Nat.succ.inj (Option.some.inj cut)⟩

theorem install {s : State} {old next : Epoch} (valid : s.inv)
    (current : s.epoch = some old) (later : old < next) :
    apply s none (.install next) = .ok (seat s next) ∧
    (∀ candidates, apply (seat s next) (some old) (.grant candidates) =
      .error .notInstalled) ∧
    (∀ id root, (seat s next).live id root ↔ s.live id root) ∧
    trimBound (seat s next) = trimBound s := by
  refine ⟨apply_of_draft (s := s) (after := seat s next) (epoch := none) (op := .install next) rfl ?_ valid (fun h => h), ?_, fun _ _ => Iff.rfl, rfl⟩
  · have no : ¬ ∃ e, s.epoch = some e ∧ next < e := by
      rintro ⟨e, he, lt⟩
      exact Nat.not_lt_of_ge later.le ((Option.some.inj (he.symm.trans current)) ▸ lt)
    simp only [draft, if_neg no, seat]
  · intro candidates
    simp [apply, Op.fenced, Op.writerOnly, seat, Nat.ne_of_lt later]

/-- The caller can count one discharge only for a live matching reservation.
An idempotent retry lacks that premise. Other roots, even of this session,
survive unchanged. -/
theorem cancel {s t : State} {id : RootId} {owner : Incarnation} {prior : Nat}
    (held : Due s id owner prior)
    (released : apply s none (.release id .released) = .ok t) :
    ¬ Due t id owner prior ∧
    (∀ j root, j ≠ id → (t.live j root ↔ s.live j root)) ∧
    t.epoch = s.epoch ∧ t.head = s.head ∧ t.graph = s.graph ∧ t.roots = s.roots := by
  have step := (apply_sound released).2.2
  have entry := held.1
  have openId := held.2.2
  simp [draft, entry, openId] at step
  subst t
  refine ⟨?_, ?_, rfl, rfl, rfl, rfl⟩
  · intro still
    have impossible := still.2.2
    simp [put] at impossible
  · intro j root other
    simp [State.live, put, other]

structure Succession (image : RTDB.Core.ObjectName) (prior cut head : Nat) : Prop where
  handoff : Handoff image prior cut head
  transfer : apply (pinned image prior cut head) none (.install 2) =
    .ok (seat (pinned image prior cut head) 2)
  stale : ∀ names, apply (seat (pinned image prior cut head) 2) (some 1) (.grant names) =
    .error .notInstalled
  held : Due (seat (pinned image prior cut head) 2) 1 image.incarnation prior
  valid : (replayTarget prior).valid (seat (pinned image prior cut head) 2)
  heldBound : trimBound (seat (pinned image prior cut head) 2) = prior
  release : apply (seat (pinned image prior cut head) 2) none (.release 1 .released) =
    .ok (seat (drained image prior cut head) 2)
  releasedBound : trimBound (seat (drained image prior cut head) 2) = cut

theorem succession (image : RTDB.Core.ObjectName) (prior cut head : Nat)
    (advance : prior < cut) (applied : cut ≤ head) : Succession image prior cut head := by
  have path := handoff image prior cut head advance applied
  obtain ⟨transfer, stale, _, bound⟩ :=
    install (old := 1) (next := 2) (apply_sound path.retain).1 rfl (by decide)
  have leave := apply_sound path.release
  refine ⟨path, transfer, stale, ⟨rfl, rfl, rfl⟩, ?_, bound.trans path.heldBound,
    apply_of_draft (s := seat (pinned image prior cut head) 2)
      (after := seat (drained image prior cut head) 2) (epoch := none)
      (op := .release 1 .released) rfl ?_ leave.1 leave.2.1, path.releasedBound⟩
  · refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p hp
    cases Option.some.inj hp
    exact Nat.lt_succ_self prior
  · change draft (seat (pinned image prior cut head) 2) (.release 1 .released) = _
    simp [draft, seat, drained, dropReader, pinned, reading, staged, atHead, put]

/-- One fixed image, graph, head, epoch and root table.
Only cancellation changes the answer at the proposed cut. -/
theorem separation {image : RTDB.Core.ObjectName} {prior cut head : Nat}
    (path : Succession image prior cut head) (advance : prior < cut) (applied : cut ≤ head) :
    let a := seat (pinned image prior cut head) 2
    let b := seat (drained image prior cut head) 2
    a.graph = b.graph ∧ a.roots = b.roots ∧ a.head = b.head ∧ a.epoch = b.epoch ∧
    ¬ TrimSafe a cut ∧ TrimSafe b cut ∧ b.live 0 (recoveryRoot image cut) := by
  intro a b
  have leave := cancel path.held path.release
  refine ⟨rfl, rfl, rfl, rfl, ?_, (trim_bound_iff (s := b) applied).mp path.releasedBound.ge,
    (leave.2.1 0 _ (by decide)).mpr ⟨rfl, rfl, rfl⟩⟩
  intro safe
  exact Nat.not_le_of_lt advance ((trim_bound_max (s := a) applied safe).trans path.heldBound.le)

end RTDB.Reclaim.ReaderDuty
