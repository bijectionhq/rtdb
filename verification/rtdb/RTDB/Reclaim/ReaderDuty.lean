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
  refine ⟨apply_of_draft (s := s) (after := seat s next) (epoch := none)
    (op := .install next) rfl ?_ valid (fun h => h), ?_, fun _ _ => Iff.rfl, rfl⟩
  · have no : ¬ ∃ e, s.epoch = some e ∧ next < e := by
      rintro ⟨e, he, lt⟩
      exact Nat.not_lt_of_ge (Nat.le_of_lt later) ((Option.some.inj (he.symm.trans current)) ▸ lt)
    simp only [draft, ite_eq_right no, seat]
  · intro candidates
    simp [apply, Op.fenced, Op.writerOnly, seat, Nat.ne_of_lt later]

theorem release_state {s t : State} {id : RootId} {owner : Incarnation} {prior : Nat}
    (held : Due s id owner prior)
    (released : apply s none (.release id .released) = .ok t) :
    t = { s with released := put id (some .released) s.released } := by
  have step := (apply_sound released).2.2
  simpa [draft, held.1, held.2.2] using step.symm

/-- The caller can count one discharge only for a live matching reservation.
An idempotent retry lacks that premise. Other roots, even of this session,
survive unchanged. -/
theorem cancel {s t : State} {id : RootId} {owner : Incarnation} {prior : Nat}
    (held : Due s id owner prior)
    (released : apply s none (.release id .released) = .ok t) :
    ¬ Due t id owner prior ∧
    (∀ j root, j ≠ id → (t.live j root ↔ s.live j root)) ∧
    t.epoch = s.epoch ∧ t.head = s.head ∧ t.graph = s.graph ∧ t.roots = s.roots := by
  rw [release_state held released]
  refine ⟨?_, ?_, rfl, rfl, rfl, rfl⟩
  · intro still
    have impossible := still.2.2
    simp [put] at impossible
  · intro j root other
    simp [State.live, put, other]

/-- Pre-release census excluding exactly one root. Retain all other
owners, in-flight allocations, the head and all supplied edges. -/
def remaining (s : State) (id : RootId) : Names := fun x =>
  x = s.cutName s.head ∨ s.inflight x ∨
    ∃ j root, j ≠ id ∧ s.live j root ∧ s.expand root.target x

theorem residual {s t : State} {id : RootId} {owner : Incarnation} {prior cut : Nat}
    (held : Due s id owner prior)
    (released : apply s none (.release id .released) = .ok t) (within : cut ≤ s.head) :
    cut ≤ trimBound t ↔
      ∀ p, 0 < p → p ≤ cut → ¬ Reach s.edges (remaining s id) (.pos p) := by
  have frame := (cancel held released).2.1
  have shape := release_state held released
  subst t
  let after := { s with released := put id (some .released) s.released }
  have seeds : after.seeds = remaining s id := by
    funext x
    apply propext
    constructor
    · rintro (head | flight | ⟨j, root, live, expanded⟩)
      · exact .inl head
      · exact .inr (.inl flight)
      · have other : j ≠ id := by
          intro same
          have unpaid := live.2.2
          simp [after, put, same] at unpaid
        exact .inr (.inr ⟨j, root, other, (frame j root other).mp live, expanded⟩)
    · rintro (head | flight | ⟨j, root, other, live, expanded⟩)
      · exact .inl head
      · exact .inr (.inl flight)
      · exact .inr (.inr ⟨j, root, (frame j root other).mpr live, expanded⟩)
  rw [trim_bound_iff (s := after) within]
  change (∀ p, 0 < p → p ≤ cut → ¬ Reach s.edges after.seeds (.pos p)) ↔ _
  rw [seeds]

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
  refine ⟨rfl, rfl, rfl, rfl, ?_, (trim_bound_iff (s := b) applied).mp (Nat.le_of_eq path.releasedBound.symm),
    (leave.2.1 0 _ (by decide)).mpr ⟨rfl, rfl, rfl⟩⟩
  intro safe
  exact Nat.not_le_of_lt advance (Nat.le_trans (trim_bound_max (s := a) applied safe) (Nat.le_of_eq path.heldBound))

end RTDB.Reclaim.ReaderDuty

namespace RTDB.Reclaim.ReaderDuty

/-- A matching session cancellation only removes seeds.
In particular its ID cannot also be the recovery witness. -/
theorem discharge {s : State} {id : RootId} {owner : Incarnation} {prior : Nat}
    (valid : s.inv) (held : Due s id owner prior) :
    apply s none (.release id .released) =
      .ok { s with released := put id (some .released) s.released } := by
  let t := { s with released := put id (some .released) s.released }
  have other : ∀ i r, i ≠ id → (t.live i r ↔ s.live i r) := by
    intro i r ne
    simp [State.live, t, put, ne]
  have sub : Subset t.reach s.reach := by
    refine closure_mono (fun _ _ h => h) ?_
    rintro x (h | h | ⟨i, r, live, expanded⟩)
    · exact .inl h
    · exact .inr (.inl h)
    · have ne : i ≠ id := by
        intro same
        have empty := live.2.2
        simp [t, put, same] at empty
      exact .inr (.inr ⟨i, r, (other i r ne).mp live, expanded⟩)
  refine apply_of_draft rfl ?_ ⟨fun x h => valid.1 x (sub x h),
    fun p pos hi h => valid.2.1 p pos hi (sub _ h), valid.2.2⟩ ?_
  · simp [draft, held.1, held.2.2]
  · rintro ⟨i, r, ck, live, recovery, known⟩
    have ne : i ≠ id := by
      intro same
      subst i
      have eq := Option.some.inj (live.1.symm.trans held.1)
      rw [eq] at recovery
      cases recovery
    exact ⟨i, r, ck, (other i r ne).mpr live, recovery, known⟩

/-- Installing the next writer commutes with an attributed cancellation.
No assumption of a successful post-install release or an empty census. -/
theorem turnover {s : State} {id : RootId} {owner : Incarnation} {prior : Nat}
    {old next : Epoch} (valid : s.inv) (held : Due s id owner prior)
    (current : s.epoch = some old) (later : old < next) :
    let t := { s with released := put id (some .released) s.released }
    apply s none (.install next) = .ok (seat s next) ∧
    Due (seat s next) id owner prior ∧
    apply (seat s next) none (.release id .released) = .ok (seat t next) ∧
    apply t none (.install next) = .ok (seat t next) ∧
    (∀ k, k ≤ s.head → (k ≤ trimBound (seat t next) ↔
      ∀ p, 0 < p → p ≤ k → ¬ Reach s.edges (remaining s id) (.pos p))) := by
  intro t
  have move := install valid current later
  have leave := discharge valid held
  have kept : Due (seat s next) id owner prior := held
  exact ⟨move.1, kept, discharge (apply_sound move.1).1 kept,
    (install (s := t) (apply_sound leave).1 current later).1,
    fun _ within => residual (t := t) held leave within⟩

end RTDB.Reclaim.ReaderDuty
