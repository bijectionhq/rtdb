import RTDB.System.Compose.Deployment

set_option autoImplicit false

namespace RTDB.System.Compose.OutputPair

variable {V : Type} {backend : Backend V} {s : State backend}
  {l : Ledger} {p q : ObjectKey} {node boot : Nat}

def write (s : State backend) (p : ObjectKey) (a : ByteArray) : State backend :=
  { s with store := { s.store with objects := update s.store.objects p (some a) } }

/-- The inflight hold excludes deletion at the instant of each create.
Neither write advances the ledger or changes the running incarnation. -/
theorem createPair (running : ∃ apps, s.nodes node = .running boot apps)
    (stored : s.store.ledgers p.incarnation = some l)
    (same : q.incarnation = p.incarnation) (distinct : p ≠ q)
    (valid : l.image.inv) (first : l.image.inflight (.obj p))
    (second : l.image.inflight (.obj q))
    (empty : s.store.objects p = none ∧ s.store.objects q = none) (a b : ByteArray) :
    let mid := write s p a
    let done := write mid q b
    Next s (.object node (.put p a true)) mid ∧
    mid.store.objects q = none ∧
    Next mid (.object node (.put q b true)) done ∧
    Next done (.object node (.read p (some a))) done ∧
    Next done (.object node (.read q (some b))) done := by
  intro mid done
  obtain ⟨apps, live⟩ := running
  have safe : ∀ k : ObjectKey, l.image.inflight (.obj k) → ¬ l.image.granted (.obj k) :=
    fun k held grant => valid.1 (.obj k) (Reclaim.Reach.seed (.inr (.inl held))) (.inl grant)
  have vacant : mid.store.objects q = none :=
    (update_elsewhere s.store.objects (Ne.symm distinct) (some a)).trans empty.2
  have ledger : mid.store.ledgers q.incarnation = some l := by rw [same]; exact stored
  have one : done.store.objects p = some a :=
    (update_elsewhere mid.store.objects distinct (some b)).trans (update_at s.store.objects p (some a))
  have two : done.store.objects q = some b := update_at _ _ _
  refine ⟨.object live (.create a stored first.1 (safe p first) empty.1), vacant,
    .object (s := mid) live (.create b ledger second.1 (safe q second) vacant), ?_, ?_⟩
  · rw [← one]
    exact .object (s := done) live (.read done.store p)
  · rw [← two]
    exact .object (s := done) live (.read done.store q)

end RTDB.System.Compose.OutputPair
