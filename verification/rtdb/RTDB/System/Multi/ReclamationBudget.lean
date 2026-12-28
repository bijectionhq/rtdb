import RTDB.Log.Contract
import Logkeeper.PhysicalRetirement
import RTDB.Reclaim.Log
import RTDB.System.Execution.Storage

set_option autoImplicit false

namespace RTDB.System.Multi.ReclamationBudget

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition.Published (trimMember)
open Compose

variable {W R X D : Type} {H : ChainHash D R} {d0 : D}
  {s t : Sys Nat W R X} {g : Genesis Nat W} {S k q : Nat}

/-- Each future keeper path, including trim, drop and a successor opening,
has at most the original append room in this segment. -/
theorem room (gen : s.gen S = some g) (path : Steps H d0 s t) :
    t.gen S = some g ∧ g.lastAllowed - t.wlen S ≤ g.lastAllowed - s.wlen S := by
  have written := (path.keeps_written gen (Nat.le_refl (s.wlen S))).2
  exact ⟨path.keeps_genesis gen, by omega⟩

theorem blocked {a : Reclaim.State} {p : Nat} (positive : 0 < p) (inside : p ≤ q)
    (held : a.reach (.pos p)) : ¬ Reclaim.TrimSafe a q :=
  fun safe => safe p positive inside held

/-- The caller identifies the census and verified image for the same database.
Count positions removed from this member's retained interval only.
Historical CheckpointCovers alone does not supply current verification. -/
theorem trim {a : Reclaim.State} {c : Checkpoint D R}
    (clear : Reclaim.TrimSafe a q) (applied : q ≤ a.head)
    (verified : c.Verified H d0 s) (covered : q ≤ c.through)
    (gen : s.gen S = some g) (member : k ∈ g.members) (present : s.Present k S)
    (accepted : q ≤ s.acc k S) (base : s.trimBase k S ≤ q + 1) :
    let u := trimMember s k S q
    q ≤ Reclaim.trimBound a ∧ Step H d0 s u ∧
    u.trimBase k S = q + 1 ∧
    (s.acc k S + 1 - s.trimBase k S) =
      (u.acc k S + 1 - u.trimBase k S) + (q + 1 - s.trimBase k S) ∧
    (∀ p, (MemberHolds s k S p ∧ ¬ MemberHolds u k S p) ↔
      s.trimBase k S ≤ p ∧ p ≤ q) ∧
    u.wlen = s.wlen ∧ u.gen = s.gen ∧ u.keys = s.keys ∧ u.dropped = s.dropped := by
  intro u
  have moved : u.trimBase k S = q + 1 := by simp [u, trimMember]
  refine ⟨Reclaim.trim_bound_max applied clear,
    .trim s k S c q g gen member present verified covered accepted base,
    moved, ?_, ?_, rfl, rfl, rfl, rfl⟩
  · rw [moved]
    change s.acc k S + 1 - s.trimBase k S =
      s.acc k S + 1 - (q + 1) + (q + 1 - s.trimBase k S)
    omega
  · intro p
    constructor
    · rintro ⟨⟨created, alive, lo, hi⟩, absent⟩
      exact ⟨lo, Nat.le_of_not_gt fun later =>
        absent ⟨created, alive, by rw [moved]; exact Nat.succ_le_of_lt later, hi⟩⟩
    · rintro ⟨lo, hi⟩
      refine ⟨⟨present.1, present.2, lo, Nat.le_trans hi accepted⟩, fun held => ?_⟩
      have low := held.2.2.1
      rw [moved] at low
      omega

/-- One occupied key leaves the store without changing log or proposal supply. -/
theorem retire {Value : Type} {backend : Backend Value} {before : State backend}
    {key : ObjectKey} {node boot epoch cover : Nat} {flight : List Nat} {replicas : DatabaseId → Database.Replica}
    {ledger : Ledger} {bytes : ByteArray}
    (running : before.nodes node = .running boot replicas)
    (writable : (replicas key.incarnation).writer.phase = .writable epoch cover flight)
    (stored : before.store.ledgers key.incarnation = some ledger)
    (installed : Reclaim.Installed ledger.image epoch) (valid : ledger.image.inv)
    (born : ledger.image.born (.obj key)) (unused : ¬ ledger.image.granted (.obj key))
    (occupied : before.store.objects key = some bytes) (clear : ¬ ledger.image.reach (.obj key)) :
    ∃ granted removed final,
      Next before (.ledger key.incarnation node (.update ledger.version (some epoch) (.grant [.obj key]))) granted ∧
      granted.store.objects key = some bytes ∧
      Next granted (.object node (.delete key)) removed ∧ removed.store.objects key = none ∧
      Next removed (.ledger key.incarnation node (.update (ledger.version + 1) none (.settle (.obj key)))) final ∧
      final.store.objects key = none ∧
      (∀ other, other ≠ key → final.store.objects other = before.store.objects other) ∧
      final.log = before.log ∧ final.nextProposal = before.nextProposal ∧
      ∃ settled, final.store.ledgers key.incarnation = some settled ∧ settled.image.dead (.obj key) := by
  obtain ⟨granted, removed, final, grant, erase, settle, absent, dead⟩ :=
    Execution.collection_path_enabled (key := key) running writable stored installed valid ⟨born, clear, unused⟩
  refine ⟨granted, removed, final, grant, ?_, erase, ?_, settle, absent, ?_, ?_, ?_, dead⟩
  · cases grant
    exact occupied
  · cases erase with
    | object _ deletion => exact deletion.deleted
  · intro other different
    cases grant
    cases erase with
    | object _ deletion =>
      cases settle
      exact deletion.other_key different
  · cases grant; cases erase; cases settle; rfl
  · cases grant; cases erase; cases settle; rfl

/-- Even after an arbitrary delay, a successful replacement consumes a
different key. Repeated deletion and reboot cannot replenish a name. -/
theorem fresh {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {old new : ObjectKey} {start later collector writer : Nat} {bytes : ByteArray}
    (erase : run.action start = .object collector (.delete old)) (order : start < later)
    (created : run.action later = .object writer (.put new bytes true)) :
    new ≠ old ∧ (run.state (later + 1)).store.objects old = none ∧
      (run.state (later + 1)).store.objects new = some bytes := by
  have absent := Execution.deleted_object_cannot_reappear run erase (Nat.lt_succ_of_lt order)
  have step := run.next later
  rw [created] at step
  have written {a b : State backend} (put : Next a (.object writer (.put new bytes true)) b) :
      b.store.objects new = some bytes := by
    cases put with
    | object _ accepted =>
      cases accepted
      exact update_at _ _ _
  have present := written step
  refine ⟨?_, absent, present⟩
  intro same
  rw [same, absent] at present
  contradiction

/-- A retained installed fence supplies the current ideal checkpoint.
The application still chooses a covered cut and establishes its reader census. -/
theorem sealedTrim {a : Reclaim.State} {sr : SealRec Nat}
    (clear : Reclaim.TrimSafe a q) (applied : q ≤ a.head)
    (inj : ChainInjective H) (reach : Reachable H d0 s)
    («seal» : s.sealed S = some sr) (covered : q ≤ sr.E)
    (gen : s.gen S = some g) (member : k ∈ g.members) (present : s.Present k S)
    (accepted : q ≤ s.acc k S) (base : s.trimBase k S ≤ q + 1) :
    let u := trimMember s k S q
    q ≤ Reclaim.trimBound a ∧ Step H d0 s u ∧ u.trimBase k S = q + 1 ∧
    (∀ p, (MemberHolds s k S p ∧ ¬ MemberHolds u k S p) ↔
      s.trimBase k S ≤ p ∧ p ≤ q) ∧
    u.wlen = s.wlen ∧ u.gen = s.gen ∧ u.keys = s.keys ∧ u.dropped = s.dropped := by
  classical
  have verified := _root_.Logkeeper.Composition.Published.verified_cut inj reach
    (.fence S sr «seal»)
  obtain ⟨bound, edge, moved, _, interval, frame⟩ :=
    trim clear applied verified covered gen member present accepted base
  exact ⟨bound, edge, moved, interval, frame⟩

end RTDB.System.Multi.ReclamationBudget
