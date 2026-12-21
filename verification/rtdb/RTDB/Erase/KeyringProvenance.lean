import RTDB.Erase.Keys
import RTDB.Writer.RootLife

set_option autoImplicit false

/-!
Keyring provenance (scenario 6, RTDB #6, 5ce2b273ee; one owner since RTDB Phase 21 lane 14, census K1).

Every stored unit carries the publication keyring that originally sealed it, and every interleaving of
writers, their crashes, adoption of an existing unit by a later writer, publication, claim settlement,
root release, orphan deletion and keyring retirement keeps every stored unit's keyring live.
Keyring coverage has one owner: a unit is covered by an upload claim on the keyring that sealed it, or by
that keyring's name for it, and the one step that moves it from the first to the second is `settle`.
Adoption is a read (`adopt` is the identity step), so no writer reports coverage on another's behalf.
A keyring's state is `Keys.KeyState`, whose `key_never_recreated` is the KeyHome boundary consumed here:
a retired keyring is never live again (Logkeeper `KeyHome.Advances.retained`).
Names are the both-region view: `UnitKeyrings::publish_names` answers only once the recovery region
holds the revision (`Keyrings::update_in_step`), so regional repair reads the same names.

Code map:
`claim` is `UploadTag::tag`; `upload` is `UnitStore::store` under `PublicationKeys::assign`;
`adopt` is `UnitStore::existing_stream` (a fresh keyring read) followed by `PublicationKeys::adopted`;
`publish` is `PublicationKeys::publish` before the `Publish` append; `crash` ends a writer epoch, whose
claims stay until collection; `settle` is `Reclamation::release_rooted` (`UnitKeyrings::cover`, then
`CollectionRecords::release_claims`), called from `settle_records` and `collect_orphans` for every claim a
root reaches; `drop` is a claimant's own `UploadTag::release_all`; `release` supersedes a root; `delete` is `collect_orphans` deleting an unreached object whose
claims have all ended and then releasing them; `retire` is `puncture_retired`.
Fork staging, filtered fork birth, restore staging and seal-archive packs reach `upload` or `adopt`
through `UnitStore::put_unit`; a recovery-image replacement re-seals plaintext, which is a fresh `upload`.
-/

namespace RTDB.Erase.KeyringProvenance

open RTDB.Erase.Keys

def upd {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : α → β :=
  fun x => if x = a then b else f x

theorem upd_same {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : upd f a b a = b := by
  simp [upd]

theorem upd_ne {α β : Type} [DecidableEq α] {f : α → β} {a x : α} {b : β} (h : x ≠ a) :
    upd f a b x = f x := by
  simp [upd, h]

variable {R O : Type} [DecidableEq R] [DecidableEq O]

/-- An upload claim's state: none, held by a live writer epoch, or left by an ended one until collection. -/
inductive Hold where
  | free | live | ended
  deriving DecidableEq

theorem live_ne_free : Hold.live ≠ Hold.free := by decide

theorem ended_ne_free : Hold.ended ≠ Hold.free := by decide

/-- `claim o r`: the upload claim on object `o` by the writer whose publication keyring is `r`. -/
structure State (Ring Obj : Type) where
  ring : Ring → KeyState
  named : Ring → Obj → Bool
  stored : Obj → Option Ring
  claim : Obj → Ring → Hold
  referenced : Obj → Bool

def init : State R O :=
  ⟨fun _ => .absent, fun _ _ => false, fun _ => none, fun _ _ => .free, fun _ => false⟩

def nameOn (named : R → O → Bool) (r : R) (o : O) : R → O → Bool :=
  upd named r (upd (named r) o true)

theorem nameOn_self (named : R → O → Bool) (r : R) (o : O) : nameOn named r o r o = true := by
  simp [nameOn, upd]

theorem nameOn_of {named : R → O → Bool} {r q : R} {o p : O} (h : named q p = true) :
    nameOn named r o q p = true := by
  unfold nameOn upd
  by_cases hq : q = r
  · subst hq
    by_cases hp : p = o
    · simp [hp]
    · simp [hp, h]
  · simp [hq, h]

theorem nameOn_new {named : R → O → Bool} {r q : R} {o p : O}
    (h : nameOn named r o q p = true) (fresh : named q p = false) : q = r ∧ p = o := by
  unfold nameOn upd at h
  by_cases hq : q = r
  · by_cases hp : p = o
    · exact ⟨hq, hp⟩
    · subst hq
      simp [hp, fresh] at h
  · simp [hq, fresh] at h

def setClaim (claim : O → R → Hold) (o : O) (r : R) (v : Hold) : O → R → Hold :=
  upd claim o (upd (claim o) r v)

theorem setClaim_same (claim : O → R → Hold) (o : O) (r : R) (v : Hold) : setClaim claim o r v o r = v := by
  unfold setClaim
  rw [upd_same, upd_same]

theorem setClaim_ne_obj {claim : O → R → Hold} {o p : O} {r q : R} {v : Hold} (hp : p ≠ o) :
    setClaim claim o r v p q = claim p q := by
  unfold setClaim
  rw [upd_ne hp]

theorem setClaim_ne_ring {claim : O → R → Hold} {o : O} {r q : R} {v : Hold} (hq : q ≠ r) :
    setClaim claim o r v o q = claim o q := by
  unfold setClaim
  rw [upd_same, upd_ne hq]

theorem setClaim_of_ne {claim : O → R → Hold} {o p : O} {r q : R} {v : Hold} (h : ¬ (p = o ∧ q = r)) :
    setClaim claim o r v p q = claim p q := by
  by_cases hp : p = o
  · subst hp
    exact setClaim_ne_ring (fun hq => h ⟨rfl, hq⟩)
  · exact setClaim_ne_obj hp

/-- Setting a claim to a held state keeps every held claim held. -/
theorem setClaim_held {claim : O → R → Hold} {o p : O} {r q : R} {v : Hold} (hv : v ≠ .free)
    (h : claim p q ≠ .free) : setClaim claim o r v p q ≠ .free := by
  by_cases e : p = o ∧ q = r
  · obtain ⟨rfl, rfl⟩ := e
    rw [setClaim_same]
    exact hv
  · rw [setClaim_of_ne e]
    exact h

/-- The revisions the negative controls separate. -/
inductive Revision where
  /-- 5ce2b273ee's parent (RTDB #6): nothing names an adopted unit on the keyring that sealed it, neither
  adoption nor the release of the claim that sealed it. -/
  | beforeAdoptionNaming
  /-- 5ce2b273ee: the adopter's keyring names the unit too. -/
  | beforeAdopterWithdraws
  /-- Lane 14: adoption reads; claim settlement covers; the adopter's keyring names only units it sealed. -/
  | fixed
  deriving DecidableEq

/-- Every interleaving of every actor's step: any writer, any object, any keyring, in any order. -/
inductive Step (rev : Revision) : State R O → State R O → Prop where
  /-- `PublicationKeys::assign` creates its keyring at the first upload; a retired keyring stays retired. -/
  | create (s : State R O) (r : R) :
      Step rev s { s with ring := upd s.ring r (applyCreate (s.ring r)) }
  /-- `UploadTag::tag` claims the object for the claimant's keyring before uploading. -/
  | claim (s : State R O) (o : O) (r : R) (free : s.claim o r = .free) :
      Step rev s { s with claim := setClaim s.claim o r .live }
  /-- A create-only upload sealed under the claimant's live keyring. -/
  | upload (s : State R O) (o : O) (r : R) (claimed : s.claim o r = .live)
      (live : s.ring r = .live) (absent : s.stored o = none) :
      Step rev s { s with stored := upd s.stored o (some r) }
  /-- The key already holds a unit sealed under `k`, read under a live `k` past every lease. Adoption writes
  nothing: it is the identity step. -/
  | adopt (s : State R O) (o : O) (r k : R) (claimed : s.claim o r = .live)
      (existing : s.stored o = some k) (live : s.ring k = .live) :
      Step rev s s
  /-- The claimant names the objects its own keyring sealed, then its `Publish` references them. -/
  | publish (s : State R O) (o : O) (r k : R) (claimed : s.claim o r = .live)
      (sealedUnder : s.stored o = some k) (live : s.ring r = .live) :
      Step rev s { s with
        named := if rev = .fixed ∧ k ≠ r then s.named else nameOn s.named r o,
        referenced := upd s.referenced o true }
  /-- The claimant's writer epoch ends; its claim stays until collection. -/
  | crash (s : State R O) (o : O) (r : R) (held : s.claim o r = .live) :
      Step rev s { s with claim := setClaim s.claim o r .ended }
  /-- Collection releases a claim on an object a root reaches, first naming it on the live keyring its seal
  names (`release_rooted`). -/
  | settle (s : State R O) (o : O) (r k : R) (held : s.claim o r ≠ .free) (reached : s.referenced o = true)
      (sealedUnder : s.stored o = some k) (live : s.ring k = .live) :
      Step rev s { s with
        named := if rev = .beforeAdoptionNaming then s.named else nameOn s.named k o,
        claim := setClaim s.claim o r .free }
  /-- A claimant releases its own claim (`UploadTag::release_all`): after its `Publish` named what its keyring
  sealed, after handing custody to a log-tail claim on the same keyring, or for an object its keyring did not
  seal. Its own units stay covered by their names. -/
  | drop (s : State R O) (o : O) (r : R) (covered : s.stored o = some r → s.named r o = true) :
      Step rev s { s with claim := setClaim s.claim o r .free }
  /-- A later root supersedes every root referencing the object. -/
  | release (s : State R O) (o : O) :
      Step rev s { s with referenced := upd s.referenced o false }
  /-- Orphan collection deletes an object no current root keeps and no live writer claims, then releases
  its ended claims. -/
  | delete (s : State R O) (o : O) (unreferenced : s.referenced o = false)
      (ended : ∀ r, s.claim o r ≠ .live) :
      Step rev s { s with stored := upd s.stored o none, claim := upd s.claim o (fun _ => .free) }
  /-- Collection retires a keyring once nothing it names is stored and no claim names it. -/
  | retire (s : State R O) (r : R) (emptied : ∀ o, s.named r o = true → s.stored o = none)
      (unclaimed : ∀ o, s.claim o r = .free) :
      Step rev s { s with ring := upd s.ring r (applyDestroy (s.ring r)) }

inductive Reachable (rev : Revision) : State R O → Prop where
  | init : Reachable rev init
  | step {s t : State R O} : Reachable rev s → Step rev s t → Reachable rev t

/-- Every unit a current root references opens: the keyring that sealed it is live. -/
def Readable (s : State R O) : Prop :=
  ∀ o k, s.referenced o = true → s.stored o = some k → s.ring k = .live

/-- A step names an object only on the keyring that sealed it. -/
def NamesOnlySealed (s t : State R O) : Prop :=
  ∀ r o, t.named r o = true → s.named r o = false → t.stored o = some r

/-- The one coverage record: every stored unit's keyring is live, and covers it by a claim or by a name. -/
def Inv (s : State R O) : Prop :=
  ∀ o k, s.stored o = some k → s.ring k = .live ∧ (s.named k o = true ∨ s.claim o k ≠ .free)

omit [DecidableEq R] [DecidableEq O] in
theorem init_inv : Inv (init : State R O) := by
  intro _ _ h
  exact absurd h (by simp [init])

theorem live_after_create {ring : R → KeyState} {r k : R} (h : ring k = .live) :
    upd ring r (applyCreate (ring r)) k = .live := by
  by_cases hk : k = r
  · subst hk
    rw [upd_same]
    exact (congrArg applyCreate h).trans rfl
  · rw [upd_ne hk, h]

theorem step_inv {s t : State R O} (inv : Inv s) (step : Step .fixed s t) : Inv t := by
  cases step with
  | create _ =>
    intro p k hs
    obtain ⟨live, cov⟩ := inv p k hs
    exact ⟨live_after_create live, cov⟩
  | claim o r _ =>
    intro p k hs
    obtain ⟨live, cov⟩ := inv p k hs
    exact ⟨live, cov.imp id (fun h => show setClaim s.claim o r .live p k ≠ .free from setClaim_held live_ne_free h)⟩
  | upload o r claimed live _ =>
    intro p k hs
    have hs' : upd s.stored o (some r) p = some k := hs
    by_cases hp : p = o
    · rw [hp, upd_same] at hs'
      have e : r = k := Option.some.inj hs'
      rw [hp, ← e]
      exact ⟨live, Or.inr (fun h => live_ne_free (claimed.symm.trans h))⟩
    · rw [upd_ne hp] at hs'
      exact inv p k hs'
  | adopt _ _ _ _ _ _ => exact inv
  | publish o r k _ _ _ =>
    have named : ∀ q p, s.named q p = true →
        (if Revision.fixed = .fixed ∧ k ≠ r then s.named else nameOn s.named r o) q p = true := by
      intro q p h
      by_cases hk : k = r
      · rw [ite_eq_right (show ¬ (Revision.fixed = .fixed ∧ k ≠ r) from fun c => c.2 hk)]
        exact nameOn_of h
      · rw [ite_eq_left (show Revision.fixed = .fixed ∧ k ≠ r from ⟨rfl, hk⟩)]
        exact h
    intro p k' hs
    obtain ⟨live, cov⟩ := inv p k' hs
    exact ⟨live, cov.imp (named _ _) id⟩
  | crash o r _ =>
    intro p k hs
    obtain ⟨live, cov⟩ := inv p k hs
    exact ⟨live, cov.imp id (fun h => show setClaim s.claim o r .ended p k ≠ .free from setClaim_held ended_ne_free h)⟩
  | settle o r k _ _ sealedUnder _ =>
    have named : ∀ q p, s.named q p = true →
        (if Revision.fixed = .beforeAdoptionNaming then s.named else nameOn s.named k o) q p = true := by
      intro q p h
      rw [ite_eq_right (show ¬ (Revision.fixed = .beforeAdoptionNaming) by decide)]
      exact nameOn_of h
    intro p k' hs
    have hs' : s.stored p = some k' := hs
    obtain ⟨live, cov⟩ := inv p k' hs'
    refine ⟨live, ?_⟩
    by_cases hp : p = o
    · rw [hp] at hs'
      have e : k' = k := Option.some.inj (hs'.symm.trans sealedUnder)
      rw [hp, e]
      refine Or.inl ?_
      show (if Revision.fixed = .beforeAdoptionNaming then s.named else nameOn s.named k o) k o = true
      rw [ite_eq_right (show ¬ (Revision.fixed = .beforeAdoptionNaming) by decide)]
      exact nameOn_self _ _ _
    · exact cov.imp (named _ _)
        (fun h => show setClaim s.claim o r .free p k' ≠ .free by rw [setClaim_ne_obj hp]; exact h)
  | drop o r covered =>
    intro p k hs
    obtain ⟨live, cov⟩ := inv p k hs
    refine ⟨live, ?_⟩
    by_cases e : p = o ∧ k = r
    · obtain ⟨rfl, rfl⟩ := e
      exact Or.inl (covered hs)
    · exact cov.imp id (fun h => show setClaim s.claim o r .free p k ≠ .free by rw [setClaim_of_ne e]; exact h)
  | release _ =>
    intro p k hs
    exact inv p k hs
  | delete o _ _ =>
    intro p k hs
    have hs' : upd s.stored o none p = some k := hs
    by_cases hp : p = o
    · rw [hp, upd_same] at hs'
      cases hs'
    · rw [upd_ne hp] at hs'
      obtain ⟨live, cov⟩ := inv p k hs'
      exact ⟨live, cov.imp id
        (fun h => show upd s.claim o (fun _ => Hold.free) p k ≠ .free by rw [upd_ne hp]; exact h)⟩
  | retire r emptied unclaimed =>
    intro p k hs
    have hs' : s.stored p = some k := hs
    obtain ⟨live, cov⟩ := inv p k hs'
    have hk : k ≠ r := by
      intro e
      rw [e] at cov hs'
      rcases cov with n | c
      · rw [emptied p n] at hs'
        cases hs'
      · exact c (unclaimed p)
    exact ⟨(show upd s.ring r (applyDestroy (s.ring r)) k = .live by rw [upd_ne hk]; exact live), cov⟩

theorem reachable_inv {s : State R O} (h : Reachable .fixed s) : Inv s := by
  induction h with
  | init => exact init_inv
  | @step _ _ _ st ih => exact step_inv ih st

/-- Census K1. On every interleaving, every stored unit, adopted or not, referenced or not, keeps the keyring
that originally sealed it live: liveness reads one coverage record, which only `settle` moves. -/
theorem stored_units_keep_their_keyring {s : State R O} (h : Reachable .fixed s) :
    ∀ o k, s.stored o = some k → s.ring k = .live :=
  fun o k hs => ((reachable_inv h) o k hs).1

/-- The ordered projection compared by FrameHeader::matches_layout.
An absent column denotes the page key. Empty chunks still consume an entry. -/
structure ChunkAddress where
  page : Nat
  length : Nat
  column : Option Nat
  deriving DecidableEq

def matchesLayout : List ChunkAddress → List ChunkAddress → Bool
  | [], [] => true
  | a :: xs, b :: ys => decide (a = b) && matchesLayout xs ys
  | [], _ :: _ | _ :: _, [] => false

theorem matchesLayout_iff (xs ys : List ChunkAddress) :
    matchesLayout xs ys = true ↔ xs = ys := by
  induction xs generalizing ys with
  | nil => cases ys <;> simp [matchesLayout]
  | cons x xs ih => cases ys <;> simp [matchesLayout, ih]

/-- At the authenticated collision read, digest binding is needed only for
these two plaintexts. The keyring's liveness follows from custody. -/
theorem retry_adoption {s : State R O} (h : Reachable .fixed s) {o : O} {r k : R}
    (claimed : s.claim o r = .live) (stored : s.stored o = some k)
    (actual wanted : List ChunkAddress) (opened source : List UInt8)
    (digest : List UInt8 → Nat) (binding : digest opened = digest source → opened = source) :
    (matchesLayout actual wanted = true ∧ digest opened = digest source) ↔
      actual = wanted ∧ opened = source ∧ s.ring k = .live ∧ Step .fixed s s := by
  have live := stored_units_keep_their_keyring h o k stored
  constructor
  · rintro ⟨layout, same⟩
    exact ⟨(matchesLayout_iff _ _).mp layout, binding same, live,
      .adopt s o r k claimed stored live⟩
  · rintro ⟨rfl, rfl, _, _⟩
    exact ⟨(matchesLayout_iff _ _).mpr rfl, rfl⟩

theorem column_retry_conflict (size : Nat) :
    matchesLayout [⟨0, size, some 0⟩] [⟨0, size, some 1⟩] = false := by
  simp [matchesLayout]

/-- Scenario 6. On every interleaving, a unit a current root references, adopted or not, opens under the
keyring that originally sealed it: collection never retires that keyring while the unit is referenced. -/
theorem adopted_units_keep_their_keyring {s : State R O} (h : Reachable .fixed s) : Readable s :=
  fun o k _ hs => stored_units_keep_their_keyring h o k hs

/-- A keyring names only units it sealed, so its emptiness check waits for nothing it does not protect. -/
theorem publication_names_only_what_it_sealed {s t : State R O} (step : Step .fixed s t) :
    NamesOnlySealed s t := by
  intro q p h fresh
  cases step with
  | create _ => simp [fresh] at h
  | claim _ _ _ => simp [fresh] at h
  | upload _ _ _ _ _ => simp [fresh] at h
  | adopt _ _ _ _ _ _ => simp [fresh] at h
  | publish o r k _ sealedUnder _ =>
    by_cases hk : k = r
    · have h' : nameOn s.named r o q p = true := by simpa [hk] using h
      obtain ⟨hq, hp⟩ := nameOn_new h' fresh
      exact (show s.stored p = some q by rw [hq, hp, ← hk]; exact sealedUnder)
    · have h' : s.named q p = true := by simpa [hk] using h
      rw [fresh] at h'
      cases h'
  | crash _ _ _ => simp [fresh] at h
  | settle o _ k _ _ sealedUnder _ =>
    have h' : nameOn s.named k o q p = true := by
      have g := h
      rw [ite_eq_right (show ¬ (Revision.fixed = .beforeAdoptionNaming) by decide)] at g
      exact g
    obtain ⟨hq, hp⟩ := nameOn_new h' fresh
    exact (show s.stored p = some q by rw [hq, hp]; exact sealedUnder)
  | drop _ _ _ => simp [fresh] at h
  | release _ => simp [fresh] at h
  | delete _ _ _ => simp [fresh] at h
  | retire _ _ _ => simp [fresh] at h

/-- The KeyHome boundary on every step and every revision: a retired keyring stays retired
(`Keys.key_never_recreated`, Logkeeper `KeyHome.Advances.retained`). With `adopt` and `settle` requiring a
live keyring, neither adoption nor settlement resurrects a retired keyring, within `L_KEY` or after it. -/
theorem retired_keyring_stays_retired {rev : Revision} {s t : State R O} {k : R}
    (step : Step rev s t) (retired : s.ring k = .destroyed) : t.ring k = .destroyed := by
  cases step with
  | create r =>
    show upd s.ring r (applyCreate (s.ring r)) k = .destroyed
    by_cases hk : k = r
    · rw [hk, upd_same]
      rw [hk] at retired
      exact (congrArg applyCreate retired).trans rfl
    · rw [upd_ne hk]
      exact retired
  | retire r _ _ =>
    show upd s.ring r (applyDestroy (s.ring r)) k = .destroyed
    by_cases hk : k = r
    · rw [hk, upd_same]
      rw [hk] at retired
      exact (congrArg applyDestroy retired).trans rfl
    · rw [upd_ne hk]
      exact retired
  | claim _ _ _ => exact retired
  | upload _ _ _ _ _ => exact retired
  | adopt _ _ _ _ _ _ => exact retired
  | publish _ _ _ _ _ _ => exact retired
  | crash _ _ _ => exact retired
  | settle _ _ _ _ _ _ _ => exact retired
  | drop _ _ _ => exact retired
  | release _ => exact retired
  | delete _ _ _ => exact retired

/-- Steps between two successful reads of the same ring.
An unreadable sample supplies no endpoint. -/
inductive SampleSpan (rev : Revision) (first : State R O) : State R O → Prop where
  | same : SampleSpan rev first first
  | next {s t : State R O} : SampleSpan rev first s → Step rev s t → SampleSpan rev first t

theorem sampled_retirement_persists {rev : Revision} {s t : State R O} {k : R}
    (span : SampleSpan rev s t) (retired : s.ring k = .destroyed) : t.ring k = .destroyed := by
  induction span with
  | same => exact retired
  | next _ step ih => exact retired_keyring_stays_retired step ih

/-- A successful empty key-home read after a live observation cannot be pre-creation absence.
This is the premise used by KeyringWatch even when intermediate reads failed. -/
theorem live_then_missing_is_retired {rev : Revision} {s t : State R O} {k : R}
    (span : SampleSpan rev s t) (live : s.ring k = .live) (missing : t.ring k ≠ .live) :
    t.ring k = .destroyed := by
  suffices known : t.ring k = .live ∨ t.ring k = .destroyed from known.resolve_left missing
  clear missing
  induction span with
  | same => exact Or.inl live
  | next _ step ih =>
    rcases ih with held | retired
    · cases step with
      | create r => exact Or.inl (live_after_create held)
      | retire r _ _ =>
        by_cases h : k = r
        · subst r
          right
          simp [upd, held, applyDestroy, destroy]
        · left
          simp [upd, h, held]
      | _ => exact Or.inl held
    · exact Or.inr (retired_keyring_stays_retired step retired)

/-- Without a previous live read the same empty answer permits a successful first create. -/
theorem missing_before_creation_can_turn_live :
    KeyState.absent ≠ .live ∧ applyCreate .absent = .live := by decide

section Retained

open RTDB.Writer.RootLife

/-- The cut projects the positioned observation before considering any physical hold.
A catalog outside retention can still be held by a scan, upload, fork or birth. -/
def custody (s : Positioned) (retained held : Bool) : Bool × Bool :=
  let landed := retained && project s
  (landed || held, landed)

/-- Both collection and erasure walk the first component. Only the second transfers custody. -/
theorem transfer_requires_retained_coverage (s : Positioned) (retained held : Bool) :
    (custody s retained held).2 = true ↔ retained = true ∧ s.coveredAt.isSome = true := by
  simp [custody, project]

theorem withheld_protects_without_transfer (s : Positioned) (pending : s.coveredAt = none) :
    custody s true true = (true, false) := by
  simp [custody, project, pending]

theorem retired_has_no_extra_owner (s : Positioned) : custody s false false = (false, false) := by
  simp [custody]

theorem replay_same_cut (s t : Positioned) (same : s.coveredAt = t.coveredAt) (retained held : Bool) :
    custody s retained held = custody t retained held := by
  simp [custody, project, same]

/-- At the covered catalog's authenticated membership, release_rooted names the sealing
ring before releasing even an adopter's claim. The proof uses the actual fixed Step. -/
theorem transfer_keeps_sealer (cut : Positioned) (retained held : Bool)
    (transfer : (custody cut retained held).2 = true)
    {s : State R O} (reachable : Reachable .fixed s) (o : O) (r k : R)
    (claim : s.claim o r ≠ .free) (member : s.referenced o = true)
    (stored : s.stored o = some k) :
    cut.coveredAt.isSome = true ∧
    Reachable .fixed { s with named := nameOn s.named k o, claim := setClaim s.claim o r .free } := by
  have live := stored_units_keep_their_keyring reachable o k stored
  exact ⟨((transfer_requires_retained_coverage cut retained held).mp transfer).2,
    Reachable.step reachable (Step.settle s o r k claim member stored live)⟩

theorem names_persist {s t : State R O} (span : SampleSpan .fixed s t)
    {k : R} {o : O} (named : s.named k o = true) : t.named k o = true := by
  induction span with
  | same => exact named
  | next _ step ih =>
    cases step with
    | publish p r q _ _ _ =>
      by_cases h : q = r
      · subst q
        simpa using (nameOn_of (r := r) (o := p) ih)
      · simpa [h] using ih
    | settle _ _ _ _ _ _ _ => exact nameOn_of ih
    | _ => exact ih

/-- If the claim scan misses the transfer, the later name scan must see it.
The name persists during this observation interval while the same unit remains stored. -/
theorem claims_before_names {s t : State R O} (reachable : Reachable .fixed s)
    (o : O) (k : R) (stored : s.stored o = some k)
    (span : SampleSpan .fixed s t) :
    s.claim o k ≠ .free ∨ t.named k o = true := by
  rcases (reachable_inv reachable o k stored).2 with named | claimed
  · exact Or.inr (names_persist span named)
  · exact Or.inl claimed

/-- The earlier names read and the later claims read can both be empty across one real settle. -/
theorem names_before_claims_misses_transfer :
    ∃ s t : State Nat Unit, Reachable .fixed s ∧ Step .fixed s t ∧
      s.named 1 () = false ∧ t.claim () 1 = .free ∧ t.stored () = some 1 ∧ t.named 1 () = true := by
  have a := Reachable.step (Reachable.init (rev := .fixed) (R := Nat) (O := Unit)) (Step.create _ 1)
  have b := Reachable.step a (Step.claim _ () 1 (by decide))
  have c := Reachable.step b (Step.upload _ () 1 (by decide) (by decide) (by decide))
  have d := Reachable.step c (Step.crash _ () 1 (by decide))
  have e := Reachable.step d (Step.create _ 2)
  have f := Reachable.step e (Step.claim _ () 2 (by decide))
  have g := Reachable.step f (Step.adopt _ () 2 1 (by decide) (by decide) (by decide))
  have h := Reachable.step g (Step.publish _ () 2 1 (by decide) (by decide) (by decide))
  exact ⟨_, _, h, Step.settle _ () 1 1 (by decide) (by decide) (by decide) (by decide),
    by decide, by decide, by decide, by decide⟩

end Retained

section Controls

/-- Only the drop guard is removed. The prefix uses the fixed adoption and publication rules,
and the final destruction still requires both ordinary emptiness tests. -/
theorem unchecked_drop_retires_a_referenced_keyring :
    ∃ s t : State Nat Unit, Reachable .fixed s ∧ s.claim () 1 = .live ∧
      ¬ (s.stored () = some 1 → s.named 1 () = true) ∧
      Step .fixed { s with claim := setClaim s.claim () 1 .free } t ∧ ¬ Readable t := by
  have r1 := Reachable.step (Reachable.init (rev := .fixed) (R := Nat) (O := Unit))
    (Step.create _ 1)
  have r2 := Reachable.step r1 (Step.claim _ () 1 (by decide))
  have r3 := Reachable.step r2 (Step.upload _ () 1 (by decide) (by decide) (by decide))
  have r4 := Reachable.step r3 (Step.create _ 2)
  have r5 := Reachable.step r4 (Step.claim _ () 2 (by decide))
  have r6 := Reachable.step r5 (Step.adopt _ () 2 1 (by decide) (by decide) (by decide))
  have r7 := Reachable.step r6 (Step.publish _ () 2 1 (by decide) (by decide) (by decide))
  refine ⟨_, _, r7, by decide, by decide,
    Step.retire _ 1 (fun o => by cases o; decide) (fun o => by cases o; decide), ?_⟩
  intro readable
  exact absurd (readable () 1 (by decide) (by decide)) (by decide)

/-- RTDB #6. Writer 1 seals object `()` under keyring 1 and dies before `publish()`; writer 2 adopts it and
publishes a root referencing it; collection releases writer 1's ended claim because that root reaches the
object, and then retires keyring 1, which names nothing and which no claim names. Rejected by 5ce2b273ee's
parent; under `fixed`, `settle` names the unit on keyring 1 first. -/
theorem before_adoption_naming_retires_a_referenced_keyring :
    ∃ s : State Nat Unit, Reachable .beforeAdoptionNaming s ∧ ¬ Readable s := by
  have r1 := Reachable.step (Reachable.init (rev := .beforeAdoptionNaming) (R := Nat) (O := Unit))
    (Step.create _ 1)
  have r2 := Reachable.step r1 (Step.claim _ () 1 (by decide))
  have r3 := Reachable.step r2 (Step.upload _ () 1 (by decide) (by decide) (by decide))
  have r4 := Reachable.step r3 (Step.crash _ () 1 (by decide))
  have r5 := Reachable.step r4 (Step.create _ 2)
  have r6 := Reachable.step r5 (Step.claim _ () 2 (by decide))
  have r7 := Reachable.step r6 (Step.adopt _ () 2 1 (by decide) (by decide) (by decide))
  have r8 := Reachable.step r7 (Step.publish _ () 2 1 (by decide) (by decide) (by decide))
  have r9 := Reachable.step r8 (Step.settle _ () 1 1 (by decide) (by decide) (by decide) (by decide))
  have r10 := Reachable.step r9
    (Step.retire _ 1 (fun o => by cases o; decide) (fun o => by cases o; decide))
  refine ⟨_, r10, ?_⟩
  intro readable
  exact absurd (readable () 1 (by decide) (by decide)) (by decide)

/-- The same schedule under 5ce2b273ee: writer 2's own keyring 2 also names the unit keyring 1 sealed.
Rejected by 5ce2b273ee; `publication_names_only_what_it_sealed` excludes it. -/
theorem before_adopter_withdraws_names_a_unit_on_a_keyring_that_did_not_seal_it :
    ∃ s t : State Nat Unit, Reachable .beforeAdopterWithdraws s ∧ Step .beforeAdopterWithdraws s t ∧
      ¬ NamesOnlySealed s t := by
  have r1 := Reachable.step (Reachable.init (rev := .beforeAdopterWithdraws) (R := Nat) (O := Unit))
    (Step.create _ 1)
  have r2 := Reachable.step r1 (Step.claim _ () 1 (by decide))
  have r3 := Reachable.step r2 (Step.upload _ () 1 (by decide) (by decide) (by decide))
  have r4 := Reachable.step r3 (Step.crash _ () 1 (by decide))
  have r5 := Reachable.step r4 (Step.create _ 2)
  have r6 := Reachable.step r5 (Step.claim _ () 2 (by decide))
  have r7 := Reachable.step r6 (Step.adopt _ () 2 1 (by decide) (by decide) (by decide))
  refine ⟨_, _, r7, Step.publish _ () 2 1 (by decide) (by decide) (by decide), ?_⟩
  intro names
  exact absurd (names 2 () (by decide) (by decide)) (by decide)

end Controls

end RTDB.Erase.KeyringProvenance
