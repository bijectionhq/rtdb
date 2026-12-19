import RTDB.Erase.Keys

set_option autoImplicit false

/-!
Keyring provenance (scenario 6, RTDB 5ce2b273ee).

Every stored unit carries the publication keyring that originally sealed it, and every interleaving of
writers, their crashes, adoption of an existing unit by a later writer, publication, root release,
orphan deletion and keyring retirement keeps each referenced unit's keyring live.
A keyring's state is `Keys.KeyState`, whose `key_never_recreated` is the KeyHome boundary consumed here:
a retired keyring is never live again (Logkeeper `KeyHome.Advances.retained`).
Names are the both-region view: `UnitKeyrings::publish_names` answers only once the recovery region
holds the revision (`Keyrings::update_in_step`), so regional repair reads the same names.

Code map:
`claim` is `UploadTag::tag`; `upload` is `UnitStore::store` under `PublicationKeys::assign`;
`adopt` is `UnitStore::existing_stream` followed by `PublicationKeys::adopted`;
`publish` is `PublicationKeys::publish` before the `Publish` append; `crash` ends a writer epoch;
`release` supersedes a root; `delete` and `retire` are `Reclamation::collect_orphans` and `puncture_retired`.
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

/-- A live upload claim: the claimant's publication keyring, and whether its upload has returned. -/
structure Claim (Ring : Type) where
  ring : Ring
  sealed : Bool
  deriving DecidableEq

structure State (Ring Obj : Type) where
  ring : Ring → KeyState
  named : Ring → Obj → Bool
  stored : Obj → Option Ring
  claim : Obj → Option (Claim Ring)
  referenced : Obj → Bool

def init : State R O :=
  ⟨fun _ => .absent, fun _ _ => false, fun _ => none, fun _ => none, fun _ => false⟩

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

/-- No live claim names keyring `r`: collection's `has_other_claims` check. -/
def claimFree (r : R) : Option (Claim R) → Bool
  | none => true
  | some c => decide (c.ring ≠ r)

theorem claimFree_ring {r : R} {claim : Option (Claim R)} {c : Claim R}
    (free : claimFree r claim = true) (h : claim = some c) : c.ring ≠ r := by
  subst h
  exact of_decide_eq_true free

/-- The revisions the negative controls separate. -/
inductive Revision where
  /-- 5ce2b273ee's parent: adoption names nothing. -/
  | beforeAdoptionNaming
  /-- 5ce2b273ee: adoption names the original keyring, and the adopter's keyring names the unit too. -/
  | beforeAdopterWithdraws
  /-- Phase 17 lane 06: the adopter's keyring names only units it sealed. -/
  | fixed
  deriving DecidableEq

/-- Every interleaving of every actor's step: any writer, any object, any keyring, in any order. -/
inductive Step (rev : Revision) : State R O → State R O → Prop where
  /-- `PublicationKeys::assign` creates its keyring at the first upload; a retired keyring stays retired. -/
  | create (s : State R O) (r : R) :
      Step rev s { s with ring := upd s.ring r (applyCreate (s.ring r)) }
  /-- `UploadTag::tag` claims the object for the claimant's keyring before uploading. -/
  | claim (s : State R O) (o : O) (r : R) (free : s.claim o = none) :
      Step rev s { s with claim := upd s.claim o (some ⟨r, false⟩) }
  /-- A create-only upload sealed under the claimant's live keyring. -/
  | upload (s : State R O) (o : O) (r : R) (claimed : s.claim o = some ⟨r, false⟩)
      (live : s.ring r = .live) (absent : s.stored o = none) :
      Step rev s { s with stored := upd s.stored o (some r), claim := upd s.claim o (some ⟨r, true⟩) }
  /-- The key already holds a unit sealed under `k`, opened and named under a live `k`. -/
  | adopt (s : State R O) (o : O) (r k : R) (claimed : s.claim o = some ⟨r, false⟩)
      (existing : s.stored o = some k) (live : s.ring k = .live) :
      Step rev s { s with
        named := if rev = .beforeAdoptionNaming then s.named else nameOn s.named k o,
        claim := upd s.claim o (some ⟨r, true⟩) }
  /-- The claimant names its objects on its own live keyring, then its `Publish` references them. -/
  | publish (s : State R O) (o : O) (r k : R) (claimed : s.claim o = some ⟨r, true⟩)
      (sealedUnder : s.stored o = some k) (live : s.ring r = .live) :
      Step rev s { s with
        named := if rev = .fixed ∧ k ≠ r then s.named else nameOn s.named r o,
        referenced := upd s.referenced o true }
  /-- The claimant's writer epoch ends. -/
  | crash (s : State R O) (o : O) :
      Step rev s { s with claim := upd s.claim o none }
  /-- A later root supersedes every root referencing the object. -/
  | release (s : State R O) (o : O) :
      Step rev s { s with referenced := upd s.referenced o false }
  /-- Orphan collection deletes an object no live claim and no current root keeps. -/
  | delete (s : State R O) (o : O) (unclaimed : s.claim o = none) (unreferenced : s.referenced o = false) :
      Step rev s { s with stored := upd s.stored o none }
  /-- Collection retires a keyring once nothing it names is stored and no live claim names it. -/
  | retire (s : State R O) (r : R) (emptied : ∀ o, s.named r o = true → s.stored o = none)
      (unclaimed : ∀ o, claimFree r (s.claim o) = true) :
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

def Inv (s : State R O) : Prop :=
  (∀ o, s.referenced o = true → ∃ k, s.stored o = some k) ∧
  (∀ o k, s.referenced o = true → s.stored o = some k → s.ring k = .live ∧ s.named k o = true) ∧
  (∀ o c k, s.claim o = some c → c.sealed = true → s.stored o = some k →
    s.ring k = .live ∧ (k = c.ring ∨ s.named k o = true))

theorem init_inv : Inv (init : State R O) := by
  refine ⟨?_, ?_, ?_⟩
  · intro _ h
    exact absurd h (by simp [init])
  · intro _ _ h
    exact absurd h (by simp [init])
  · intro _ _ _ h
    exact absurd h (by simp [init])

theorem live_after_create {ring : R → KeyState} {r k : R} (h : ring k = .live) :
    upd ring r (applyCreate (ring r)) k = .live := by
  by_cases hk : k = r
  · subst hk
    rw [upd_same]
    exact (congrArg applyCreate h).trans rfl
  · rw [upd_ne hk, h]

theorem step_inv {s t : State R O} (inv : Inv s) (step : Step .fixed s t) : Inv t := by
  obtain ⟨refd, reads, claims⟩ := inv
  cases step with
  | create _ _ =>
    refine ⟨refd, ?_, ?_⟩
    · intro o k hr hs
      obtain ⟨live, named⟩ := reads o k hr hs
      exact ⟨live_after_create live, named⟩
    · intro o c k hc hsealed hs
      obtain ⟨live, prov⟩ := claims o c k hc hsealed hs
      exact ⟨live_after_create live, prov⟩
  | claim s o r _ =>
    refine ⟨refd, reads, ?_⟩
    intro p c k hc hsealed hs
    have hc' : upd s.claim o (some ⟨r, false⟩) p = some c := hc
    by_cases hp : p = o
    · rw [hp, upd_same] at hc'
      cases hc'
      exact absurd hsealed (by simp)
    · rw [upd_ne hp] at hc'
      exact claims p c k hc' hsealed hs
  | upload s o r _ live absent =>
    refine ⟨?_, ?_, ?_⟩
    · intro p hr
      by_cases hp : p = o
      · rw [hp]
        exact ⟨r, upd_same _ _ _⟩
      · obtain ⟨k, hk⟩ := refd p hr
        exact ⟨k, (show upd s.stored o (some r) p = some k by rw [upd_ne hp]; exact hk)⟩
    · intro p k hr hs
      have hs' : upd s.stored o (some r) p = some k := hs
      by_cases hp : p = o
      · obtain ⟨k', hk'⟩ := refd p hr
        rw [hp, absent] at hk'
        cases hk'
      · rw [upd_ne hp] at hs'
        exact reads p k hr hs'
    · intro p c k hc hsealed hs
      have hc' : upd s.claim o (some ⟨r, true⟩) p = some c := hc
      have hs' : upd s.stored o (some r) p = some k := hs
      by_cases hp : p = o
      · rw [hp, upd_same] at hc' hs'
        cases hc'
        cases hs'
        exact ⟨live, Or.inl rfl⟩
      · rw [upd_ne hp] at hc' hs'
        exact claims p c k hc' hsealed hs'
  | adopt s o r k _ existing live =>
    have named : ∀ q p, s.named q p = true →
        (if Revision.fixed = .beforeAdoptionNaming then s.named else nameOn s.named k o) q p = true := by
      intro q p h
      rw [ite_eq_right (show ¬ (Revision.fixed = .beforeAdoptionNaming) by decide)]
      exact nameOn_of h
    refine ⟨refd, ?_, ?_⟩
    · intro p k' hr hs
      obtain ⟨l, n⟩ := reads p k' hr hs
      exact ⟨l, named _ _ n⟩
    · intro p c k' hc hsealed hs
      have hc' : upd s.claim o (some ⟨r, true⟩) p = some c := hc
      have hs' : s.stored p = some k' := hs
      by_cases hp : p = o
      · rw [hp, existing] at hs'
        cases hs'
        refine ⟨live, Or.inr ?_⟩
        rw [ite_eq_right (show ¬ (Revision.fixed = .beforeAdoptionNaming) by decide), hp]
        exact nameOn_self _ _ _
      · rw [upd_ne hp] at hc'
        obtain ⟨l, prov⟩ := claims p c k' hc' hsealed hs
        exact ⟨l, prov.imp id (named _ _)⟩
  | publish s o r k claimed sealedUnder _ =>
    have named : ∀ q p, s.named q p = true →
        (if Revision.fixed = .fixed ∧ k ≠ r then s.named else nameOn s.named r o) q p = true := by
      intro q p h
      by_cases hk : k = r
      · rw [ite_eq_right (show ¬ (Revision.fixed = .fixed ∧ k ≠ r) from fun c => c.2 hk)]
        exact nameOn_of h
      · rw [ite_eq_left (show Revision.fixed = .fixed ∧ k ≠ r from ⟨rfl, hk⟩)]
        exact h
    obtain ⟨liveK, prov⟩ := claims o ⟨r, true⟩ k claimed rfl sealedUnder
    have namedK : (if Revision.fixed = .fixed ∧ k ≠ r then s.named else nameOn s.named r o) k o = true := by
      by_cases hk : k = r
      · rw [ite_eq_right (show ¬ (Revision.fixed = .fixed ∧ k ≠ r) from fun c => c.2 hk), hk]
        exact nameOn_self _ _ _
      · rcases prov with e | n
        · exact absurd e hk
        · exact named _ _ n
    refine ⟨?_, ?_, ?_⟩
    · intro p hr
      have hr' : upd s.referenced o true p = true := hr
      by_cases hp : p = o
      · rw [hp]
        exact ⟨k, sealedUnder⟩
      · rw [upd_ne hp] at hr'
        exact refd p hr'
    · intro p k' hr hs
      have hr' : upd s.referenced o true p = true := hr
      have hs' : s.stored p = some k' := hs
      by_cases hp : p = o
      · rw [hp, sealedUnder] at hs'
        cases hs'
        rw [hp]
        exact ⟨liveK, namedK⟩
      · rw [upd_ne hp] at hr'
        obtain ⟨l, n⟩ := reads p k' hr' hs
        exact ⟨l, named _ _ n⟩
    · intro p c k' hc hsealed hs
      obtain ⟨l, prov'⟩ := claims p c k' hc hsealed hs
      exact ⟨l, prov'.imp id (named _ _)⟩
  | crash s o =>
    refine ⟨refd, reads, ?_⟩
    intro p c k hc hsealed hs
    have hc' : upd s.claim o none p = some c := hc
    by_cases hp : p = o
    · rw [hp, upd_same] at hc'
      cases hc'
    · rw [upd_ne hp] at hc'
      exact claims p c k hc' hsealed hs
  | release s o =>
    refine ⟨?_, ?_, claims⟩
    · intro p hr
      have hr' : upd s.referenced o false p = true := hr
      by_cases hp : p = o
      · rw [hp, upd_same] at hr'
        cases hr'
      · rw [upd_ne hp] at hr'
        exact refd p hr'
    · intro p k hr hs
      have hr' : upd s.referenced o false p = true := hr
      by_cases hp : p = o
      · rw [hp, upd_same] at hr'
        cases hr'
      · rw [upd_ne hp] at hr'
        exact reads p k hr' hs
  | delete s o unclaimed unreferenced =>
    refine ⟨?_, ?_, ?_⟩
    · intro p hr
      have hr' : s.referenced p = true := hr
      by_cases hp : p = o
      · rw [hp, unreferenced] at hr'
        cases hr'
      · obtain ⟨k, hk⟩ := refd p hr'
        exact ⟨k, (show upd s.stored o none p = some k by rw [upd_ne hp]; exact hk)⟩
    · intro p k hr hs
      have hr' : s.referenced p = true := hr
      have hs' : upd s.stored o none p = some k := hs
      by_cases hp : p = o
      · rw [hp, unreferenced] at hr'
        cases hr'
      · rw [upd_ne hp] at hs'
        exact reads p k hr' hs'
    · intro p c k hc hsealed hs
      have hc' : s.claim p = some c := hc
      have hs' : upd s.stored o none p = some k := hs
      by_cases hp : p = o
      · rw [hp, unclaimed] at hc'
        cases hc'
      · rw [upd_ne hp] at hs'
        exact claims p c k hc' hsealed hs'
  | retire s r emptied unclaimed =>
    refine ⟨refd, ?_, ?_⟩
    · intro p k hr hs
      have hs' : s.stored p = some k := hs
      obtain ⟨l, n⟩ := reads p k hr hs
      have hk : k ≠ r := by
        intro e
        rw [e] at n
        rw [emptied p n] at hs'
        cases hs'
      exact ⟨(show upd s.ring r (applyDestroy (s.ring r)) k = .live by rw [upd_ne hk]; exact l), n⟩
    · intro p c k hc hsealed hs
      have hc' : s.claim p = some c := hc
      have hs' : s.stored p = some k := hs
      obtain ⟨l, prov⟩ := claims p c k hc' hsealed hs
      have hk : k ≠ r := by
        intro e
        rcases prov with e' | n
        · exact claimFree_ring (unclaimed p) hc' (e'.symm.trans e)
        · rw [e] at n
          rw [emptied p n] at hs'
          cases hs'
      exact ⟨(show upd s.ring r (applyDestroy (s.ring r)) k = .live by rw [upd_ne hk]; exact l), prov⟩

theorem reachable_inv {s : State R O} (h : Reachable .fixed s) : Inv s := by
  induction h with
  | init => exact init_inv
  | @step _ _ _ st ih => exact step_inv ih st

/-- Scenario 6. On every interleaving, a unit a current root references, adopted or not, opens under the
keyring that originally sealed it: collection never retires that keyring while the unit is referenced. -/
theorem adopted_units_keep_their_keyring {s : State R O} (h : Reachable .fixed s) : Readable s :=
  fun o k hr hs => ((reachable_inv h).2.1 o k hr hs).1

/-- A keyring names only units it sealed, so its emptiness check waits for nothing it does not protect. -/
theorem publication_names_only_what_it_sealed {s t : State R O} (step : Step .fixed s t) :
    NamesOnlySealed s t := by
  intro q p h fresh
  cases step with
  | create _ _ => simp [fresh] at h
  | claim _ _ _ _ => simp [fresh] at h
  | upload _ _ _ _ _ _ => simp [fresh] at h
  | adopt s o _ k _ existing _ =>
    have h' : nameOn s.named k o q p = true := by
      have g := h
      simp only [ite_eq_right (show ¬ (Revision.fixed = .beforeAdoptionNaming) by decide)] at g
      exact g
    obtain ⟨hq, hp⟩ := nameOn_new h' fresh
    exact (show s.stored p = some q by rw [hq, hp]; exact existing)
  | publish s o r k _ sealedUnder _ =>
    by_cases hk : k = r
    · have h' : nameOn s.named r o q p = true := by
        have g := h
        simp only [ite_eq_right (show ¬ (Revision.fixed = .fixed ∧ k ≠ r) from fun c => c.2 hk)] at g
        exact g
      obtain ⟨hq, hp⟩ := nameOn_new h' fresh
      exact (show s.stored p = some q by rw [hq, hp, ← hk]; exact sealedUnder)
    · have h' : s.named q p = true := by
        have g := h
        simp only [ite_eq_left (show Revision.fixed = .fixed ∧ k ≠ r from ⟨rfl, hk⟩)] at g
        exact g
      rw [fresh] at h'
      cases h'
  | crash _ _ => simp [fresh] at h
  | release _ _ => simp [fresh] at h
  | delete _ _ _ _ => simp [fresh] at h
  | retire _ _ _ _ => simp [fresh] at h

/-- The KeyHome boundary on every step and every revision: a retired keyring stays retired
(`Keys.key_never_recreated`, Logkeeper `KeyHome.Advances.retained`). With `adopt` requiring a live keyring,
adoption never resurrects a retired keyring, within `L_KEY` or after it. -/
theorem retired_keyring_stays_retired {rev : Revision} {s t : State R O} {k : R}
    (step : Step rev s t) (retired : s.ring k = .destroyed) : t.ring k = .destroyed := by
  cases step with
  | create s r =>
    show upd s.ring r (applyCreate (s.ring r)) k = .destroyed
    by_cases hk : k = r
    · rw [hk, upd_same]
      rw [hk] at retired
      exact (congrArg applyCreate retired).trans rfl
    · rw [upd_ne hk]
      exact retired
  | retire s r _ _ =>
    show upd s.ring r (applyDestroy (s.ring r)) k = .destroyed
    by_cases hk : k = r
    · rw [hk, upd_same]
      rw [hk] at retired
      exact (congrArg applyDestroy retired).trans rfl
    · rw [upd_ne hk]
      exact retired
  | claim _ _ _ _ => exact retired
  | upload _ _ _ _ _ _ => exact retired
  | adopt _ _ _ _ _ _ _ => exact retired
  | publish _ _ _ _ _ _ _ => exact retired
  | crash _ _ => exact retired
  | release _ _ => exact retired
  | delete _ _ _ _ => exact retired

section Controls

/-- Writer 1 seals object `()` under keyring 1 and dies before `publish()`; writer 2 adopts it, publishes a root
referencing it, and collection retires keyring 1, which names nothing. Rejected by 5ce2b273ee's parent. -/
theorem before_adoption_naming_retires_a_referenced_keyring :
    ∃ s : State Nat Unit, Reachable .beforeAdoptionNaming s ∧ ¬ Readable s := by
  have r1 := Reachable.step (Reachable.init (rev := .beforeAdoptionNaming) (R := Nat) (O := Unit))
    (Step.create _ 1)
  have r2 := Reachable.step r1 (Step.claim _ () 1 (by decide))
  have r3 := Reachable.step r2 (Step.upload _ () 1 (by decide) (by decide) (by decide))
  have r4 := Reachable.step r3 (Step.crash _ ())
  have r5 := Reachable.step r4 (Step.create _ 2)
  have r6 := Reachable.step r5 (Step.claim _ () 2 (by decide))
  have r7 := Reachable.step r6 (Step.adopt _ () 2 1 (by decide) (by decide) (by decide))
  have r8 := Reachable.step r7 (Step.publish _ () 2 1 (by decide) (by decide) (by decide))
  have r9 := Reachable.step r8
    (Step.retire _ 1 (fun o => by cases o; decide) (fun o => by cases o; decide))
  refine ⟨_, r9, ?_⟩
  intro readable
  exact absurd (readable () 1 (by decide) (by decide)) (by decide)

/-- The same schedule under 5ce2b273ee: adoption names keyring 1, but writer 2's own keyring 2 also names the
unit keyring 1 sealed. Rejected by 5ce2b273ee; `publication_names_only_what_it_sealed` excludes it. -/
theorem before_adopter_withdraws_names_a_unit_on_a_keyring_that_did_not_seal_it :
    ∃ s t : State Nat Unit, Reachable .beforeAdopterWithdraws s ∧ Step .beforeAdopterWithdraws s t ∧
      ¬ NamesOnlySealed s t := by
  have r1 := Reachable.step (Reachable.init (rev := .beforeAdopterWithdraws) (R := Nat) (O := Unit))
    (Step.create _ 1)
  have r2 := Reachable.step r1 (Step.claim _ () 1 (by decide))
  have r3 := Reachable.step r2 (Step.upload _ () 1 (by decide) (by decide) (by decide))
  have r4 := Reachable.step r3 (Step.crash _ ())
  have r5 := Reachable.step r4 (Step.create _ 2)
  have r6 := Reachable.step r5 (Step.claim _ () 2 (by decide))
  have r7 := Reachable.step r6 (Step.adopt _ () 2 1 (by decide) (by decide) (by decide))
  refine ⟨_, _, r7, Step.publish _ () 2 1 (by decide) (by decide) (by decide), ?_⟩
  intro names
  exact absurd (names 2 () (by decide) (by decide)) (by decide)

end Controls

end RTDB.Erase.KeyringProvenance
