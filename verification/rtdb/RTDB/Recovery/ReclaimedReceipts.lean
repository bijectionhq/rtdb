import RTDB.Core.Resolve
import RTDB.Recovery.Install
import RTDB.Recovery.Tail

/-!
# Recovery from an image whose merges reclaimed receipts

A merge drops the receipt rows, live or redacted, whose horizon the retry floor passed (`spec/transaction.allium`).
An image records the highest floor its merges reclaimed under, and `head_image_with` refuses it where its head's own
floor is lower (`catalog/pages/root.rs`).
So the image holds the folded state without some rows that its own floor expired.

`reclaim` is that image and `receiptLog` its two local equations.
Every answer and every admission after any suffix is then the one of the whole log (`reclaimed_recovery`,
`reclaimed_admission`), also through the frame replay that may refuse (`reclaimed_frames`), from the image's bytes
(`reclaimed_install`) and over the retained pages (`reclaimed_tail`).
That the encoded image decodes to `reclaim` of the folded state is the boundary this stands on.
`Directory.tombstone_not_reclaimable` is the control: a row dropped before its horizon changes an answer.
-/

set_option linter.unusedSimpArgs false

namespace RTDB.Core.Resolve.Retained

variable {A : Type}

/-- The state without the rows that merges chose to drop. Only a row whose horizon the state's own floor reached goes. -/
def reclaim (dropped : Slot → Bool) (s : State A) : State A :=
  { s with rows := fun k => if dropped k && reached s.floor k.horizon then none else s.rows k }

/-- The same floor and the same row, a tombstone included, for every slot the floor has not expired. -/
def SameLive (left right : State A) : Prop :=
  left.floor = right.floor ∧ left.lastTx = right.lastTx ∧
    ∀ k, reached right.floor k.horizon = false → left.rows k = right.rows k

theorem SameLive.trans {a b c : State A} (first : SameLive a b) (second : SameLive b c) : SameLive a c :=
  ⟨first.1.trans second.1, first.2.1.trans second.2.1, fun k live =>
    (first.2.2 k (by rw [second.1]; exact live)).trans (second.2.2 k live)⟩

theorem reclaim_same_live (dropped : Slot → Bool) (s : State A) : SameLive (reclaim dropped s) s :=
  ⟨rfl, rfl, fun k live => by simp [reclaim, live]⟩

theorem same_live_admissible {left right : State A} (same : SameLive left right) (k : Slot) :
    admissible left k ↔ admissible right k := by
  obtain ⟨sameFloor, _, rows⟩ := same
  cases passed : reached right.floor k.horizon with
  | true => simp [admissible, sameFloor, passed]
  | false => simp [admissible, sameFloor, passed, rows k passed]

theorem step_same_live {left right : State A} (same : SameLive left right) (e : Event A) :
    SameLive (step left e) (step right e) := by
  have admits := same_live_admissible same
  obtain ⟨sameFloor, sameLast, rows⟩ := same
  cases e with
  | tx tx =>
    by_cases fresh : admissible right tx.request.slot
    · have freshLeft : admissible left tx.request.slot := (admits _).mpr fresh
      refine ⟨by simp [step, fresh, freshLeft, sameFloor], by simp [step, fresh, freshLeft], ?_⟩
      intro k live
      have before : reached right.floor k.horizon = false := by simpa [step, fresh] using live
      by_cases here : k = tx.request.slot
      · simp [step, fresh, freshLeft, here]
      · simp [step, fresh, freshLeft, here, rows k before]
    · have staleLeft : ¬ admissible left tx.request.slot := fun held => fresh ((admits _).mp held)
      have keptLeft : step left (.tx tx) = left := by simp [step, staleLeft]
      have keptRight : step right (.tx tx) = right := by simp [step, fresh]
      rw [keptLeft, keptRight]
      exact ⟨sameFloor, sameLast, rows⟩
  | erase _ =>
    refine ⟨sameFloor, sameLast, fun k live => ?_⟩
    have before : reached right.floor k.horizon = false := live
    simp [step, redact, rows k before]
  | restore _ _ =>
    refine ⟨sameFloor, sameLast, fun k live => ?_⟩
    have before : reached right.floor k.horizon = false := live
    simp [step, redact, rows k before]
  | floor t =>
    refine ⟨by simp [step, sameFloor], sameLast, fun k live => ?_⟩
    have before : reached right.floor k.horizon = false := by
      cases passed : reached right.floor k.horizon with
      | false => rfl
      | true =>
        rw [reached_step right k.horizon (.floor t) passed] at live
        cases live
    exact rows k before

theorem same_live_observe {left right : State A} (same : SameLive left right) (q : Query) (duration : Nat)
    (available caughtUp : Bool) :
    observe left q duration available caughtUp = observe right q duration available caughtUp := by
  obtain ⟨sameFloor, _, rows⟩ := same
  cases passed : reached right.floor q.slot.horizon with
  | true => simp [observe, sameFloor, passed]
  | false => simp [observe, sameFloor, passed, rows q.slot passed]

/-- The receipt log over an image that lost any of its expired rows. -/
def receiptLog (dropped : Slot → Bool) : _root_.Logkeeper.Recovery.FoldableLog (Event A) (State A) (State A) where
  init := ⟨none, (fun _ => none), none⟩
  step := step
  checkpoint := reclaim dropped
  restore := fun image => image
  Agree := SameLive
  checkpoint_sound := reclaim_same_live dropped
  step_homomorphism := fun _ _ entry same => step_same_live same entry

/-- What a recovery from such an image holds, against the whole log. -/
theorem reclaimed_same_live (dropped : Slot → Bool) (xs ys : List (Event A)) :
    SameLive (ys.foldl step (reclaim dropped (project xs))) (project (xs ++ ys)) :=
  (receiptLog dropped).commutes xs ys

/-- Every status, retry and publication probe is answered as over the whole log. -/
theorem reclaimed_recovery (dropped : Slot → Bool) (xs ys : List (Event A)) (q : Query) (duration : Nat)
    (available caughtUp : Bool) :
    observe (ys.foldl step (reclaim dropped (project xs))) q duration available caughtUp =
      observe (project (xs ++ ys)) q duration available caughtUp :=
  same_live_observe (reclaimed_same_live dropped xs ys) q duration available caughtUp

/-- No dropped row lets its key be decided again. -/
theorem reclaimed_admission (dropped : Slot → Bool) (xs ys : List (Event A)) (k : Slot) :
    admissible (ys.foldl step (reclaim dropped (project xs))) k ↔ admissible (project (xs ++ ys)) k :=
  same_live_admissible (reclaimed_same_live dropped xs ys) k

/-- An image taken of a recovered state, whose merges reclaimed more, still stands for the whole log. -/
theorem reclaimed_again (first second : Slot → Bool) (xs ys zs : List (Event A)) :
    SameLive (zs.foldl step (reclaim second (ys.foldl step (reclaim first (project xs)))))
      (project (xs ++ ys ++ zs)) := by
  have again : SameLive (reclaim second (ys.foldl step (reclaim first (project xs)))) (project (xs ++ ys)) :=
    (reclaim_same_live second _).trans (reclaimed_same_live first xs ys)
  rw [checkpoint (xs ++ ys) zs]
  exact (receiptLog second).replay_agrees zs _ _ again

/-- From the bytes of such an image and the retained records after it: the installed state agrees with the whole log. -/
theorem reclaimed_install {Encoded Digest : Type} {hashed : Encoded → Prop} (dropped : Slot → Bool)
    (codec : RTDB.Recovery.Image.Codec (State A) Encoded Digest) (version : Nat) (image : Encoded)
    (source : List (Event A)) (through target : Nat) (ordered : through ≤ target) (available : target ≤ source.length)
    (allowed : RTDB.Recovery.Image.supported codec.current version = true)
    (rootMatches : codec.root image =
      codec.root (codec.checkpoint version (reclaim dropped (project (source.take through)))))
    (bindsImage : ∀ left right, hashed left → hashed right → codec.root left = codec.root right → left = right)
    (read : hashed image)
    (built : hashed (codec.checkpoint version (reclaim dropped (project (source.take through))))) :
    ∃ base, codec.restore image = .ok base ∧
      SameLive (((source.take target).drop through).foldl step base) (project (source.take target)) := by
  obtain ⟨cut, opened, _, suffix, covers⟩ :=
    RTDB.Recovery.Install.certified_image_installs (log := (receiptLog dropped).toResumable) codec version
      (reclaim dropped (project (source.take through))) image source through target ordered available
      ((receiptLog dropped).covers_checkpoint (source.take through)) allowed rootMatches bindsImage read built
  rw [RTDB.Recovery.Install.install, suffix] at covers
  exact ⟨cut.readableBase, opened, covers⟩

/-- The same over the pages of the retained log, as the native scan accepts them. -/
theorem reclaimed_tail (dropped : Slot → Bool) (source : List (Event A)) (target through : Nat)
    (reads : List (RTDB.Recovery.Tail.Read (Event A))) (out : List (Nat × Event A))
    (auth : RTDB.Recovery.Tail.Authentic source reads)
    (scanned : RTDB.Recovery.Tail.scan target (through + 1) reads = .ok out) :
    SameLive ((out.map Prod.snd).foldl step (reclaim dropped (project (source.take through))))
      (project (source.take target)) :=
  RTDB.Recovery.Tail.resumed (receiptLog dropped).toResumable source target through reads out _
    ((receiptLog dropped).covers_checkpoint (source.take through)) auth scanned

/-- The frame replay over such an image: when every frame opens it succeeds, and agrees with the whole log. -/
theorem reclaimed_frames {V : Type} (dropped : Slot → Bool) (xs : List (Event A))
    (decode : Framed V → Option (List (Event A))) (frames : List (Framed V))
    (groups : List (List (Event A))) (opened : frames.mapM decode = some groups) :
    ∃ recovered, installed (reclaim dropped (project xs)) decode frames = some recovered ∧
      SameLive recovered (project (xs ++ groups.flatten)) :=
  ⟨_, installed_groups _ decode frames groups opened, reclaimed_same_live dropped xs groups.flatten⟩

end RTDB.Core.Resolve.Retained
