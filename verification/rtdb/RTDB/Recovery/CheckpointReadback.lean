import RTDB.Recovery.Cover
import RTDB.Recovery.Tail

set_option linter.unusedSimpArgs false

/-!
# Checkpoint readback correspondence

`Committed::open` decodes the retained frames, projects each singleton
`RootPublish` beacon to an announcement and runs `checkpoint::select`, one
`checkpoint::placement` per announcement.
`catalog::roots::open` then reads the selected object and accepts it only through
`readback::names_publication`, `readback::same_image` and `readback::covered_head`.
The warm reader continues from the installed cut with `replay_order::resume` and,
when a record is held, compares the first reread frame through `anchor::readback`.

This module states those native checks over the values the caller actually
compares, composes them with `Cover.Opening` and `Tail.resume`, and separates
the stale catalog, wrong file, gap and time-mismatch histories.
The `checkpoint_readback` link area relates each scalar check to its Rust contract.
The theorems quantify over the projected announcements, not over a particular
decoder callback, so no identity of the callback with a reference decoder is assumed.
-/

namespace RTDB.Recovery.CheckpointReadback

open RTDB.Recovery.Cover

/-- `catalog::readback::TOP_PAGE_SEQ`: the two high tag bits of the top-page subspace. -/
def topPage : Nat := 0xc000000000000000

/-- The object name and digest of a fetched root name the published cut and root. -/
def namesPublication [DecidableEq D] (seq through : Nat) (stored expected : D) : Bool :=
  decide (seq = topPage + through ∧ stored = expected)

/-- The top digest reconstructed from the visited pages and the fold digest bound to it. -/
def sameImage [DecidableEq D] (observedTop observedFold top fold : D) : Bool :=
  decide (observedTop = top ∧ observedFold = fold)

/-- The installed fold metadata lies at or below the published frontier at its recorded time. -/
def coveredHead (applied frontier : Nat) (recorded published : Int) : Bool :=
  decide (applied ≤ frontier ∧ recorded = published)

/-- `anchor::digest_match`: a held digest settles the warm comparison of the reread bytes. -/
def digestMatch [DecidableEq H] (held : Option H) (observed : H) : Option Bool :=
  held.map fun previous => decide (previous = observed)

/-- The `RootPublish` fields the native open compares. -/
structure Published (D : Type) where
  through : Nat
  frontier : Nat
  tThrough : Int
  root : D
  fold : D

/-- One retained publication: the position of its beacon and what it publishes. -/
structure Announced (D : Type) where
  position : Nat
  published : Published D

/-- What `roots::open` observes after reading the named object: its sequence and
stored digest, the top and fold digests reconstructed from the visited pages, and
the restored head's version and system time. -/
structure Installed (D : Type) where
  seq : Nat
  object : D
  top : D
  fold : D
  version : Nat
  time : Int

variable {D : Type}

/-- The three native readback checks of `roots::open`, in source order. -/
def accepts [DecidableEq D] (i : Installed D) (p : Published D) : Bool :=
  namesPublication i.seq p.through i.object p.root &&
    sameImage i.top i.fold p.root p.fold &&
    coveredHead i.version p.frontier i.time p.tThrough

theorem accepts_iff [DecidableEq D] (i : Installed D) (p : Published D) :
    accepts i p = true ↔
      i.seq = topPage + p.through ∧ i.object = p.root ∧ i.top = p.root ∧
        i.fold = p.fold ∧ i.version ≤ p.frontier ∧ i.time = p.tThrough := by
  simp [accepts, namesPublication, sameImage, coveredHead, and_assoc]

/-- The opening input for a read to `target`: the image cut is the published cut. -/
def toBase (target : Nat) (a : Announced D) : AnnouncedBase (Published D) Unit :=
  ⟨a.position, ⟨a.published, a.published.through, target, []⟩⟩

/-- `checkpoint::select` on a total projection: one placement per announcement. -/
def nativeStep (p t : Nat) (s : Opening.Scan (Published D) Unit) (a : Announced D) :
    Opening.Scan (Published D) Unit :=
  (Opening.place p t a.published.through a.position).apply p t s ⟨a.published, a.published.through, t, []⟩

def native (p t : Nat) (xs : List (Announced D)) : Opening.Scan (Published D) Unit :=
  xs.foldl (nativeStep p t) .empty

theorem native_scan (p t : Nat) (xs : List (Announced D)) :
    native p t xs = Opening.scan p t (xs.map (toBase t)) := by
  unfold native Opening.scan
  rw [List.foldl_map]
  congr 1
  funext s a
  exact (Opening.advance_place p t s (toBase t a)).symm

theorem native_answer (p t : Nat) (xs : List (Announced D)) :
    (native p t xs).answer = Opening.answer p t (xs.map (toBase t)) := by
  rw [native_scan, Opening.scan_correct]

/-- An image answer names the last eligible announcement, admitted at the predecessor. -/
theorem image_selected {K : Type} {p t anchor : Nat} {future : Bool}
    {roots : List (AnnouncedBase (Published D) K)} {e : Edges (Published D) K}
    {basis : Option (Edges (Published D) K)}
    (found : Opening.answer p t roots = .image anchor future e basis) :
    ∃ b, selected roots t = some b ∧ b.edges = e ∧ p ≤ e.through ∧ e.through ≤ t ∧ b ∈ roots ∧
      anchor = (if t < b.position then b.edges.through else b.position) ∧
      future = decide (t < b.position) := by
  unfold Opening.answer at found
  split at found
  · cases found
  · rename_i b choice
    split at found
    · rename_i admitted
      cases found
      obtain ⟨member, bound⟩ := List.mem_filter.mp (List.mem_of_getLast? choice)
      exact ⟨b, choice, rfl, by simpa [admitsCheckpoint] using admitted,
        of_decide_eq_true bound, member, rfl, rfl⟩
    · cases found

/-- **Readback correspondence.** If the native scan answers an image and the
native open accepts the object it read, the installed object is the one named
for that exact cut, its visited pages reconstruct the published root and fold,
its metadata is covered at the published time, the cut lies between the physical
predecessor and the target, and the warm reader's first unapplied position is
the successor of that cut (or the read is already current). -/
theorem opened [DecidableEq D] {p t anchor : Nat} {future : Bool} {xs : List (Announced D)}
    {e : Edges (Published D) Unit} {basis : Option (Edges (Published D) Unit)} (i : Installed D)
    (found : (native p t xs).answer = .image anchor future e basis)
    (accepted : accepts i e.imageRoot = true) :
    (∃ a ∈ xs, e.imageRoot = a.published ∧ e.through = a.published.through ∧
        anchor = (if t < a.position then a.published.through else a.position)) ∧
      p ≤ e.imageRoot.through ∧ e.imageRoot.through ≤ t ∧
      i.seq = topPage + e.imageRoot.through ∧ i.object = e.imageRoot.root ∧
      i.top = e.imageRoot.root ∧ i.fold = e.imageRoot.fold ∧
      i.version ≤ e.imageRoot.frontier ∧ i.time = e.imageRoot.tThrough ∧
      Tail.resume e.imageRoot.through t false =
        (if e.imageRoot.through = t then .current else .advance (e.imageRoot.through + 1)) := by
  rw [native_answer] at found
  obtain ⟨b, -, edges, lower, upper, member, anchored, -⟩ := image_selected found
  obtain ⟨a, mem, rfl⟩ := List.mem_map.mp member
  subst edges
  obtain ⟨seq, object, top, fold, version, time⟩ := (accepts_iff i _).mp accepted
  refine ⟨⟨a, mem, rfl, rfl, anchored⟩, lower, upper, seq, object, top, fold, version, time, ?_⟩
  have valid : ¬ t < a.published.through := Nat.not_lt.mpr upper
  unfold Tail.resume
  by_cases same : a.published.through = t
  · simp [toBase, valid, same]
  · simp [toBase, valid, same, Ne.symm same]

/-- The warm anchor with a held digest accepts exactly the same visited bytes,
given no collision between the held and reread frames. Epoch, record and section
agreement cannot substitute once a digest is held. -/
theorem same_visited_bytes [DecidableEq H] (hash : List UInt8 → H) (applied heldEpoch readEpoch : Nat)
    (sameRecord sameSections : Bool) (held reread : List UInt8)
    (noCollision : hash held = hash reread → held = reread) :
    Tail.anchorMatches applied applied (digestMatch (some (hash held)) (hash reread))
        heldEpoch readEpoch sameRecord sameSections = true ↔ reread = held := by
  simp [Tail.anchorMatches, digestMatch]
  exact ⟨fun same => (noCollision same).symm, fun same => same ▸ rfl⟩

/-! ## Separating histories -/

/-- Wrong file: an object whose sequence names another cut is refused even when
every digest and the metadata agree, so byte-identical images at different cuts
never substitute for each other. -/
theorem wrong_file [DecidableEq D] (i : Installed D) (p : Published D) (other : Nat)
    (named : i.seq = topPage + other) (elsewhere : other ≠ p.through) :
    accepts i p = false := by
  cases h : accepts i p
  · rfl
  · exact absurd ((accepts_iff i p).mp h).1 (by omega)

/-- Stale catalog: at the right name, a stored digest or a reconstruction from the
visited pages that differs from the published root is refused. -/
theorem stale_catalog [DecidableEq D] (i : Installed D) (p : Published D)
    (stale : i.object ≠ p.root ∨ i.top ≠ p.root) :
    accepts i p = false := by
  cases h : accepts i p
  · rfl
  · obtain ⟨-, object, top, -⟩ := (accepts_iff i p).mp h
    rcases stale with bad | bad
    · exact absurd object bad
    · exact absurd top bad

/-- One missing premise changes the result: the same object and digests at a
different recorded system time are refused. -/
theorem time_mismatch [DecidableEq D] (i : Installed D) (p : Published D)
    (moved : i.time ≠ p.tThrough) :
    accepts i p = false := by
  cases h : accepts i p
  · rfl
  · exact absurd ((accepts_iff i p).mp h).2.2.2.2.2 moved

/-- Gap: a retained publication below the physical predecessor masks every image. -/
theorem gap_refuses :
    (native 24 27 [(⟨26, ⟨23, 23, 0, (), ()⟩⟩ : Announced Unit)]).answer = .gap := rfl

/-- Positive construction: an exact basis at the predecessor survives an
intervening stale publication, and a later image whose beacon is still in the
future of the read anchors at its own cut. -/
theorem hidden_basis_selected :
    (native 24 27 [(⟨25, ⟨24, 24, 0, (), ()⟩⟩ : Announced Unit), ⟨26, ⟨23, 23, 0, (), ()⟩⟩,
        ⟨28, ⟨25, 25, 0, (), ()⟩⟩]).answer =
      .image 25 true ⟨⟨25, 25, 0, (), ()⟩, 25, 27, []⟩ (some ⟨⟨24, 24, 0, (), ()⟩, 24, 27, []⟩) := rfl

end RTDB.Recovery.CheckpointReadback
