set_option autoImplicit false

/-!
# RTDB.System.Compose.HeadImage

TRACE closure row 3, first half: installing a verified checkpoint image (`fold-persisted/src/head.rs`
`HeadState::with_checkpoint_image`, called once, by `tx` replay's `install_publication` on a fresh image) leaves the
head's material as it was.

`Head` is `HeadState` in the parts this step touches: the snapshot's table statistics (what planning reads), the
snapshot's rows (live index, overlays, trie catalog), the installed catalog (`BoundedCatalog`) and the fold metadata
(`DbHead`). A catalog is read through `Parts`: its material (the files and pages a read opens, what
`RecoveredImage.Material` lists), its statistics, the read floor of its fold, and `publish`
(`BoundedCatalog::with_published` of the publication's `t_through`, window and reader pin). The two contracts of
`publish` (it changes neither the material nor the statistics) are what this module trusts of the Rust catalog; they
are the premises `Parts.Lawful`, not proved here.

The three Rust steps, one definition each:

* `withStatisticsOf` is `with_statistics_of`: the snapshot takes the image's statistics, the head the image, the
  metadata stays (`Self::new(snapshot, catalog, meta)`, basis preserved).
* `withCatalog` is `with_catalog`: the head takes the catalog, and the metadata is compacted below the new read floor
  only when that floor passes the replaced catalog's. That decision is `passes`, which link area `head_compaction`
  binds to the function that `with_catalog` calls.
* `withCheckpointImage` is `with_checkpoint_image`: no restatistics when the head already shares the image's table
  catalog (`Arc::ptr_eq`, `shared`), then `withCatalog` of the published image.

What it proves: given the catalog match (`material_eq`: the image's material is the head's, which `Admission`'s
`imageMatches` reads off the top and fold digests), the installed head reads the same material and the same rows
(`material_kept`); its planner statistics are the image's and agree with its catalog's again (`consistent_kept`); and
its metadata is the old one, compacted at most once below the published floor (`meta_compacted`). The compaction is
judged against the floor of the catalog the head held just before (the image itself when it restatisticked), so a
floor the published marks do not raise past the image's own leaves the metadata uncompacted even where it passes the
head's previous catalog: a missed compaction, not a lost fact (`compaction_judged_on_the_image`).
-/

namespace RTDB.System.Compose.HeadImage

/-- How a catalog is read. `C` is the catalog, `M` its material, `S` its table statistics, `P` the publication marks,
`Meta` the fold metadata. -/
structure Parts (C M S P Meta : Type) where
  material : C → M
  statistics : C → S
  floor : C → Int
  publish : C → P → C
  compact : Int → Meta → Meta

/-- The contracts trusted of `BoundedCatalog::with_published`: it marks the publication and changes neither the files
a read opens nor the statistics planning reads. -/
structure Parts.Lawful {C M S P Meta : Type} (parts : Parts C M S P Meta) : Prop where
  publish_material : ∀ c p, parts.material (parts.publish c p) = parts.material c
  publish_statistics : ∀ c p, parts.statistics (parts.publish c p) = parts.statistics c

/-- `HeadState`, in the parts `with_checkpoint_image` touches. -/
structure Head (C S R Meta : Type) where
  statistics : S
  rows : R
  catalog : C
  «meta» : Meta

/-- A read floor `next` passes the floor `held` (`fold-persisted/src/history/retention/floor.rs` `floor_passes`).
Floors are the signed microseconds of a `Timestamp`. -/
abbrev passes (held next : Int) : Prop := held < next

variable {C M S P R Meta : Type} (parts : Parts C M S P Meta)

/-- The planner reads the statistics of the catalog the head holds. -/
def Consistent (h : Head C S R Meta) : Prop := h.statistics = parts.statistics h.catalog

/-- `HeadState::with_statistics_of`. -/
def withStatisticsOf (h : Head C S R Meta) (image : C) : Head C S R Meta :=
  { h with statistics := parts.statistics image, catalog := image }

/-- `HeadState::with_catalog`. -/
def withCatalog (h : Head C S R Meta) (c : C) : Head C S R Meta :=
  { h with
    catalog := c
    «meta» := if passes (parts.floor h.catalog) (parts.floor c) then parts.compact (parts.floor c) h.«meta» else h.«meta» }

/-- `HeadState::with_checkpoint_image`; `shared` is `Arc::ptr_eq` of the two table catalogs. -/
def withCheckpointImage (h : Head C S R Meta) (image : C) (shared : Bool) (mark : P) : Head C S R Meta :=
  withCatalog parts (if shared then h else withStatisticsOf parts h image) (parts.publish image mark)

/-- The installed head reads the image's material, which the catalog match made the head's own, and the same rows. -/
theorem material_kept (lawful : parts.Lawful) (h : Head C S R Meta) (image : C) (shared : Bool) (mark : P)
    (material_eq : parts.material image = parts.material h.catalog) :
    parts.material (withCheckpointImage parts h image shared mark).catalog = parts.material h.catalog ∧
      (withCheckpointImage parts h image shared mark).rows = h.rows := by
  cases shared <;>
    simp [withCheckpointImage, withCatalog, withStatisticsOf, lawful.publish_material, material_eq]

/-- The planner statistics follow the installed catalog: a head that read its catalog's statistics still does, and
they are the image's. Sharing the table catalog means sharing its statistics (`ptr_eq` implies equal values). -/
theorem consistent_kept (lawful : parts.Lawful) (h : Head C S R Meta) (image : C) (shared : Bool) (mark : P)
    (consistent : Consistent parts h)
    (same : shared = true → parts.statistics image = parts.statistics h.catalog) :
    Consistent parts (withCheckpointImage parts h image shared mark) ∧
      parts.statistics (withCheckpointImage parts h image shared mark).catalog = parts.statistics image := by
  unfold Consistent at consistent ⊢
  cases shared
  · simp [withCheckpointImage, withCatalog, withStatisticsOf, lawful.publish_statistics]
  · have stats := same rfl
    simp [withCheckpointImage, withCatalog, lawful.publish_statistics, consistent, stats]

/-- The metadata is the head's, compacted below the published floor only when it passes the floor of the catalog the
head held just before the install. -/
theorem meta_compacted (h : Head C S R Meta) (image : C) (shared : Bool) (mark : P) :
    (withCheckpointImage parts h image shared mark).«meta» =
      let before := if shared then parts.floor h.catalog else parts.floor image
      let after := parts.floor (parts.publish image mark)
      if before < after then parts.compact after h.«meta» else h.«meta» := by
  cases shared <;> simp [withCheckpointImage, withCatalog, withStatisticsOf, passes]

/-- The install changes nothing else: the installed head keeps the old rows and statistics (or takes the image's when
it restatisticks), holds the published image and the metadata `meta_compacted` gives. -/
theorem only_marks_change (h : Head C S R Meta) (image : C) (shared : Bool) (mark : P) :
    withCheckpointImage parts h image shared mark =
      { statistics := if shared then h.statistics else parts.statistics image
        rows := h.rows
        catalog := parts.publish image mark
        «meta» := (withCheckpointImage parts h image shared mark).«meta» } := by
  cases shared <;> simp [withCheckpointImage, withCatalog, withStatisticsOf]

/-- Fault control: an install that never restatistics (always `if true`) leaves a head whose planner reads statistics
its catalog no longer holds, whenever the image's differ. -/
theorem stale_statistics_inconsistent (lawful : parts.Lawful) (h : Head C S R Meta) (image : C) (mark : P)
    (consistent : Consistent parts h) (differ : parts.statistics image ≠ parts.statistics h.catalog) :
    ¬ Consistent parts (withCatalog parts h (parts.publish image mark)) := by
  unfold Consistent at consistent ⊢
  simp only [withCatalog, lawful.publish_statistics, consistent]
  exact fun eq => differ eq.symm

/-- Compaction is judged on the image: with the image's floor at the published one and the head's below it, the
metadata stays as it was although the floor passed the head's previous catalog. -/
theorem compaction_judged_on_the_image (h : Head C S R Meta) (image : C) (mark : P)
    (unraised : parts.floor (parts.publish image mark) = parts.floor image) :
    (withCheckpointImage parts h image false mark).«meta» = h.«meta» := by
  simp [withCheckpointImage, withCatalog, withStatisticsOf, passes, unraised]

end RTDB.System.Compose.HeadImage
