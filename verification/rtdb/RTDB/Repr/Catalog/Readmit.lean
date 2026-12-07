import Std

/-!
SHARD-v1 §8: merge re-admission keeps producer-relative erase checks sound (§8 step 3, E-FD6, engine audit A43).

Source, bound in `shells/merge-readmission.json`:
- `fold-persisted/src/pages/publish.rs`:
  - `Life::admitted_in(own)` is the admission where `producer == own`, else 0, and `Life::revocation_admitted_in(own)` is
    `carried.unwrap_or(admitted)` where `producer == own`, else 0.
  - `decide_files` and `decide_derived` refuse an input as `TaintedInput` when the table has a `last_erase` that the
    input's `admitted_in(own)` neither reaches nor is witnessed for (`erase_witness_covers_input`,
    `erase <= admitted || witness == Some(erase)`). `Revocation::taints(position, file)` is
    `revocation_taints_input(position, at, may_hold(group))`, `may_hold && position < at`; `revoked_by` asks whether
    one of the table's revocations does, and `outstanding` keeps the revocations that taint some live file.
  - `TableCat::readmit(at, own, giver, giver_id)` refuses a retired table, a giver with no live file (`Empty`), a giver
    every live file of which is already live here as this catalog's own (`AlreadyApplied`), and a giver file whose name
    this catalog knows (`OutputNotFresh`). Otherwise it inserts every live file of the giver as live, with
    `producer = own`, `first` unchanged, `admitted` 0 where the giver's `last_erase` taints it there and `at`
    otherwise, and `carried = Some(0)` where one of the giver's revocations taints it there. `last_erase` becomes the
    later of the two (`Option::max`), and the revocations are the union, those already here kept once, less those
    that taint no live file.
- `fold-persisted/src/pages/pages.rs`: `BoundedCatalog::readmit` calls it with this root's and the giver root's
  database ids. `fold-persisted/src/head.rs` (`HeadState::readmitted_with_census`) skips `Empty` and `AlreadyApplied`,
  so a replayed merge changes nothing. `tx/src/replay.rs` folds a re-admission only for a multiplexed log's `Adopted`
  naming a merged shard's root, so at N = 1 none is folded and every decision is today's.

Versions are naturals; `v` is the merge's version and `lowest` is the Rust `first`. `readmit` sorts the revocation list
by version; the order is not modelled, because every taint check asks only whether some revocation in it taints. A
file's custody index is `holds name group`, which re-admission carries unchanged with the descriptor.
-/

namespace RTDB.Repr.Catalog.Readmit

open Classical

noncomputable section

/-- `Life`, less `removed`: re-admission reads only live files. -/
structure Life (Db : Type) where
  admitted : Nat
  lowest : Nat
  producer : Db
  carried : Option Nat

/-- `Revocation { at, group }`. -/
structure Revocation (Group : Type) where
  version : Nat
  group : Group

/-- One table's `TableCat`: its live files, every file's lifetime, `last_erase`, `revocations` and whether it is
retired. -/
structure Cat (Db Name Group : Type) where
  files : List Name
  life : Name → Option (Life Db)
  lastErase : Option Nat
  revocations : List (Revocation Group)
  retired : Bool

variable {Db Name Group : Type}

/-- `Life::admitted_in`. -/
def admittedIn (life : Life Db) (own : Db) : Nat :=
  if life.producer = own then life.admitted else 0

/-- `Life::revocation_admitted_in`. -/
def revocationAdmittedIn (life : Life Db) (own : Db) : Nat :=
  if life.producer = own then life.carried.getD life.admitted else 0

/-- `erase_witness_covers_input(admitted, erase, witness)`. -/
def eraseCovers (admitted erase : Nat) (witness : Option Nat) : Prop :=
  erase ≤ admitted ∨ witness = some erase

/-- The erase check `decide_files` and `decide_derived` make of one input in the catalog of `own`, whose `last_erase`
is `lastErase`, for a publication witnessing `witness`: true is `TaintedInput`. -/
def eraseTaints (lastErase : Option Nat) (life : Life Db) (own : Db) (witness : Option Nat) : Prop :=
  ∃ erase, lastErase = some erase ∧ ¬ eraseCovers (admittedIn life own) erase witness

/-- `Revocation::taints(position, file)`: `revocation_taints_input(position, at, may_hold(group))`. -/
def taints (revocation : Revocation Group) (position : Nat) (mayHold : Group → Prop) : Prop :=
  mayHold revocation.group ∧ position < revocation.version

/-- `revoked_by(name, own).is_some()` over a catalog's revocations. -/
def revokedIn (revocations : List (Revocation Group)) (holds : Name → Group → Prop) (own : Db) (name : Name)
    (life : Life Db) : Prop :=
  ∃ r ∈ revocations, taints r (revocationAdmittedIn life own) (holds name)

/-- `outstanding`: the revocations that taint some live file. -/
def outstanding (files : List Name) (life : Name → Option (Life Db)) (holds : Name → Group → Prop) (own : Db)
    (revocations : List (Revocation Group)) : List (Revocation Group) :=
  revocations.filter fun r =>
    decide (∃ name ∈ files, ∃ l, life name = some l ∧ taints r (revocationAdmittedIn l own) (holds name))

/-- `Option::max` on `last_erase`: `None` lies below every `Some`. -/
def laterErase : Option Nat → Option Nat → Option Nat
  | none, b => b
  | some a, none => some a
  | some a, some b => some (if a ≤ b then b else a)

/-- The lifetime of a giver's file as `readmit`'s `given` lists it: a live file with a lifetime. -/
def givenLife (giver : Cat Db Name Group) (name : Name) : Option (Life Db) :=
  if name ∈ giver.files then giver.life name else none

/-- The lifetime `readmit` inserts for the giver's live file `name`. -/
def readmitLife (giver : Cat Db Name Group) (holds : Name → Group → Prop) (own giverId : Db) (v : Nat)
    (name : Name) (life : Life Db) : Life Db where
  admitted := if eraseTaints giver.lastErase life giverId none then 0 else v
  lowest := life.lowest
  producer := own
  carried := if revokedIn giver.revocations holds giverId name life then some 0 else none

/-- The live files after re-admission: the receiver's, then each giver file `given` lists. -/
def mergedFiles (receiver giver : Cat Db Name Group) : List Name :=
  receiver.files ++ giver.files.filter fun name => (giver.life name).isSome

/-- The lifetimes after re-admission: a given file's is `readmitLife`, every other is the receiver's. -/
def mergedLife (receiver giver : Cat Db Name Group) (holds : Name → Group → Prop) (own giverId : Db) (v : Nat)
    (name : Name) : Option (Life Db) :=
  match givenLife giver name with
  | some life => some (readmitLife giver holds own giverId v name life)
  | none => receiver.life name

/-- The catalog `readmit` returns where it refuses nothing. -/
def merged (receiver giver : Cat Db Name Group) (holds : Name → Group → Prop) (own giverId : Db) (v : Nat) :
    Cat Db Name Group where
  files := mergedFiles receiver giver
  life := mergedLife receiver giver holds own giverId v
  lastErase := laterErase receiver.lastErase giver.lastErase
  revocations := outstanding (mergedFiles receiver giver) (mergedLife receiver giver holds own giverId v) holds own
    (receiver.revocations ++ giver.revocations.filter fun r => decide (r ∉ receiver.revocations))
  retired := receiver.retired

/-- `readmit`'s refusals; `OutputNotFresh`'s name only reports. -/
inductive Refusal where
  | tableRetired
  | empty
  | alreadyApplied
  | outputNotFresh

/-- `readmit`'s refusal checks, in order. -/
def refusal (receiver giver : Cat Db Name Group) (own : Db) : Option Refusal :=
  if receiver.retired then some .tableRetired
  else if ∀ name ∈ giver.files, giver.life name = none then some .empty
  else if ∀ name ∈ giver.files, giver.life name = none ∨
      (name ∈ receiver.files ∧ ∃ l, receiver.life name = some l ∧ l.producer = own) then some .alreadyApplied
  else if ∃ name ∈ giver.files, giver.life name ≠ none ∧ receiver.life name ≠ none then some .outputNotFresh
  else none

/-- `TableCat::readmit(v, own, giver, giverId)`. -/
def readmit (receiver giver : Cat Db Name Group) (holds : Name → Group → Prop) (own giverId : Db) (v : Nat) :
    Except Refusal (Cat Db Name Group) :=
  match refusal receiver giver own with
  | some refused => .error refused
  | none => .ok (merged receiver giver holds own giverId v)

variable {receiver giver : Cat Db Name Group} {holds : Name → Group → Prop} {own giverId : Db} {v : Nat}
  {name : Name} {l : Life Db}

theorem readmit_merges (h : refusal receiver giver own = none) :
    readmit receiver giver holds own giverId v = .ok (merged receiver giver holds own giverId v) := by
  simp only [readmit, h]

theorem eraseTaints_some_iff (erase : Nat) (life : Life Db) (own : Db) (witness : Option Nat) :
    eraseTaints (some erase) life own witness ↔ admittedIn life own < erase ∧ witness ≠ some erase := by
  unfold eraseTaints eraseCovers
  constructor
  · rintro ⟨e, he, hc⟩
    rw [← Option.some.inj he] at hc
    have hn : ¬ erase ≤ admittedIn life own := fun hle => hc (Or.inl hle)
    exact ⟨(Nat.lt_or_ge _ _).resolve_right hn, fun hw => hc (Or.inr hw)⟩
  · rintro ⟨hlt, hw⟩
    refine ⟨erase, rfl, ?_⟩
    rintro (hle | hw')
    · exact Nat.lt_irrefl _ (Nat.lt_of_lt_of_le hlt hle)
    · exact hw hw'

theorem laterErase_le {a b : Option Nat} {bound e : Nat} (ha : ∀ x, a = some x → x ≤ bound)
    (hb : ∀ x, b = some x → x ≤ bound) (h : laterErase a b = some e) : e ≤ bound := by
  cases a with
  | none =>
    simp only [laterErase] at h
    exact hb e h
  | some x =>
    have hx := ha x rfl
    cases b with
    | none =>
      simp only [laterErase, Option.some.injEq] at h
      rw [← h]
      exact hx
    | some y =>
      have hy := hb y rfl
      simp only [laterErase, Option.some.injEq] at h
      split at h
      · rw [← h]
        exact hy
      · rw [← h]
        exact hx

theorem laterErase_right (a : Option Nat) (b : Nat) : ∃ e, laterErase a (some b) = some e ∧ b ≤ e := by
  cases a with
  | none => exact ⟨b, rfl, Nat.le_refl b⟩
  | some x =>
    by_cases hxy : x ≤ b
    · exact ⟨b, by simp [laterErase, hxy], Nat.le_refl b⟩
    · exact ⟨x, by simp [laterErase, hxy], Nat.le_of_lt ((Nat.lt_or_ge b x).resolve_right hxy)⟩

theorem merged_files_given (hn : name ∈ giver.files) (hl : giver.life name = some l) :
    name ∈ (merged receiver giver holds own giverId v).files := by
  show name ∈ mergedFiles receiver giver
  unfold mergedFiles
  exact List.mem_append.mpr (Or.inr (List.mem_filter.mpr ⟨hn, by simp [hl]⟩))

theorem merged_life_given (hn : name ∈ giver.files) (hl : giver.life name = some l) :
    (merged receiver giver holds own giverId v).life name = some (readmitLife giver holds own giverId v name l) := by
  simp only [merged, mergedLife, givenLife, if_pos hn, hl]

/-- Every live file of the giver becomes live here, as this catalog's own, with `first` unchanged. -/
theorem a_readmitted_file_is_live_and_this_catalog_s (hn : name ∈ giver.files) (hl : giver.life name = some l) :
    name ∈ (merged receiver giver holds own giverId v).files ∧
    (merged receiver giver holds own giverId v).life name = some (readmitLife giver holds own giverId v name l) ∧
    (readmitLife giver holds own giverId v name l).producer = own ∧
    (readmitLife giver holds own giverId v name l).lowest = l.lowest :=
  ⟨merged_files_given hn hl, merged_life_given hn hl, rfl, rfl⟩

/-- Re-admission changes no other file: a name the giver does not list keeps the receiver's lifetime and liveness. -/
theorem no_other_file_changes (hn : givenLife giver name = none) :
    (merged receiver giver holds own giverId v).life name = receiver.life name ∧
    (name ∈ receiver.files → name ∈ (merged receiver giver holds own giverId v).files) := by
  refine ⟨by simp only [merged, mergedLife, hn], fun h => ?_⟩
  show name ∈ mergedFiles receiver giver
  unfold mergedFiles
  exact List.mem_append.mpr (Or.inl h)

/-- (a) A re-admitted file no erase of the giver taints is admitted at the merge, so in the receiver it is tainted by
an erase exactly when the erase lies above the merge and the publication does not witness it. -/
theorem a_clean_file_is_tainted_only_by_erases_after_the_merge
    (hclean : ¬ eraseTaints giver.lastErase l giverId none) (erase : Nat) (witness : Option Nat) :
    eraseTaints (some erase) (readmitLife giver holds own giverId v name l) own witness ↔
      v < erase ∧ witness ≠ some erase := by
  have hadm : admittedIn (readmitLife giver holds own giverId v name l) own = v := by
    simp [admittedIn, readmitLife, hclean]
  rw [eraseTaints_some_iff, hadm]

/-- (a) Where both catalogs' erases lie at or below the merge, the merged `last_erase`, the later of the two, never
taints a clean re-admitted file: an erase the receiver recorded before the merge owns none of the giver's places (V3). -/
theorem an_erase_before_the_merge_never_taints_a_clean_file
    (hclean : ¬ eraseTaints giver.lastErase l giverId none)
    (hH : ∀ e, receiver.lastErase = some e → e ≤ v) (hB : ∀ e, giver.lastErase = some e → e ≤ v)
    (witness : Option Nat) :
    ¬ eraseTaints (merged receiver giver holds own giverId v).lastErase
      (readmitLife giver holds own giverId v name l) own witness := by
  rintro ⟨erase, he, hc⟩
  have hle : erase ≤ v := laterErase_le hH hB he
  have hadm : admittedIn (readmitLife giver holds own giverId v name l) own = v := by
    simp [admittedIn, readmitLife, hclean]
  unfold eraseCovers at hc
  apply hc
  refine Or.inl ?_
  rw [hadm]
  exact hle

/-- (b) A file an erase of the giver still taints is admitted at 0 here, the merged `last_erase` is the later of the
two catalogs' and lies above 0, and every erase above 0 taints it until a publication witnesses that erase. -/
theorem a_giver_tainted_file_stays_tainted_until_witnessed (hT : eraseTaints giver.lastErase l giverId none) :
    admittedIn (readmitLife giver holds own giverId v name l) own = 0 ∧
    (∃ erase, (merged receiver giver holds own giverId v).lastErase = some erase ∧ 0 < erase ∧
      ∀ e, giver.lastErase = some e → e ≤ erase) ∧
    ∀ erase witness, 0 < erase →
      (eraseTaints (some erase) (readmitLife giver holds own giverId v name l) own witness ↔
        witness ≠ some erase) := by
  have hadm : admittedIn (readmitLife giver holds own giverId v name l) own = 0 := by
    simp [admittedIn, readmitLife, hT]
  refine ⟨hadm, ?_, ?_⟩
  · obtain ⟨eB, hB, hc⟩ := hT
    unfold eraseCovers at hc
    have hn : ¬ eB ≤ admittedIn l giverId := fun hle => hc (Or.inl hle)
    have hpos : 0 < eB := Nat.lt_of_le_of_lt (Nat.zero_le _) ((Nat.lt_or_ge _ _).resolve_right hn)
    obtain ⟨erase, he, hle⟩ := laterErase_right receiver.lastErase eB
    refine ⟨erase, ?_, Nat.lt_of_lt_of_le hpos hle, ?_⟩
    · show laterErase receiver.lastErase giver.lastErase = some erase
      rw [hB]
      exact he
    · intro e he'
      rw [hB] at he'
      rw [← Option.some.inj he']
      exact hle
  · intro erase witness hpos
    rw [eraseTaints_some_iff, hadm]
    exact ⟨fun h => h.2, fun h => ⟨hpos, h⟩⟩

/-- (c) A file a custody revocation of the giver taints is judged here by revocation position 0: each of the giver's
revocations that taints it there is in the merged list, and every revocation of a group it may hold taints it. -/
theorem a_revoked_file_stays_revoked (hn : name ∈ giver.files) (hl : giver.life name = some l)
    (hR : revokedIn giver.revocations holds giverId name l) :
    revocationAdmittedIn (readmitLife giver holds own giverId v name l) own = 0 ∧
    (∀ r ∈ giver.revocations, taints r (revocationAdmittedIn l giverId) (holds name) →
      r ∈ (merged receiver giver holds own giverId v).revocations) ∧
    ∀ r : Revocation Group, holds name r.group → 0 < r.version →
      taints r (revocationAdmittedIn (readmitLife giver holds own giverId v name l) own) (holds name) := by
  have hrev : revocationAdmittedIn (readmitLife giver holds own giverId v name l) own = 0 := by
    simp [revocationAdmittedIn, readmitLife, hR]
  refine ⟨hrev, ?_, ?_⟩
  · intro r hr ht
    unfold taints at ht
    have hpos : 0 < r.version := Nat.lt_of_le_of_lt (Nat.zero_le _) ht.2
    have hu : r ∈ receiver.revocations ++ giver.revocations.filter fun r => decide (r ∉ receiver.revocations) := by
      by_cases hs : r ∈ receiver.revocations
      · exact List.mem_append.mpr (Or.inl hs)
      · exact List.mem_append.mpr (Or.inr (List.mem_filter.mpr ⟨hr, by simp only [decide_eq_true_eq]; exact hs⟩))
    have htaint : taints r (revocationAdmittedIn (readmitLife giver holds own giverId v name l) own) (holds name) := by
      rw [hrev]
      unfold taints
      exact ⟨ht.1, hpos⟩
    show r ∈ outstanding (mergedFiles receiver giver) (mergedLife receiver giver holds own giverId v) holds own
      (receiver.revocations ++ giver.revocations.filter fun r => decide (r ∉ receiver.revocations))
    unfold outstanding
    refine List.mem_filter.mpr ⟨hu, ?_⟩
    simp only [decide_eq_true_eq]
    have hfile : name ∈ (merged receiver giver holds own giverId v).files := merged_files_given hn hl
    have hlife : (merged receiver giver holds own giverId v).life name =
        some (readmitLife giver holds own giverId v name l) := merged_life_given hn hl
    exact ⟨name, hfile, readmitLife giver holds own giverId v name l, hlife, htaint⟩
  · intro r hg hp
    rw [hrev]
    unfold taints
    exact ⟨hg, hp⟩

/-- (d) A replayed re-admission is `AlreadyApplied`: once a re-admission applied, the same giver's files are all live
here as this catalog's own, so `readmit` at any later version refuses and the catalog is unchanged. -/
theorem a_replayed_readmission_is_already_applied (h : refusal receiver giver own = none) (v' : Nat) :
    readmit (merged receiver giver holds own giverId v) giver holds own giverId v' = .error .alreadyApplied := by
  have hret : ¬ receiver.retired = true := by
    intro hr
    unfold refusal at h
    rw [if_pos hr] at h
    cases h
  have hne : ¬ ∀ n ∈ giver.files, giver.life n = none := by
    intro he
    unfold refusal at h
    rw [if_neg hret, if_pos he] at h
    cases h
  have hall : ∀ n ∈ giver.files, giver.life n = none ∨
      (n ∈ (merged receiver giver holds own giverId v).files ∧
        ∃ l', (merged receiver giver holds own giverId v).life n = some l' ∧ l'.producer = own) := by
    intro n hn
    cases hl' : giver.life n with
    | none => exact Or.inl rfl
    | some l' => exact Or.inr ⟨merged_files_given hn hl', _, merged_life_given hn hl', rfl⟩
  have hr : refusal (merged receiver giver holds own giverId v) giver own = some .alreadyApplied := by
    unfold refusal
    rw [if_neg (show ¬ (merged receiver giver holds own giverId v).retired = true from hret), if_neg hne,
      if_pos hall]
  simp only [readmit, hr]

/-- Control: re-admitting a clean file with `producer` left as the giver judges it as inherited, admitted at 0, so an
unwitnessed erase the receiver recorded before the merge taints it, which the re-admission as this catalog's own does
not. -/
theorem re_admitting_under_the_giver_lets_an_earlier_erase_taint
    (hclean : ¬ eraseTaints giver.lastErase l giverId none) (hne : giverId ≠ own)
    (erase : Nat) (hpos : 0 < erase) (hle : erase ≤ v) :
    ¬ eraseTaints (some erase) (readmitLife giver holds own giverId v name l) own none ∧
    eraseTaints (some erase) { readmitLife giver holds own giverId v name l with producer := giverId } own none := by
  constructor
  · rw [a_clean_file_is_tainted_only_by_erases_after_the_merge hclean]
    intro h
    exact Nat.lt_irrefl _ (Nat.lt_of_lt_of_le h.1 hle)
  · rw [eraseTaints_some_iff]
    have hadm : admittedIn { readmitLife giver holds own giverId v name l with producer := giverId } own = 0 := by
      simp [admittedIn, hne]
    rw [hadm]
    exact ⟨hpos, by simp⟩

/-- Control: re-admitting a giver-tainted file at the merge instead of 0 lets an unwitnessed rewrite of it apply
against the merged `last_erase`, which the re-admission at 0 refuses. -/
theorem re_admitting_a_tainted_file_at_the_merge_clears_it (hT : eraseTaints giver.lastErase l giverId none)
    (hH : ∀ e, receiver.lastErase = some e → e ≤ v) (hB : ∀ e, giver.lastErase = some e → e ≤ v) :
    eraseTaints (merged receiver giver holds own giverId v).lastErase
      (readmitLife giver holds own giverId v name l) own none ∧
    ¬ eraseTaints (merged receiver giver holds own giverId v).lastErase
      { readmitLife giver holds own giverId v name l with admitted := v } own none := by
  obtain ⟨_, ⟨erase, he, hpos, _⟩, hiff⟩ :=
    a_giver_tainted_file_stays_tainted_until_witnessed (receiver := receiver) (holds := holds) (own := own) (v := v)
      (name := name) hT
  constructor
  · rw [he]
    exact (hiff erase none hpos).mpr (by simp)
  · rintro ⟨e, he', hc⟩
    have hle : e ≤ v := laterErase_le hH hB he'
    have hadm : admittedIn { readmitLife giver holds own giverId v name l with admitted := v } own = v := by
      simp [admittedIn, readmitLife]
    unfold eraseCovers at hc
    apply hc
    refine Or.inl ?_
    rw [hadm]
    exact hle

/-- Control: dropping the giver's revocations from the merged list clears a file only they taint, which the merged
list keeps tainted. -/
theorem dropping_the_giver_s_revocations_clears_its_revoked_file (hn : name ∈ giver.files)
    (hl : giver.life name = some l) (hR : revokedIn giver.revocations holds giverId name l)
    (hH : ∀ r ∈ receiver.revocations, ¬ holds name r.group) :
    (∃ r ∈ (merged receiver giver holds own giverId v).revocations,
      taints r (revocationAdmittedIn (readmitLife giver holds own giverId v name l) own) (holds name)) ∧
    ∀ r ∈ outstanding (mergedFiles receiver giver) (mergedLife receiver giver holds own giverId v) holds own
        receiver.revocations,
      ¬ taints r (revocationAdmittedIn (readmitLife giver holds own giverId v name l) own) (holds name) := by
  obtain ⟨_, hmem, htaint⟩ :=
    a_revoked_file_stays_revoked (receiver := receiver) (own := own) (v := v) hn hl hR
  constructor
  · obtain ⟨r, hr, hg, hlt⟩ := hR
    have ht : taints r (revocationAdmittedIn l giverId) (holds name) := by
      unfold taints
      exact ⟨hg, hlt⟩
    exact ⟨r, hmem r hr ht, htaint r hg (Nat.lt_of_le_of_lt (Nat.zero_le _) hlt)⟩
  · intro r hr ht
    unfold outstanding at hr
    have hr' := (List.mem_filter.mp hr).1
    unfold taints at ht
    exact hH r hr' ht.1

end

end RTDB.Repr.Catalog.Readmit
