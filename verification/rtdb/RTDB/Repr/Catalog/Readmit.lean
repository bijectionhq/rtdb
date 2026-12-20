import Std
import RTDB.Read.CutView

/-!
SHARD-v1 §8: merge re-admission keeps producer-relative erase checks sound (§8 step 3, E-FD6, engine audit A43).

Source, bound in `shells/merge-readmission.json`:
- `catalog/src/publish.rs`:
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
- The historical readmit model below describes the table erase calculation.
  The current candidate boundary is Masked, in catalog/pages/{retained,compose,root}.rs and head.rs.
  No distributed Adopted interpreter or installation is assumed.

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
  simp only [merged, mergedLife, givenLife, ite_eq_left hn, hl]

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
    rw [ite_eq_left hr] at h
    cases h
  have hne : ¬ ∀ n ∈ giver.files, giver.life n = none := by
    intro he
    unfold refusal at h
    rw [ite_eq_right hret, ite_eq_left he] at h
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
    rw [ite_eq_right (show ¬ (merged receiver giver holds own giverId v).retired = true from hret), ite_eq_right hne,
      ite_eq_left hall]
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


/-! SHARD-v2 R60 P1 §3. The projection is by file name and physical row cell.
A listing's predicate already includes both the file span and any owned-cell
mask. Equal predicates retain the old mask stamp, even if subtraction and
union each changed the intermediate mask. An empty newly contributed listing
never becomes live. -/
namespace Masked

structure Listing (Db Cell : Type) where
  life : Life Db
  sourceCatalog : Db
  owned : Cell → Bool
  maskAt : Option Nat

variable {Cell : Type}

def reads (listing : Option (Listing Db Cell)) (cell : Cell) : Bool :=
  (listing.map (fun entry => entry.owned cell)).getD false

def retained (own : Db) (place : Nat) (moved : Cell → Bool)
    (home : Listing Db Cell) (cell : Cell) : Bool :=
  home.owned cell && !(decide (admittedIn home.life own < place) && moved cell)

def donated (moved : Cell → Bool) (giver : Option (Listing Db Cell)) (cell : Cell) : Bool :=
  reads giver cell && moved cell

def composedMask (own : Db) (place : Nat) (moved : Cell → Bool)
    (home : Listing Db Cell) (giver : Option (Listing Db Cell)) (cell : Cell) : Bool :=
  retained own place moved home cell || donated moved giver cell

def withMask (entry : Listing Db Cell) (mask : Cell → Bool) («at» : Nat) : Listing Db Cell :=
  if mask = entry.owned then entry else { entry with owned := mask, maskAt := some «at» }

def newLife (own giverId : Db) («at» : Nat) (giverErase : Option Nat) (prior : Life Db) : Life Db :=
  { admitted := if eraseTaints giverErase prior giverId none then 0 else «at»
    lowest := prior.lowest
    producer := own
    carried := none }

def composeFile (own giverId : Db) (place «at» : Nat) (moved : Cell → Bool)
    (giverErase : Option Nat) (home giver : Option (Listing Db Cell)) : Option (Listing Db Cell) :=
  match home, giver with
  | some entry, giver => some (withMask entry (composedMask own place moved entry giver) «at»)
  | none, some entry =>
    if ∃ cell, donated moved (some entry) cell = true then
      some ⟨newLife own giverId «at» giverErase entry.life, entry.sourceCatalog, donated moved (some entry), some «at»⟩
    else none
  | none, none => none

theorem withMask_reads (entry : Listing Db Cell) (mask : Cell → Bool) («at» : Nat) :
    (withMask entry mask «at»).owned = mask := by
  by_cases same : mask = entry.owned
  · simp [withMask, same]
  · simp [withMask, same]

theorem retained_lifetime_and_mask_stamp {entry : Listing Db Cell} {mask : Cell → Bool} {«at» : Nat} :
    (withMask entry mask «at»).life = entry.life ∧
      (withMask entry mask «at»).maskAt = if mask = entry.owned then entry.maskAt else some «at» := by
  by_cases same : mask = entry.owned <;> simp [withMask, same]

/-- Every visible row comes from the home portion the Place did not remove
or from an owned giver cell in the moved portion. -/
theorem composed_file_reads_exact_cells (own giverId : Db) (place «at» : Nat)
    (moved : Cell → Bool) (giverErase : Option Nat) (home giver : Option (Listing Db Cell))
    (cell : Cell) :
    reads (composeFile own giverId place «at» moved giverErase home giver) cell =
      ((home.map (fun entry => retained own place moved entry cell)).getD false ||
        donated moved giver cell) := by
  cases home with
  | some entry =>
    cases giver <;> simp [composeFile, reads, composedMask, withMask_reads]
  | none =>
    cases giver with
    | none => simp [composeFile, donated, reads]
    | some entry =>
      by_cases present : ∃ c, donated moved (some entry) c = true
      · rw [composeFile, ite_eq_left present]
        rfl
      · have empty : donated moved (some entry) cell = false :=
          Bool.eq_false_iff.mpr (fun owns => present ⟨cell, owns⟩)
        simp only [composeFile, ite_eq_right present]
        change false = (false || donated moved (some entry) cell)
        simp [empty]

theorem donated_tainted_file_needs_the_latest_erase_witness {own giverId : Db}
    {life : Life Db} {homeErase giverErase : Option Nat} {«at» : Nat}
    (tainted : eraseTaints giverErase life giverId none) :
    ∃ erase, laterErase homeErase giverErase = some erase ∧
      ∀ witness, eraseTaints (some erase) (newLife own giverId «at» giverErase life) own witness ↔
        witness ≠ some erase := by
  obtain ⟨giverEnd, bound, taintedAt⟩ := tainted
  have positive : 0 < giverEnd := by
    have denied : ¬ giverEnd ≤ admittedIn life giverId := fun h => taintedAt (.inl h)
    omega
  obtain ⟨erase, latest, order⟩ := laterErase_right homeErase giverEnd
  have admission : admittedIn (newLife own giverId «at» giverErase life) own = 0 := by
    simp [newLife, admittedIn, show eraseTaints giverErase life giverId none from ⟨giverEnd, bound, taintedAt⟩]
  refine ⟨erase, ?_, ?_⟩
  · rw [bound]
    exact latest
  intro witness
  rw [eraseTaints_some_iff, admission]
  exact ⟨And.right, fun noWitness => ⟨by omega, noWitness⟩⟩

/-- The immediate read, root publication and fork gate inspects the image itself. -/
def stationary (places : Bool) (pending composed : List Nat) : Bool :=
  !places && pending.isEmpty && composed.isEmpty

theorem stationary_iff (places : Bool) (pending composed : List Nat) :
    stationary places pending composed = true ↔ places = false ∧ pending = [] ∧ composed = [] := by
  cases places <;> cases pending <;> cases composed <;> simp [stationary]

open RTDB.Read.CutView.Historical in
theorem split_covers_every_cell {parts : List (Nat × Nat)}
    (accepted : covers 0 (2^64) parts = true) {cell : Nat} (inside : cell < 2^64) :
    hits cell parts = 1 := by
  rw [covers_exact accepted cell, ite_eq_left ⟨Nat.zero_le _, inside⟩]

/-- Census retention applies complementary predicates to the very same row.
Home is represented by a false move predicate, including a transfer of all numeric cells. -/
theorem split_counts_once (moves : Bool) :
    (if !moves then 1 else 0 : Nat) + (if moves then 1 else 0) = 1 := by
  cases moves <;> rfl

/-- Independent of the selected output files, the fold inspects each live predecessor listing. -/
def beforePlace (own : Db) (place : Nat) (entry : Option (Listing Db Cell)) : Prop :=
  ∀ listing, entry = some listing → admittedIn listing.life own < place ∧
    ∀ stamp, listing.maskAt = some stamp → stamp < place

/-- The scan ranges over the table's live domain, never the output of the merge. -/
theorem checked_listing_at {own : Db} {place : Nat} {live : List Name}
    {lookup : Name → Option (Listing Db Cell)}
    (complete : ∀ name entry, lookup name = some entry → name ∈ live)
    (scan : ∀ name ∈ live, ∃ entry, lookup name = some entry ∧
      admittedIn entry.life own < place ∧ ∀ stamp, entry.maskAt = some stamp → stamp < place)
    (name : Name) : beforePlace own place (lookup name) := by
  intro entry found
  obtain ⟨observed, eq, checked⟩ := scan name (complete name entry found)
  have same := Option.some.inj (eq.symm.trans found)
  exact same ▸ checked

theorem accepted_file_selects_one_side (own giverId : Db) (place adopted : Nat)
    (moved : Cell → Bool) (giverErase : Option Nat) (home giver : Option (Listing Db Cell))
    (cell : Cell) (checked : beforePlace own place home) :
    reads (composeFile own giverId place adopted moved giverErase home giver) cell =
      reads (if moved cell then giver else home) cell := by
  rw [composed_file_reads_exact_cells]
  cases home with
  | none => cases h : moved cell <;> simp [donated, reads, h]
  | some entry =>
    have early := (checked entry rfl).1
    cases h : moved cell <;> simp [retained, donated, reads, h, early]

theorem unique_file_survives_composition (own giverId : Db) (place «at» : Nat)
    (moved : Cell → Bool) (giverErase : Option Nat) (home giver : Name → Option (Listing Db Cell))
    (cell : Cell)
    (live : List Name)
    (complete : ∀ name entry, home name = some entry → name ∈ live)
    (scan : ∀ name ∈ live, ∃ entry, home name = some entry ∧
      admittedIn entry.life own < place ∧ ∀ stamp, entry.maskAt = some stamp → stamp < place)
    (uniqueSource : ∃ name, reads (if moved cell then giver name else home name) cell = true ∧
      ∀ other, reads (if moved cell then giver other else home other) cell = true → other = name) :
    ∃ name, reads (composeFile own giverId place «at» moved giverErase (home name) (giver name)) cell = true ∧
      ∀ other, reads (composeFile own giverId place «at» moved giverErase (home other) (giver other)) cell = true →
        other = name := by
  have exactSource (name : Name) :
      reads (composeFile own giverId place «at» moved giverErase (home name) (giver name)) cell = true ↔
        reads (if moved cell then giver name else home name) cell = true := by
    rw [accepted_file_selects_one_side own giverId place «at» moved giverErase (home name) (giver name) cell (checked_listing_at complete scan name)]
  obtain ⟨name, visible, unique⟩ := uniqueSource
  exact ⟨name, (exactSource name).mpr visible, fun other visible => unique other ((exactSource other).mp visible)⟩

/-- In particular, a copy of the exact source cannot add a second contribution or
lose a masked cell, even for an empty answer. -/
theorem split_merge_preserves_listing (own giverId : Db) (place adopted : Nat)
    (moved : Cell → Bool) (erase : Option Nat) (source : Option (Listing Db Cell))
    (cell : Cell) (checked : beforePlace own place source) :
    reads (composeFile own giverId place adopted moved erase source source) cell = reads source cell := by
  rw [accepted_file_selects_one_side own giverId place adopted moved erase source source cell checked]
  simp

/-- Allocation identities are process-local. Equal versions alone cannot link two copies.
The optional result of table composition includes residency, identity and lifetime refusals. -/
def adopt {Catalog : Type} (home copy : Nat) (cut otherCut place adopted : Nat)
    (pending : Bool) (recorded : Option Nat) (current : Catalog) (compose : Catalog → Option Catalog) :
    Option Catalog :=
  if recorded = some adopted then some current
  else if recorded = none ∧ pending = true ∧ home = copy ∧ cut = otherCut ∧
      cut + 1 = place ∧ place + 1 = adopted then compose current
  else none

theorem fresh_adoption_requires_copy_and_order {Catalog : Type} {home copy cut otherCut place adopted : Nat}
    {pending : Bool} {current next : Catalog} {compose : Catalog → Option Catalog}
    (ok : adopt home copy cut otherCut place adopted pending none current compose = some next) :
    pending = true ∧ home = copy ∧ cut = otherCut ∧ cut + 1 = place ∧ place + 1 = adopted ∧
      compose current = some next := by
  by_cases h : pending = true ∧ home = copy ∧ cut = otherCut ∧ cut + 1 = place ∧ place + 1 = adopted
  · have folded : compose current = some next := by
      unfold adopt at ok
      rw [ite_eq_right (by simp), ite_eq_left ⟨rfl, h⟩] at ok
      exact ok
    obtain ⟨hp, hi, hc, hv, ho⟩ := h
    exact ⟨hp, hi, hc, hv, ho, folded⟩
  · simp [adopt, h] at ok

theorem a_merge_adopts_once {Catalog : Type} (current : Catalog) (compose : Catalog → Option Catalog)
    (home copy cut otherCut place adopted replay : Nat) :
    adopt home copy cut otherCut place replay false (some adopted) current compose =
      if adopted = replay then some current else none := by
  simp [adopt]

theorem rival_copy_at_equal_cut :
    adopt 1 1 2 2 3 4 true none 0 (fun _ => some 1) = some 1 ∧
    adopt 1 2 2 2 3 4 true none 0 (fun _ => some 1) = none := by
  decide

theorem no_candidate_prefix_publishes (place adopted : Nat) :
    stationary false [] [] = true ∧ stationary true [] [] = false ∧
    stationary true [place] [] = false ∧ stationary false [] [adopted] = false := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Even loss of all placement tail fields cannot turn a receiver's top page into
a single-line checkpoint. A file's inherited producer is outside this test. -/
theorem receiver_cannot_restore_as_whole {source receiver : Nat}
    (distinct : receiver ≠ source) :
    (decide (source = receiver) && stationary false [] []) = false := by
  simp [Ne.symm distinct]

inductive PublicationRefusal where
  | inputMaskChanged | mergePending
  deriving DecidableEq

/-- Per-input order of the mask fence and pending merge fence. -/
def publicationRefusal (own : Db) (base : Nat) (pending : List (Nat × (Cell → Bool)))
    (entry : Listing Db Cell) : Option PublicationRefusal :=
  if ∃ stamp, entry.maskAt = some stamp ∧ base < stamp then some .inputMaskChanged
  else if ∃ (place : Nat) (moved : Cell → Bool), (place, moved) ∈ pending ∧
      admittedIn entry.life own < place ∧ ∃ cell, entry.owned cell = true ∧ moved cell = true then some .mergePending
  else none

theorem changed_mask_refuses_stale_input {own : Db} {entry : Listing Db Cell} {base «at» : Nat}
    {mask : Cell → Bool} {pending : List (Nat × (Cell → Bool))}
    (changed : mask ≠ entry.owned) (stale : base < «at») :
    publicationRefusal own base pending (withMask entry mask «at») = some .inputMaskChanged := by
  have stamped : ∃ stamp, (withMask entry mask «at»).maskAt = some stamp ∧ base < stamp :=
    ⟨«at», by simp [withMask, changed], stale⟩
  simp [publicationRefusal, stamped]

theorem pending_place_refuses_older_input_at_a_moved_cell {own : Db} {entry : Listing Db Cell}
    {base place : Nat} {moved : Cell → Bool} {pending : List (Nat × (Cell → Bool))}
    (currentMask : ¬ ∃ stamp, entry.maskAt = some stamp ∧ base < stamp)
    (listed : (place, moved) ∈ pending) (older : admittedIn entry.life own < place)
    {cell : Cell} (owned : entry.owned cell = true) (moving : moved cell = true) :
    publicationRefusal own base pending entry = some .mergePending := by
  have blocked : ∃ (mark : Nat) (share : Cell → Bool), (mark, share) ∈ pending ∧
      admittedIn entry.life own < mark ∧ ∃ c, entry.owned c = true ∧ share c = true :=
    ⟨place, moved, listed, older, cell, owned, moving⟩
  simp [publicationRefusal, currentMask, blocked]

theorem unmasked_input_without_pending_merge_is_unfenced {own : Db} {entry : Listing Db Cell}
    (base : Nat) (unmasked : entry.maskAt = none) :
    publicationRefusal own base [] entry = none := by
  simp [publicationRefusal, unmasked]

end Masked

end

end RTDB.Repr.Catalog.Readmit
