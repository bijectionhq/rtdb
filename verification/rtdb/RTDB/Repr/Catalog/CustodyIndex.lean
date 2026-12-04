import Std

namespace RTDB.Repr.Catalog.CustodyIndex

abbrev Group := Nat
abbrev Index := Option (List Group)

def maxListed : Nat := 64

private def distinct : List Group → List Group
  | [] => []
  | group :: rest => (distinct rest).insert group

private theorem mem_distinct (group : Group) (groups : List Group) :
    group ∈ distinct groups ↔ group ∈ groups := by
  induction groups with
  | nil => rfl
  | cons first rest ih => simp only [distinct, List.mem_insert_iff, List.mem_cons, ih]

private theorem distinct_nodup (groups : List Group) : (distinct groups).Nodup := by
  induction groups with
  | nil => exact List.nodup_nil
  | cons group rest ih =>
    unfold distinct
    by_cases present : group ∈ distinct rest
    · rwa [List.insert_of_mem present]
    · rw [List.insert_of_not_mem present, List.nodup_cons]
      exact ⟨present, ih⟩

private theorem distinct_length_mono {left right : List Group} (subset : left ⊆ right) :
    (distinct left).length ≤ (distinct right).length := by
  apply (distinct_nodup left).length_le_of_subset
  intro group member
  exact (mem_distinct group right).mpr (subset ((mem_distinct group left).mp member))

def mayHold (index : Index) (group : Group) : Prop :=
  match index with
  | none => True
  | some listed => group ∈ listed

def Records (groups : List Group) (index : Index) : Prop :=
  match index with
  | none => maxListed < (distinct groups).length
  | some listed =>
    listed.Nodup ∧ listed.length ≤ maxListed ∧ ∀ group, group ∈ listed ↔ group ∈ groups

def indexOf (groups : List Group) : Index :=
  let listed := distinct groups
  if maxListed < listed.length then none else some listed

def join (left right : Index) : Index :=
  match left, right with
  | some left, some right => indexOf (left ++ right)
  | _, _ => none

theorem index_of_records (groups : List Group) : Records groups (indexOf groups) := by
  by_cases wide : maxListed < (distinct groups).length
  · simpa only [indexOf, if_pos wide, Records] using wide
  · simp only [indexOf, if_neg wide, Records]
    exact ⟨distinct_nodup groups, Nat.le_of_not_gt wide, fun group => mem_distinct group groups⟩

private theorem records_congr {left right : List Group} {index : Index}
    (recorded : Records left index) (same : ∀ group, group ∈ left ↔ group ∈ right) :
    Records right index := by
  cases index with
  | none =>
    have length := distinct_length_mono (left := left) (right := right) (fun member => (same _).mp member)
    exact Nat.lt_of_lt_of_le recorded length
  | some listed =>
    exact ⟨recorded.1, recorded.2.1, fun group => (recorded.2.2 group).trans (same group)⟩

theorem join_records {left right : List Group} {leftIndex rightIndex : Index}
    (leftRecorded : Records left leftIndex) (rightRecorded : Records right rightIndex) :
    Records (left ++ right) (join leftIndex rightIndex) := by
  cases leftIndex with
  | none =>
    cases rightIndex <;>
      exact Nat.lt_of_lt_of_le leftRecorded (distinct_length_mono (List.mem_append_left right))
  | some leftListed =>
    cases rightIndex with
    | none =>
      exact Nat.lt_of_lt_of_le rightRecorded (distinct_length_mono (List.mem_append_right left))
    | some rightListed =>
      apply records_congr (index_of_records (leftListed ++ rightListed))
      intro group
      simp only [List.mem_append, leftRecorded.2.2 group, rightRecorded.2.2 group]

theorem records_covers {groups : List Group} {index : Index} {group : Group}
    (recorded : Records groups index) (present : group ∈ groups) : mayHold index group := by
  cases index with
  | none => exact True.intro
  | some listed => exact (recorded.2.2 group).mpr present

theorem records_wide {groups : List Group} {index : Index} (recorded : Records groups index) :
    index = none ↔ maxListed < (distinct groups).length := by
  cases index with
  | none => exact ⟨fun _ => recorded, fun _ => rfl⟩
  | some listed =>
    constructor
    · intro impossible
      cases impossible
    · intro wide
      have length : (distinct groups).length ≤ listed.length := by
        apply (distinct_nodup groups).length_le_of_subset
        intro group member
        exact (recorded.2.2 group).mpr ((mem_distinct group groups).mp member)
      exact False.elim (Nat.not_lt_of_ge (Nat.le_trans length recorded.2.1) wide)

private def empty : Index := some []

private theorem empty_records : Records [] empty := by
  simp [Records, empty]

private theorem fold_records {Item : Type} (items : List Item) (groupsOf : Item → List Group)
    (indexOfItem : Item → Index) (itemRecords : ∀ item ∈ items, Records (groupsOf item) (indexOfItem item))
    (seen : List Group) (start : Index) (startRecords : Records seen start) :
    Records (seen ++ items.flatMap groupsOf) (items.foldl (fun i item => join i (indexOfItem item)) start) := by
  induction items generalizing seen start with
  | nil => simpa using startRecords
  | cons item rest ih =>
    have headRecords := itemRecords item List.mem_cons_self
    have tailRecords : ∀ next ∈ rest, Records (groupsOf next) (indexOfItem next) :=
      fun next member => itemRecords next (List.mem_cons_of_mem _ member)
    simpa only [List.flatMap_cons, List.foldl_cons, List.append_assoc] using
      ih tailRecords (seen ++ groupsOf item) (join start (indexOfItem item))
        (join_records startRecords headRecords)

def pageIndex (namedPutGroups : List Group) : Index :=
  namedPutGroups.foldl (fun index group => join index (indexOf [group])) empty

theorem page_records (groups : List Group) : Records groups (pageIndex groups) := by
  have projected : groups.flatMap (fun group => [group]) = groups := by
    induction groups with
    | nil => rfl
    | cons group rest ih => simp [ih]
  simpa only [pageIndex, projected, List.nil_append] using
    fold_records groups (fun group => [group]) (fun group => indexOf [group])
      (fun group _ => index_of_records [group]) [] empty empty_records

def fileIndex (pages : List (List Group)) : Index :=
  pages.foldl (fun index page => join index (pageIndex page)) empty

theorem file_records (pages : List (List Group)) : Records (pages.flatMap id) (fileIndex pages) := by
  simpa only [fileIndex, List.nil_append] using
    fold_records pages id pageIndex (fun page _ => page_records page) [] empty empty_records

theorem file_never_omits_group (pages : List (List Group)) (group : Group)
    (present : group ∈ pages.flatMap id) : mayHold (fileIndex pages) group :=
  records_covers (file_records pages) present

theorem file_is_any_iff_over_bound (pages : List (List Group)) :
    fileIndex pages = none ↔ maxListed < (distinct (pages.flatMap id)).length :=
  records_wide (file_records pages)

def readFileIndex (summary : Option Index) : Index := summary.getD none

theorem missing_index_is_any :
    readFileIndex none = none ∧ readFileIndex (some none) = none := ⟨rfl, rfl⟩

def tableIndex (liveFiles : List (Option Index)) : Index :=
  liveFiles.foldl (fun index file => join index (readFileIndex file)) empty

private theorem join_covers {left right : Index} {group : Group}
    (member : mayHold left group ∨ mayHold right group) : mayHold (join left right) group := by
  cases left with
  | none => cases right <;> exact True.intro
  | some left =>
    cases right with
    | none => exact True.intro
    | some right =>
      exact records_covers (index_of_records (left ++ right)) (List.mem_append.mpr member)

private theorem fold_covers (files : List (Option Index)) (start : Index) (group : Group)
    (member : mayHold start group ∨ ∃ file ∈ files, mayHold (readFileIndex file) group) :
    mayHold (files.foldl (fun index file => join index (readFileIndex file)) start) group := by
  induction files generalizing start with
  | nil =>
    rcases member with covered | ⟨file, present, _⟩
    · exact covered
    · cases present
  | cons file rest ih =>
    rw [List.foldl_cons]
    apply ih
    rcases member with covered | ⟨found, present, covered⟩
    · exact Or.inl (join_covers (Or.inl covered))
    · rcases List.mem_cons.mp present with same | inRest
      · subst found
        exact Or.inl (join_covers (Or.inr covered))
      · exact Or.inr ⟨found, inRest, covered⟩

theorem table_covers_each_live_file (liveFiles : List (Option Index)) (file : Option Index) (group : Group)
    (live : file ∈ liveFiles) (possible : mayHold (readFileIndex file) group) :
    mayHold (tableIndex liveFiles) group :=
  fold_covers liveFiles empty group (Or.inr ⟨file, live, possible⟩)

private theorem fold_any (files : List (Option Index)) :
    files.foldl (fun index file => join index (readFileIndex file)) none = none := by
  induction files with
  | nil => rfl
  | cons file rest ih =>
    have joined : join none (readFileIndex file) = none := by
      cases readFileIndex file <;> rfl
    rw [List.foldl_cons, joined]
    exact ih

theorem any_live_file_makes_table_any (liveFiles : List (Option Index)) (file : Option Index)
    (live : file ∈ liveFiles) (unknown : readFileIndex file = none) : tableIndex liveFiles = none := by
  have absorb (files : List (Option Index)) (start : Index) (present : file ∈ files) :
      files.foldl (fun index entry => join index (readFileIndex entry)) start = none := by
    induction files generalizing start with
    | nil => cases present
    | cons first rest ih =>
      rw [List.foldl_cons]
      rcases List.mem_cons.mp present with same | inRest
      · subst first
        rw [unknown]
        cases start <;> exact fold_any rest
      · exact ih (join start (readFileIndex first)) inRest
  exact absorb liveFiles empty live

theorem table_records_known_live_files (liveFiles : List (Option Index))
    (known : ∀ file ∈ liveFiles, ∃ listed, readFileIndex file = some listed ∧ listed.Nodup ∧ listed.length ≤ maxListed) :
    Records (liveFiles.flatMap fun file => (readFileIndex file).getD []) (tableIndex liveFiles) := by
  have entry (file : Option Index) (live : file ∈ liveFiles) :
      Records ((readFileIndex file).getD []) (readFileIndex file) := by
    obtain ⟨listed, decoded, nodup, bound⟩ := known file live
    rw [decoded]
    exact ⟨nodup, bound, fun _ => Iff.rfl⟩
  simpa only [tableIndex, List.nil_append] using
    fold_records liveFiles (fun file => (readFileIndex file).getD []) readFileIndex entry [] empty empty_records

set_option maxRecDepth 4096 in
theorem truncate_at_limit_loses_a_group :
    fileIndex [List.range 65] = none ∧ 64 ∉ (distinct (List.range 65)).take maxListed := by decide

theorem dropping_a_live_file_loses_its_group :
    let files : List (Option Index) := [some (some [7]), some (some [8])]
    tableIndex files = some [7, 8] ∧ tableIndex files.tail = some [8] ∧ 7 ∉ ([8] : List Group) := by decide

theorem reading_missing_as_empty_loses_a_possible_group :
    tableIndex [some (some [7]), none] = none ∧
      tableIndex [some (some [7]), some empty] = some [7] ∧ 8 ∉ ([7] : List Group) := by decide

#print axioms index_of_records
#print axioms join_records
#print axioms file_never_omits_group
#print axioms file_is_any_iff_over_bound
#print axioms missing_index_is_any
#print axioms table_covers_each_live_file
#print axioms any_live_file_makes_table_any
#print axioms table_records_known_live_files
#print axioms truncate_at_limit_loses_a_group
#print axioms dropping_a_live_file_loses_its_group
#print axioms reading_missing_as_empty_loses_a_possible_group

end RTDB.Repr.Catalog.CustodyIndex
