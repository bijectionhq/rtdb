use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize};

use bytes::Bytes;
use rtdb_history::row_deadline::Edit;
use rtdb_index::{lifecycle::StageLease, total::{Overflow, TotalFrame}};
use rtdb_typed::{
    erase::binding,
    filter::{
        Column, Compare, Filter, Keyset, KeysetSide, MembershipInterval, MembershipIntervalSet, MembershipRegistry,
        OrderKey, PlaceSetSelector, PlaceSetUnion, Predicate, ValidSelect,
    },
    generation_floor::GenerationFloor,
    instant,
    interest::Selection,
    model::{
        ColumnDef, ColumnType, F32, F64, IndexDef, IndexKind, OnExpire, PlaceBy, Row,
        TableDef, TableName, TotalBound, ValidMode, ValidTime, Value,
    },
    query::{FirstExpiry, Group, Measure, Nearness, Projection, Query, Shape, SpatialArea, Staged, FuseComponent, FuseRank},
    submit::{
        AdmittedBoundFit, Alternative, AssertionGroup, BoundContributors, BoundCrossing, BoundDebit, BoundDebits, BoundDisposition, BoundGroup,
        BoundedAdd, Branch, Capacity, Condition,
        CapacityDisclosure, DeadlineMinimumArm, EraseUnits, FieldDelta, GlobalRef, Guard, HistoryWindow, Instant, Key, Mutation, PutRow, Refusal,
        RowDeadlineAddress, RowDeadlineEdit, SubmitSite, Term, UniqueCondition, UniqueGroup, WindowSide,
    },
};
use rtdb_value::{labels::Visibility, place::row_key, timestamp::Timestamp, unit_digest::GenerationUnit};

use crate::{
    Batch, BoundIntentSpec, Change, Check, Coverage, Database, Due, EventKind, Expected, ExpectedDeadline, InterestTarget, Mark, Operation, ReadAnswer, Stage, Vector,
};

pub(crate) const HERE: &[u8] = b"tenant\0here";
const THERE: &[u8] = b"other_\0here";
const DESCRIBE: &str = "typed.describe";
const STAGE_LEASE: &str = "typed.stage-lease";
const REPAIR: &str = "typed.live-section-repair";
const FRAME: &str = "typed.total-frame";

/// The C1–C7 corpus, with relative timestamps anchored to the fixture's clock.
/// Each engine scenario has its own table names in the application schema.
pub fn vectors(epoch: Timestamp) -> Vec<Vector> {
    let f = Fixture { epoch };
    let mut vectors = f.evolution();
    vectors.extend(f.lifecycle());
    vectors.push(f.activation());
    vectors.push(f.deadline_terms());
    vectors.push(f.place_closure());
    vectors.push(f.literal_destinations());
    vectors.push(f.indexed_destinations());
    vectors.push(f.delete_before_image());
    vectors.push(f.change_transition());
    vectors.push(f.unit_id_minimum());
    vectors.push(f.generation_admission());
    vectors.push(f.primary_and_speculative_rows());
    vectors.push(f.primary_rows_empty_window_and_system_from());
    vectors.push(f.ranked_place_closure());
    vectors.push(f.bounded_add());
    vectors.extend(f.bound_prefixes());
    vectors.extend(f.bound_fit());
    vectors.push(f.bound_exact_after_reclaim());
    vectors.push(f.held_interests());
    vectors.push(f.held_aggregate_witness());
    vectors.push(f.arm_observations());
    vectors.push(f.answer_guard());
    vectors.push(f.global_guard_ordinal());
    vectors.push(f.named_global_changes());
    vectors.push(f.place_census());
    vectors.push(f.complete_summary_witnesses());
    vectors.push(f.summary_contributor_witnesses());
    vectors.push(f.count_contributor_redemption());
    vectors.push(f.empty_range_witness());
    vectors.push(f.first_expiry());
    vectors.push(f.live_minimum_witness());
    vectors.extend(f.total_frames());
    vectors.extend(f.refusals());
    vectors.push(f.visibility_declarations());
    vectors.push(f.operand_kinds());
    vectors.push(f.position_kinds());
    vectors.push(f.named_places());
    vectors.push(f.placement_declarations());
    vectors.push(f.retraction());
    vectors.push(f.uniqueness());
    vectors.push(f.instant_series());
    vectors.push(f.keyed_reactions());
    vectors.push(f.indexed_sealed_changes());
    vectors.push(f.change_cursor_pin());
    vectors.push(f.held_census_ranges());
    vectors.push(f.erased_put());
    vectors.push(f.erased_delete());
    vectors.push(f.closed_delete());
    vectors.push(f.forked_closed_delete());
    vectors.push(f.held_unit_erasure());
    vectors.push(f.purge_family_mask());
    vectors.push(f.unit_bindings());
    vectors.push(f.retention());
    vectors.push(f.dropped_and_defined_again());
    vectors.push(f.frozen_deadlines());
    vectors
}

pub(crate) struct Fixture {
    pub(crate) epoch: Timestamp,
}

impl Fixture {
    fn bound_prefixes(&self) -> [Vector; 2] {
        let case = |name, features, maximum, first, debit, fitting| {
            let mut def = self.def(name);
            def.columns = vec![column("amount", ColumnType::Int64, false, None)];
            def.indexes = vec![IndexDef {
                name: "exposure".into(),
                kind: IndexKind::Total {
                    group_by: vec![], sums: vec!["amount".into()], keeps_erased: false,
                    overflow: Default::default(), on_expire: Default::default(),
                    bound: Some(TotalBound::new("amount".into(), maximum, vec![])),
                },
            }];
            let insert = |id, amount| {
                let mut row = row(HERE, id, "");
                row.columns = [("amount".into(), Term::Value(Value::Int64(amount)))].into();
                row.bound_debits = BoundDebits::new(vec![BoundDebit {
                    group: BoundGroup { table: def.table.clone(), index: "exposure".into(), scope: vec![] },
                    disposition: BoundDisposition::Refuse,
                }]).unwrap();
                put(&def, row)
            };
            let denied = self.batch(2, vec![insert(1, first), insert(2, debit), insert(2, fitting)]);
            let expected = || Expected::Refused(Refusal::CapacityExceeded(Box::new(Capacity {
                disclosure: Some(CapacityDisclosure {
                    table: def.table.clone(), index: "exposure".into(), scope: vec![], full: maximum == 0,
                    exact_bound: true, contributors: BoundContributors {
                        mutations: if first > 0 { [0, 1].into() } else { [1].into() },
                        condition_adds: Default::default(),
                    },
                    first_crossing: Some(BoundCrossing { site: SubmitSite::Primary, mutation_index: 1, headroom: maximum }),
                }),
            })).at(SubmitSite::Primary));
            let selection = shape(&def, Shape::Count);
            Vector {
                name,
                features,
                setup: vec![self.batch(1, vec![define(&def)])],
                operation: vec![
                    submit(denied.clone(), expected()),
                    submit(denied, expected()),
                    read(None, selection.clone(), Expected::Read(ReadAnswer::Count(0))),
                    applied(self.batch(3, vec![insert(1, first), insert(2, fitting)]), "fits"),
                    read(Some("fits"), selection, Expected::Read(ReadAnswer::Count(2))),
                ],
            }
        };
        [
            case("first_bound_crossing", &["typed.bound-first-crossing", "typed.bound-prefix-judgement"][..], 5, 4, 2, 1),
            case("zero_bound_maximum", &["typed.bound-zero-maximum"][..], 0, 0, 1, 0),
        ]
    }

    fn bound_fit(&self) -> [Vector; 2] {
        let case = |name, table, features, limits: &[(&str, u64)]| {
            let mut def = self.def(table);
            def.columns = vec![column("amount", ColumnType::Int64, false, None)];
            def.indexes = limits.iter().map(|(index, maximum)| IndexDef {
                name: (*index).into(),
                kind: IndexKind::Total {
                    group_by: vec![], sums: vec!["amount".into()], keeps_erased: false,
                    overflow: Default::default(), on_expire: Default::default(),
                    bound: Some(TotalBound::new("amount".into(), *maximum, vec![])),
                },
            }).collect();
            let groups: Vec<_> = limits.iter().map(|(index, _)| BoundGroup {
                table: def.table.clone(), index: (*index).into(), scope: vec![],
            }).collect();
            let insert = |id, amount| {
                let mut row = row(HERE, id, "");
                row.columns = [("amount".into(), Term::Value(Value::Int64(amount)))].into();
                row.bound_debits = BoundDebits::new(groups.iter().cloned().map(|group| BoundDebit {
                    group, disposition: BoundDisposition::Refuse,
                }).collect()).unwrap();
                put(&def, row)
            };
            let condition = Condition::AdmittedBoundFit(AdmittedBoundFit::new(groups.clone()).unwrap());
            let reserve = |retry, id, amount, fallback| Batch {
                alternative: Some(Alternative { condition: condition.clone(), on_false: vec![insert(fallback, 0)] }),
                ..self.batch(retry, vec![insert(id, amount)])
            };
            let full = i64::try_from(limits.last().unwrap().1).unwrap();
            let partial_denial = reserve(3, 2, 1, 4);
            let full_denial = reserve(4, 3, 6, 5);
            let row_at = |id, amount| (HERE.to_vec(), vec![id], BTreeMap::from([("amount".into(), Value::Int64(amount))]));
            Vector {
                name,
                features,
                setup: vec![self.batch(1, vec![define(&def)])],
                operation: vec![
                    submit(reserve(2, 1, full, 6), Expected::SelectedArm {
                        mark: "fits", branch: Branch::Primary, fit_denials: vec![],
                    }),
                    submit(partial_denial.clone(), Expected::SelectedArm {
                        mark: "ceiling", branch: Branch::Alternative, fit_denials: vec![groups.last().unwrap().clone()],
                    }),
                    submit(full_denial, Expected::SelectedArm { mark: "all", branch: Branch::Alternative, fit_denials: groups }),
                    submit(partial_denial, Expected::Replay("ceiling")),
                    read(Some("all"), rows(&def), Expected::Rows { cells: vec![row_at(1, full), row_at(4, 0), row_at(5, 0)] }),
                ],
            }
        };
        [
            case("a fit condition selects and replays its alternative", "bound_fit", &["typed.bound-fit-condition"][..], &[("capacity", 5)]),
            case("a multi-bound fit distinguishes one denied group from both", "multi_bound_fit", &["typed.bound-multi-fit-condition"][..], &[("capacity", 5), ("ceiling", 2)]),
        ]
    }

    fn held_interests(&self) -> Vector {
        let def = self.def("held_interests");
        let mut registry = self.def("held_registry");
        registry.columns = vec![
            column("rank", ColumnType::Int64, false, None),
            column("member", ColumnType::Id, false, None),
        ];
        registry.indexes.push(IndexDef {
            name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "member".into()] },
        });
        let registry_place = b"registry";
        let grant = |id, rank, member: &[u8]| {
            let mut record = row(registry_place, id, "");
            record.columns = BTreeMap::from([
                ("rank".into(), Term::Value(Value::Int64(rank))),
                ("member".into(), Term::Value(Value::Id(member.to_vec()))),
            ]);
            put(&registry, record)
        };
        let interval = |family: &[u8], lower, upper| MembershipInterval {
            family: family.to_vec(), lower: Some(vec![Value::Int64(lower)]), upper: Some(vec![Value::Int64(upper)]),
        };
        let selector = PlaceSetSelector::IndexedIntervals {
            registry: MembershipRegistry {
                table: registry.table.clone(), index: "by_rank".into(), place: registry_place.to_vec(),
                valid: None, member_column: "member".into(),
            },
            intervals: MembershipIntervalSet::new(vec![interval(b"tenant", 1, 3), interval(b"other_", 5, 7)]).unwrap(),
        };
        let gap = b"other_\0gap";
        let filter = Some(Filter::PlaceSetUnion {
            union: PlaceSetUnion::new([selector, PlaceSetSelector::ExactDestination(HERE.to_vec())]).unwrap(),
            residual: None,
        });
        let query = Query {
            predicate: Predicate { places: BTreeSet::new(), filter: filter.clone(), ..predicate(&def, HERE) },
            ..shape(&def, Shape::Count)
        };
        let selection = Selection {
            table: def.table.clone(), places: BTreeSet::new(), families: BTreeSet::new(), filter, projection: rtdb_typed::interest::ChangeProjection::Full,
        };
        let follow = |target, invalidated| Check {
            operation: Operation::InterestEvents { after: "initial", through: "admitted", target },
            expected: Expected::InterestEvents {
                events: vec![("row", HERE.to_vec(), vec![1], EventKind::Put)],
                ranges: vec![(HERE.to_vec(), invalidated), (THERE.to_vec(), invalidated)],
                invalidated: Some(invalidated),
            },
        };
        Vector {
            name: "held answers and an indexed union follow the same destinations until membership changes",
            features: &[
                "typed.held-answer-interest", "typed.held-answer-interest-recipe", "typed.place-set-indexed-interest",
                "typed.positioned-witness-events", "typed.range-completeness",
            ],
            setup: vec![self.batch(1, vec![define(&def), define(&registry)])],
            operation: vec![
                applied(self.batch(2, vec![
                    put(&def, row(HERE, 1, "first")), put(&def, row(THERE, 2, "second")),
                    put(&def, row(gap, 3, "in the gap")), grant(1, 1, HERE), grant(2, 5, THERE), grant(3, 4, gap),
                ]), "initial"),
                Check {
                    operation: Operation::RecordedRead { query, save: "held" },
                    expected: Expected::Read(ReadAnswer::Count(2)),
                },
                applied(self.batch(3, vec![put(&def, row(HERE, 1, "changed"))]), "row"),
                applied(self.batch(4, vec![grant(4, 6, gap)]), "admitted"),
                follow(InterestTarget::HeldAnswer("held"), "row"),
                follow(InterestTarget::HeldAnswerWithRecipe("held"), "row"),
                follow(InterestTarget::Selection(selection), "admitted"),
            ],
        }
    }

    fn held_aggregate_witness(&self) -> Vector {
        let mut def = self.def("held_aggregate");
        def.indexes.push(total_index(OnExpire::Drop));
        Vector {
            name: "a held complete total follows its place until a contributor changes",
            features: &["typed.held-aggregate-witness"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![put(&def, row(HERE, 1, "first"))]), "initial"),
                Check { operation: Operation::RecordedRead { query: total(&def, None), save: "held" }, expected: count(1) },
                applied(self.batch(3, vec![put(&def, row(THERE, 2, "elsewhere"))]), "outside"),
                applied(self.batch(4, vec![put(&def, row(HERE, 2, "second"))]), "inside"),
                Check {
                    operation: Operation::InterestEvents {
                        after: "initial", through: "inside", target: InterestTarget::HeldAnswerWithRecipe("held"),
                    },
                    expected: Expected::InterestEvents {
                        events: vec![("inside", HERE.to_vec(), vec![2], EventKind::Put)],
                        ranges: vec![(HERE.to_vec(), "inside")],
                        invalidated: Some("inside"),
                    },
                },
            ],
        }
    }

    fn bound_exact_after_reclaim(&self) -> Vector {
        let mut def = self.def("bound_exact");
        def.columns = vec![column("amount", ColumnType::Int64, false, None)];
        def.indexes = vec![IndexDef {
            name: "total".into(),
            kind: IndexKind::Total {
                group_by: vec![], sums: vec!["amount".into()], keeps_erased: false,
                overflow: Default::default(), on_expire: Default::default(),
                bound: Some(TotalBound::new("amount".into(), 5, vec![])),
            },
        }];
        let insert = |id, amount| {
            let mut row = row(HERE, id, "");
            row.columns = [("amount".into(), Term::Value(Value::Int64(amount)))].into();
            row.bound_debits = BoundDebits::new(vec![BoundDebit {
                group: BoundGroup { table: def.table.clone(), index: "total".into(), scope: vec![] },
                disposition: BoundDisposition::Refuse,
            }]).unwrap();
            put(&def, row)
        };
        let denied = |headroom| Expected::Refused(Refusal::CapacityExceeded(Box::new(Capacity {
            disclosure: Some(CapacityDisclosure {
                table: def.table.clone(), index: "total".into(), scope: vec![], full: headroom == 0,
                exact_bound: true,
                contributors: BoundContributors { mutations: [0].into(), condition_adds: Default::default() },
                first_crossing: Some(BoundCrossing { site: SubmitSite::Primary, mutation_index: 0, headroom }),
            }),
        })).at(SubmitSite::Primary));
        let summed = |count, sum| Expected::Read(ReadAnswer::Total { count, sums: vec![i128::from(sum)] });
        Vector {
            name: "a cleared capacity denial leaves the bound exact until a credit reopens it",
            features: &["typed.bound-exact-after-reclaim"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![insert(1, 3)]), "three"),
                submit(self.batch(3, vec![insert(2, 3)]), denied(2)),
                read(None, total(&def, None), summed(1, 3)),
                applied(self.batch(4, vec![insert(2, 2)]), "five"),
                submit(self.batch(5, vec![insert(3, 1)]), denied(0)),
                read(Some("five"), total(&def, None), summed(2, 5)),
                applied(self.batch(6, vec![Mutation::Delete { table: def.table.clone(), place: HERE.to_vec(), id: vec![1], units: Default::default() }]), "credit"),
                applied(self.batch(7, vec![insert(3, 3)]), "refilled"),
                read(Some("refilled"), total(&def, None), summed(2, 5)),
            ],
        }
    }

    fn arm_observations(&self) -> Vector {
        let def = self.def("arm_observations");
        let absent = |id| Guard::Absent {
            predicate: Predicate {
                filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![id]) }),
                ..predicate(&def, HERE)
            },
        };
        let conditional = |retry, primary, alternative| Batch {
            alternative: Some(Alternative {
                condition: Condition::Guards(AssertionGroup::new(vec![absent(1)]).unwrap()),
                on_false: vec![Mutation::Observe(absent(alternative)), put(&def, row(HERE, 6, "alternative"))],
            }),
            ..self.batch(retry, vec![Mutation::Observe(absent(primary)), put(&def, row(HERE, 5, "primary"))])
        };
        let fallback = conditional(5, 2, 3);
        Vector {
            name: "only the selected arm contributes observations and their ordinals",
            features: &["typed.arm-observations"],
            setup: vec![self.batch(1, vec![define(&def), put(&def, row(HERE, 2, "occupied"))])],
            operation: vec![
                submit(conditional(2, 3, 2), Expected::SelectedArm { mark: "primary", branch: Branch::Primary, fit_denials: vec![] }),
                applied(self.batch(3, vec![put(&def, row(HERE, 1, "condition"))]), "condition"),
                submit(conditional(4, 3, 2), Expected::Refused(Refusal::AssertFailed { guard: 2, competitor: None })),
                read(Some("condition"), shape(&def, Shape::Count), Expected::Read(ReadAnswer::Count(3))),
                submit(fallback.clone(), Expected::SelectedArm { mark: "alternative", branch: Branch::Alternative, fit_denials: vec![] }),
                submit(fallback, Expected::Replay("alternative")),
                read(Some("alternative"), shape(&def, Shape::Count), Expected::Read(ReadAnswer::Count(4))),
            ],
        }
    }

    fn place_census(&self) -> Vector {
        let def = self.def("place_census");
        let insert = |place: &[u8], id| put(&def, row(place, id, "occupied"));
        let census = |at, witness, places: &[&[u8]]| Check {
            operation: Operation::PlaceCensus { at, table: def.table.clone(), witness },
            expected: Expected::CensusPages(if places.is_empty() {
                vec![vec![]]
            } else {
                places.iter().map(|place| vec![place.to_vec()]).collect()
            }),
        };
        let guard = |retry, expected| Check {
            operation: Operation::WitnessGuard { check: self.batch(retry, vec![]), witness: "before" }, expected,
        };
        Vector {
            name: "retained place census and ordered witness redemption",
            features: &["typed.place-census"],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![Mutation::Define(def.clone())]), "defined"),
                census("defined", "empty", &[]),
                applied(self.batch(2, vec![insert(b"z", 2), insert(b"a", 1)]), "occupied"),
                applied(self.batch(3, vec![Mutation::Delete {
                    table: def.table.clone(), place: b"a".to_vec(), id: vec![1], units: Default::default(),
                }]), "deleted"),
                census("deleted", "before", &[b"a", b"z"]),
                applied(self.batch(4, vec![insert(b"z", 3)]), "same-place"),
                guard(5, Expected::Validated),
                applied(self.batch(6, vec![insert(b"m", 4)]), "new-place"),
                guard(7, Expected::Refused(Refusal::AssertFailed { guard: 0, competitor: None })),
                census("deleted", "retained", &[b"a", b"z"]),
                census("new-place", "current", &[b"a", b"m", b"z"]),
            ],
        }
    }

    fn time(&self, seconds: i64) -> Timestamp {
        Timestamp(self.epoch.0 + seconds * 1_000_000)
    }

    pub(crate) fn def(&self, name: &str) -> TableDef {
        TableDef {
            table: TableName::new("app", name).expect("a conformance table name"),
            columns: vec![column("body", ColumnType::Utf8, false, None)],
            indexes: vec![],
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
        }
    }

    pub(crate) fn batch(&self, retry: u8, ops: Vec<Mutation>) -> Batch {
        Batch {
            at: self.time(i64::from(retry)),
            retry,
            ops,
            guards: vec![],
            alternative: None,
            within: None,
            generation_lease: None,
        }
    }

    fn evolution(&self) -> Vec<Vector> {
        let base = self.def("evolution");
        let mut nullable = base.clone();
        nullable.columns[0].nullable = true;
        let mut added_nullable = base.clone();
        added_nullable
            .columns
            .push(column("optional", ColumnType::Int64, true, None));
        let mut backfilled = added_nullable.clone();
        backfilled.columns.push(column(
            "label",
            ColumnType::Utf8,
            false,
            Some(Value::Utf8("backfill".into())),
        ));
        let mut omitted_backfill = backfilled.clone();
        omitted_backfill.columns[2].backfill = None;
        let mut changed_backfill = backfilled.clone();
        changed_backfill.columns[2].backfill = Some(Value::Utf8("changed".into()));
        let mut first_backfill = base.clone();
        first_backfill.columns[0].backfill = Some(Value::Utf8("changed".into()));
        let mut required_add = backfilled.clone();
        required_add.columns[2].backfill = Some(Value::Null);
        let mut removed = base.clone();
        removed.columns.clear();
        let mut renamed = base.clone();
        renamed.columns[0].name = "renamed".into();
        let mut retyped = base.clone();
        retyped.columns[0].ty = ColumnType::Binary;
        let mut valid = base.clone();
        valid.valid_mode = (true).into();
        let mut expires = base.clone();
        expires.expires = true;
        let mut placed = base.clone();
        placed.place_by = Some(PlaceBy::place());
        let mut indexed = base.clone();
        indexed.indexes.push(text_index());
        let other_table = self.def("other_evolution");

        let cases = [
            ("unchanged", &base, &base, Some(&base)),
            ("relax nullability", &base, &nullable, Some(&nullable)),
            (
                "add nullable",
                &base,
                &added_nullable,
                Some(&added_nullable),
            ),
            (
                "add backfilled",
                &added_nullable,
                &backfilled,
                Some(&backfilled),
            ),
            (
                "repeat backfill",
                &backfilled,
                &backfilled,
                Some(&backfilled),
            ),
            (
                "omit retained backfill",
                &backfilled,
                &omitted_backfill,
                Some(&backfilled),
            ),
            ("change backfill", &backfilled, &changed_backfill, None),
            ("set an old column's backfill", &base, &first_backfill, None),
            (
                "add required with null backfill",
                &added_nullable,
                &required_add,
                None,
            ),
            (
                "add required without backfill",
                &added_nullable,
                &omitted_backfill,
                None,
            ),
            ("tighten nullability", &nullable, &base, None),
            ("drop column", &base, &removed, None),
            ("rename column", &base, &renamed, None),
            ("change column type", &base, &retyped, None),
            ("enable valid time", &base, &valid, None),
            ("disable valid time", &valid, &base, None),
            ("add lifetime", &base, &expires, Some(&expires)),
            ("remove lifetime", &expires, &base, None),
            ("add placement", &base, &placed, None),
            ("remove placement", &placed, &base, None),
            ("add index", &base, &indexed, Some(&indexed)),
            ("remove index", &indexed, &base, Some(&base)),
            ("rename table", &base, &other_table, None),
        ];
        let mut truth_table = cases
            .into_iter()
            .map(|(name, current, proposed, result)| Vector {
                name,
                features: &[],
                setup: vec![],
                operation: vec![Check {
                    operation: Operation::Evolution {
                        current: current.clone(),
                        proposed: proposed.clone(),
                    },
                    expected: Expected::Evolution(result.cloned()),
                }],
            })
            .collect::<Vec<_>>();

        let base = TableDef {
            table: self.def("evolution_history").table,
            valid_mode: true.into(),
            ..base
        };
        let next = TableDef {
            columns: backfilled.columns,
            ..base.clone()
        };
        let mut old = row(HERE, 1, "old");
        old.valid_from = Some(Instant::At(self.time(-5).0));
        old.valid_to = Some(Instant::At(self.time(10).0));
        let mut new = row(HERE, 1, "new");
        new.valid_from = Some(Instant::At(self.time(10).0));
        new.columns
            .insert("label".into(), Term::Value(Value::Utf8("explicit".into())));
        new.columns
            .insert("optional".into(), Term::Value(Value::Int64(8)));
        let query = |valid| Query {
            predicate: Predicate {
                valid: ValidSelect::At(self.time(valid).0),
                ..predicate(&base, HERE)
            },
            ..rows(&base)
        };
        let old_expected = cells(
            HERE,
            1,
            [
                ("body", Value::Utf8("old".into())),
                ("label", Value::Utf8("backfill".into())),
                ("optional", Value::Null),
            ],
        );
        let new_expected = cells(
            HERE,
            1,
            [
                ("body", Value::Utf8("new".into())),
                ("label", Value::Utf8("explicit".into())),
                ("optional", Value::Int64(8)),
            ],
        );
        let history = Vector {
            name: "C1 pre-add and post-add versions use Defined.added",
            features: &[DESCRIBE],
            setup: vec![self.batch(1, vec![define(&base)])],
            operation: vec![
                applied(self.batch(2, vec![put(&base, old)]), "old"),
                applied(self.batch(3, vec![define(&next)]), "added"),
                applied(self.batch(4, vec![put(&next, new)]), "new"),
                read(
                    Some("old"),
                    query(0),
                    cells(HERE, 1, [("body", Value::Utf8("old".into()))]),
                ),
                read(Some("new"), query(0), old_expected),
                read(Some("new"), query(10), new_expected),
                read(
                    Some("new"),
                    describe(&next),
                    Expected::Described {
                        def: next.clone(),
                        added: [("label".into(), "added"), ("optional".into(), "added")].into(),
                        stage: None,
                    },
                ),
            ],
        };
        truth_table.push(history);
        truth_table
    }

    fn lifecycle(&self) -> Vec<Vector> {
        let base = self.def("leases");
        let target = with_text(&base);
        let lease = self.time(90);
        let renewed = self.time(120);
        let first = self.batch(4, vec![stage(&target, b"builder", lease)]);
        let stages = |at, owner: &[u8], expires_at, remember, coverage| {
            read(
                at,
                describe(&base),
                described(
                    &base,
                    Some(Stage {
                        remember,
                        name: "by_body",
                        owner: owner.to_vec(),
                        expires_at,
                        coverage,
                    }),
                ),
            )
        };
        let lifecycle = Vector {
            name: "C2 applied stage, replay, renewal, competing owner and declarative unstage",
            features: &[STAGE_LEASE, DESCRIBE],
            setup: vec![self.batch(1, vec![define(&base), put(&base, row(HERE, 1, "fox"))])],
            operation: vec![
                submit(
                    self.batch(2, vec![define(&target)]),
                    Expected::IndexBuilding { mutation: 0 },
                ),
                read(None, describe(&base), described(&base, None)),
                applied(first.clone(), "stage"),
                submit(first, Expected::Replay("stage")),
                applied(
                    self.batch(5, vec![stage(&target, b"builder", lease)]),
                    "idempotent",
                ),
                applied(
                    self.batch(6, vec![stage(&target, b"builder", renewed)]),
                    "renewed",
                ),
                submit(
                    self.batch(7, vec![stage(&target, b"other", renewed)]),
                    Expected::Refused(Refusal::StageHeld {
                        mutation: 0,
                        owner: b"builder".to_vec(),
                    }),
                ),
                Check {
                    operation: Operation::AwaitCoverage {
                        query: describe(&base),
                        until: lease,
                    },
                    expected: Expected::Done,
                },
                stages(
                    None,
                    b"builder",
                    renewed,
                    "renewed",
                    Coverage::GrowsFrom("uncovered"),
                ),
                stages(
                    Some("stage"),
                    b"builder",
                    lease,
                    "stage",
                    Coverage::Observed,
                ),
                stages(
                    Some("idempotent"),
                    b"builder",
                    lease,
                    "idempotent",
                    Coverage::GrowsFrom("stage"),
                ),
                applied(self.batch(8, vec![define(&base)]), "unstaged"),
                read(Some("unstaged"), describe(&base), described(&base, None)),
                applied(
                    self.batch(9, vec![stage(&target, b"other", renewed)]),
                    "new_owner",
                ),
            ],
        };

        let base = self.def("expiry");
        let target = with_text(&base);
        let end = self.time(12);
        let expiry = Vector {
            name: "C2 lease expiry hides the stage and permits takeover",
            features: &[STAGE_LEASE, DESCRIBE],
            setup: vec![self.batch(1, vec![define(&base)])],
            operation: vec![
                applied(
                    self.batch(2, vec![stage(&target, b"builder", end)]),
                    "leased",
                ),
                Check {
                    operation: Operation::WaitUntil(self.time(13)),
                    expected: Expected::Done,
                },
                applied(
                    self.batch(13, vec![put(&base, row(HERE, 1, "after expiry"))]),
                    "expired",
                ),
                read(Some("expired"), describe(&base), described(&base, None)),
                read(
                    Some("leased"),
                    describe(&base),
                    described(
                        &base,
                        Some(Stage {
                            remember: "leased",
                            name: "by_body",
                            owner: b"builder".to_vec(),
                            expires_at: end,
                            coverage: Coverage::Observed,
                        }),
                    ),
                ),
                applied(
                    self.batch(14, vec![stage(&target, b"next", self.time(90))]),
                    "taken_over",
                ),
            ],
        };

        let base = self.def("duplicate_schema");
        let target = with_text(&base);
        let stage = stage(&target, b"builder", lease);
        let conflicts = [
            vec![define(&base), define(&target)],
            vec![define(&base), stage.clone()],
            vec![stage.clone(), define(&target)],
            vec![stage.clone(), stage],
        ];
        let mut operation = conflicts
            .into_iter()
            .zip(2..)
            .map(|(ops, retry)| {
                submit(
                    self.batch(retry, ops),
                    Expected::Refused(Refusal::InvalidMutation { mutation: 1 }),
                )
            })
            .collect::<Vec<_>>();
        operation.push(read(None, describe(&base), described(&base, None)));
        let duplicates = Vector {
            name: "C2 two Defines or Stages of the same table refuse the whole batch",
            features: &[STAGE_LEASE, DESCRIBE],
            setup: vec![self.batch(1, vec![define(&base)])],
            operation,
        };
        vec![lifecycle, expiry, duplicates]
    }

    fn activation(&self) -> Vector {
        let base = self.def("activation");
        let target = with_text(&base);
        let until = self.time(90);
        Vector {
            name: "C3 ranked reads use only active coverage at the activation cut",
            features: &[REPAIR, STAGE_LEASE, DESCRIBE],
            setup: vec![self.batch(1, vec![define(&base), put(&base, row(HERE, 1, "fox"))])],
            operation: vec![
                applied(
                    self.batch(2, vec![stage(&target, b"builder", until)]),
                    "staged",
                ),
                read(
                    Some("staged"),
                    ranked(&base),
                    Expected::Read(ReadAnswer::InvalidQuery),
                ),
                read(
                    Some("staged"),
                    rows(&base),
                    cells(HERE, 1, [("body", Value::Utf8("fox".into()))]),
                ),
                Check {
                    operation: Operation::AwaitCoverage {
                        query: describe(&base),
                        until,
                    },
                    expected: Expected::Done,
                },
                applied(
                    self.batch(
                        3,
                        vec![
                            put(&base, row(HERE, 1, "dog")),
                            put(&base, row(HERE, 2, "fox")),
                        ],
                    ),
                    "changed_while_staged",
                ),
                applied(self.batch(4, vec![define(&target)]), "activated"),
                applied(
                    self.batch(5, vec![put(&base, row(HERE, 3, "fox"))]),
                    "after_activation",
                ),
                read(
                    Some("activated"),
                    ranked(&base),
                    cells(HERE, 2, [("body", Value::Utf8("fox".into()))]),
                ),
                read(
                    Some("changed_while_staged"),
                    ranked(&base),
                    Expected::Read(ReadAnswer::InvalidQuery),
                ),
                read(Some("activated"), describe(&base), described(&target, None)),
            ],
        }
    }

    fn frozen_deadlines(&self) -> Vector {
        let def = self.def("frozen_deadlines");
        let through = self.time(5);
        let pending = || Check {
            operation: Operation::Dues { table: def.table.clone(), place: HERE.to_vec(), through },
            expected: Expected::Dues(vec![
                Due { place: HERE.to_vec(), id: vec![1], role: "run".into() },
                Due { place: HERE.to_vec(), id: vec![2], role: "run".into() },
            ]),
        };
        Vector {
            name: "a terminal deadline walk preserves its exact fired image",
            features: &["typed.reaction-dues"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![
                    put(&def, row(HERE, 1, "one")), deadline(&def, HERE, 1, "run", self.time(3)),
                    put(&def, row(HERE, 2, "two")), deadline(&def, HERE, 2, "run", self.time(3)),
                    deadline(&def, HERE, 2, "later", self.time(300)),
                ]), "armed"),
                pending(),
                Check { operation: Operation::Seal, expected: Expected::Done },
                pending(),
            ],
        }
    }

    fn place_closure(&self) -> Vector {
        let mut def = with_text(&self.def("place_closure"));
        def.indexes.push(total_index(OnExpire::Drop));
        let selection = Selection {
            table: def.table.clone(),
            places: BTreeSet::from([HERE.to_vec()]),
            families: BTreeSet::new(),
            filter: None,
            projection: rtdb_typed::interest::ChangeProjection::Full,
        };
        let due_time = self.time(5);
        let key = (HERE.to_vec(), vec![1]);
        let update = self.batch(
            2,
            vec![
                put(&def, row(HERE, 1, "fox")),
                put(&def, row(THERE, 1, "fox")),
                deadline(&def, HERE, 1, "run", due_time),
                deadline(&def, THERE, 1, "run", due_time),
                put(&def, row(THERE, 2, "second")),
                deadline(&def, THERE, 2, "run", due_time),
            ],
        );
        let expected = || cells(HERE, 1, [("body", Value::Utf8("fox".into()))]);
        let mut by_family = rows(&def);
        by_family.predicate.places.clear();
        by_family.predicate.families.insert(b"tenant".to_vec());
        Vector {
            name: "C4 place closure of rows, ranking, aggregates, change images and row dues",
            features: &["typed.family-admission", "typed.reaction-dues"],
            setup: vec![],
            operation: vec![
                applied(
                    self.batch(
                        1,
                        vec![
                            define(&def),
                            put(&def, row(HERE, 1, "old")),
                            put(&def, row(THERE, 1, "old")),
                        ],
                    ),
                    "before",
                ),
                applied(update, "after"),
                read(Some("after"), rows(&def), expected()),
                read(Some("after"), by_family, expected()),
                read(Some("after"), ranked(&def), expected()),
                read(
                    Some("after"),
                    shape(&def, Shape::Count),
                    Expected::Read(ReadAnswer::Count(1)),
                ),
                read(
                    Some("after"),
                    shape(
                        &def,
                        Shape::Aggregate {
                            group_by: vec!["body".into()],
                            measures: vec![Measure::Count],
                        },
                    ),
                    Expected::Read(ReadAnswer::Groups(vec![Group {
                        key: vec![Value::Utf8("fox".into())],
                        measures: vec![Value::Int64(1)],
                    }])),
                ),
                read(Some("after"), total(&def, None), count(1)),
                Check {
                    operation: Operation::Changes {
                        after: "before",
                        through: "after",
                        selection,
                    },
                    expected: Expected::Changes(vec![key]),
                },
                Check {
                    operation: Operation::Dues {
                        table: def.table.clone(),
                        place: HERE.to_vec(),
                        through: due_time,
                    },
                    expected: Expected::Dues(vec![Due {
                        place: HERE.to_vec(),
                        id: vec![1],
                        role: "run".into(),
                    }]),
                },
                Check {
                    operation: Operation::Dues {
                        table: def.table.clone(),
                        place: THERE.to_vec(),
                        through: due_time,
                    },
                    expected: Expected::Dues(vec![
                        Due { place: THERE.to_vec(), id: vec![1], role: "run".into() },
                        Due { place: THERE.to_vec(), id: vec![2], role: "run".into() },
                    ]),
                },
            ],
        }
    }

    fn literal_destinations(&self) -> Vector {
        let def = self.def("literal_destinations");
        let exact = b"team\0one\0exact";
        let neighboring = b"team\0one\0neighbor";
        let filter = Filter::PlaceSetUnion {
            union: PlaceSetUnion::new([
                PlaceSetSelector::ExactDestination(exact.to_vec()),
                PlaceSetSelector::ExactDestination(HERE.to_vec()),
                PlaceSetSelector::ExactDestination(exact.to_vec()),
            ]).unwrap(),
            residual: Some(Box::new(Filter::Compare {
                column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("included".into()),
            })),
        };
        let selection = Selection {
            table: def.table.clone(), places: BTreeSet::new(), families: BTreeSet::new(),
            filter: Some(filter.clone()), projection: rtdb_typed::interest::ChangeProjection::Full,
        };
        let query = Query {
            predicate: Predicate { places: BTreeSet::new(), filter: Some(filter), ..predicate(&def, HERE) },
            ..shape(&def, Shape::Count)
        };
        Vector {
            name: "Literal destinations apply exactly once before the same residual in reads and changes",
            features: &["typed.place-set-exact-destination", "typed.place-set-literal-selection"],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![define(&def)]), "defined"),
                applied(self.batch(2, vec![
                    put(&def, row(exact, 1, "included")),
                    put(&def, row(HERE, 2, "included")),
                    put(&def, row(exact, 3, "excluded")),
                    put(&def, row(neighboring, 4, "included")),
                ]), "written"),
                read(Some("written"), query, Expected::Read(ReadAnswer::Count(2))),
                Check {
                    operation: Operation::Changes { after: "defined", through: "written", selection },
                    expected: Expected::Changes(vec![(exact.to_vec(), vec![1]), (HERE.to_vec(), vec![2])]),
                },
            ],
        }
    }

    fn indexed_destinations(&self) -> Vector {
        let def = self.def("indexed_destinations");
        let mut registry = self.def("places_registry");
        registry.columns = vec![
            column("rank", ColumnType::Int64, false, None),
            column("member", ColumnType::Id, false, None),
        ];
        registry.indexes.push(IndexDef {
            name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "member".into()] },
        });
        let registry_place = b"registry";
        let grant = |id, rank, member: &[u8]| {
            let mut record = row(registry_place, id, "");
            record.columns = BTreeMap::from([
                ("rank".into(), Term::Value(Value::Int64(rank))),
                ("member".into(), Term::Value(Value::Id(member.to_vec()))),
            ]);
            put(&registry, record)
        };
        let interval = |family: &[u8], lower, upper| MembershipInterval {
            family: family.to_vec(), lower: Some(vec![Value::Int64(lower)]), upper: Some(vec![Value::Int64(upper)]),
        };
        let selector = PlaceSetSelector::IndexedIntervals {
            registry: MembershipRegistry {
                table: registry.table.clone(), index: "by_rank".into(), place: registry_place.to_vec(),
                valid: None, member_column: "member".into(),
            },
            intervals: MembershipIntervalSet::new(vec![interval(b"tenant", 1, 3), interval(b"other_", 5, 7)]).unwrap(),
        };
        let gap = b"other_\0gap";
        let union = PlaceSetUnion::new([selector, PlaceSetSelector::ExactDestination(HERE.to_vec())]).unwrap();
        let place_set = |residual| Some(Filter::PlaceSetUnion { union: union.clone(), residual });
        let query = Query {
            predicate: Predicate {
                places: BTreeSet::new(),
                filter: place_set(None),
                ..predicate(&def, HERE)
            },
            ..shape(&def, Shape::Count)
        };
        let gap_predicate = Predicate {
            filter: place_set(Some(Box::new(Filter::Compare {
                column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("in the gap".into()),
            }))),
            ..query.predicate.clone()
        };
        let gap_rows = Query { predicate: gap_predicate.clone(), ..rows(&def) };
        let check_absent = |retry| Batch {
            guards: vec![Guard::Absent { predicate: gap_predicate.clone() }],
            ..self.batch(retry, vec![])
        };
        let witness_conflicts = |retry, witness| Check {
            operation: Operation::WitnessGuard { check: self.batch(retry, vec![]), witness },
            expected: Expected::Refused(Refusal::AssertFailed { guard: 0, competitor: None }),
        };
        Vector {
            name: "an indexed union witnesses changes to membership and selected rows",
            features: &["typed.place-set-union", "typed.place-set-interval-set", "typed.place-set-indexed-guard", "typed.place-set-row-witness"],
            setup: vec![self.batch(1, vec![define(&def), define(&registry)])],
            operation: vec![
                applied(self.batch(2, vec![
                    put(&def, row(HERE, 1, "first")), put(&def, row(THERE, 2, "second")),
                    put(&def, row(gap, 3, "in the gap")), grant(1, 1, HERE), grant(2, 5, THERE), grant(3, 4, gap),
                ]), "initial"),
                read(Some("initial"), query.clone(), Expected::Read(ReadAnswer::Count(2))),
                Check {
                    operation: Operation::WitnessedRead { query: gap_rows.clone(), save: "excluded" },
                    expected: Expected::Rows { cells: vec![] },
                },
                submit(check_absent(3), Expected::Validated),
                applied(self.batch(4, vec![grant(4, 6, gap)]), "admitted"),
                read(Some("admitted"), query.clone(), Expected::Read(ReadAnswer::Count(3))),
                submit(check_absent(5), Expected::Refused(Refusal::AssertFailed { guard: 0, competitor: None })),
                witness_conflicts(6, "excluded"),
                Check {
                    operation: Operation::WitnessedRead { query: gap_rows, save: "selected" },
                    expected: cells(gap, 3, [("body", Value::Utf8("in the gap".into()))]),
                },
                applied(self.batch(7, vec![Mutation::Delete {
                    table: def.table.clone(), place: gap.to_vec(), id: vec![3], units: Default::default(),
                }]), "deleted"),
                witness_conflicts(8, "selected"),
            ],
        }
    }

    fn change_transition(&self) -> Vector {
        use rtdb_typed::{changes::ChangeAction, interest::ChangeProjection};

        let mut def = self.def("change_transition");
        def.columns.push(column("title", ColumnType::Utf8, true, None));
        let write = |place: &[u8], body| Mutation::Put { table: def.table.clone(), row: row(place, 1, body) };
        let read = |after, through, prior, put| {
            let image = || Row {
                id: vec![1], place: HERE.to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS,
                expires: None, columns: [("title".into(), Value::Null), ("body".into(), Value::Utf8("lamp".into()))].into(),
            };
            Check {
                operation: Operation::Changes {
                    after, through,
                    selection: Selection {
                        table: def.table.clone(), places: [HERE.to_vec()].into(), families: BTreeSet::new(),
                        filter: Some(Filter::Compare {
                            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("lamp".into()),
                        }),
                        projection: ChangeProjection::Columns(["body".into(), "title".into()].into()),
                    },
                },
                expected: Expected::ChangeImages(vec![Change {
                    matched: Some(u32::from(prior)), place: HERE.to_vec(), id: vec![1],
                    before: if prior { vec![image()] } else { Vec::new() },
                    action: if put { ChangeAction::Put(image()) } else { ChangeAction::Delete },
                }]),
            }
        };
        Vector {
            name: "change evidence follows selection entry, replacement and exit at one place",
            features: &["typed.change-transition", "typed.change-projection"],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![define(&def)]), "defined"),
                applied(self.batch(2, vec![write(THERE, "lamp"), write(HERE, "lamp")]), "insert"),
                applied(self.batch(3, vec![write(HERE, "chair")]), "exit"),
                applied(self.batch(4, vec![write(HERE, "lamp")]), "entry"),
                applied(self.batch(5, vec![write(HERE, "lamp")]), "overwrite"),
                read("defined", "insert", false, true),
                read("insert", "exit", true, false),
                read("exit", "entry", false, true),
                read("entry", "overwrite", true, true),
            ],
        }
    }

    fn delete_before_image(&self) -> Vector {
        let def = self.def("delete_before_image");
        let delete = |place: &[u8]| Mutation::Delete {
            table: def.table.clone(),
            place: place.to_vec(),
            id: vec![1], units: Default::default(),
        };
        Vector {
            name: "A selected delete carries the last admitted before-image",
            features: &["typed.delete-before-image"],
            setup: vec![self.batch(1, vec![define(&def), put(&def, row(HERE, 1, "older"))])],
            operation: vec![
                applied(self.batch(2, vec![
                    put(&def, row(HERE, 1, "latest")),
                    put(&def, row(THERE, 1, "outside the selection")),
                ]), "before"),
                applied(self.batch(3, vec![delete(HERE), delete(THERE)]), "deleted"),
                Check {
                    operation: Operation::Changes {
                        after: "before",
                        through: "deleted",
                        selection: Selection {
                            table: def.table.clone(),
                            places: BTreeSet::from([HERE.to_vec()]),
                            families: BTreeSet::new(),
                            filter: None,
                            projection: rtdb_typed::interest::ChangeProjection::Full,
                        },
                    },
                    expected: Expected::ChangeImages(vec![Change {
                        matched: None,
                        place: HERE.to_vec(),
                        id: vec![1],
                        before: vec![Row {
                            id: vec![1],
                            place: HERE.to_vec(),
                            units: BTreeSet::new(),
                            valid: ValidTime::ALWAYS,
                            expires: None,
                            columns: BTreeMap::from([("body".into(), Value::Utf8("latest".into()))]),
                        }],
                        action: rtdb_typed::changes::ChangeAction::Delete,
                    }]),
                },
            ],
        }
    }

    fn unit_id_minimum(&self) -> Vector {
        let def = self.def("unit_id_minimum");
        let home = rtdb_value::unit_digest::HOME_UNIT_PREFIX.to_be_bytes();
        let write = |unit: &[u8]| {
            let mut row = row(HERE, 1, "valid unit");
            row.units.insert(unit.to_vec());
            Mutation::Put { table: def.table.clone(), row }
        };
        Vector {
            name: "A unit needs all eight bytes of its anchor",
            features: &["typed.unit-id-minimum"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                submit(self.batch(2, vec![write(&home[..7])]), Expected::Refused(Refusal::UnitIdTooShort)),
                applied(self.batch(3, vec![write(&home)]), "written"),
                read(Some("written"), rows(&def), cells(HERE, 1, [("body", Value::Utf8("valid unit".into()))])),
            ],
        }
    }

    fn primary_and_speculative_rows(&self) -> Vector {
        let def = self.def("primary_and_speculative");
        let primary = shape(
            &def,
            Shape::PrimaryRows {
                project: Projection::All,
                limit: 32,
                after: None,
                include_system_from: false,
            },
        );
        let mut unbounded = primary.clone();
        unbounded.predicate.places.clear();
        unbounded.predicate.families.insert(b"tenant".to_vec());
        let mut speculative = rows(&def);
        speculative.staged = Staged::new(
            vec![Row {
                id: vec![2],
                place: HERE.to_vec(),
                units: BTreeSet::from([table_unit(&def.table.name)]),
                valid: ValidTime::ALWAYS,
                expires: None,
                columns: BTreeMap::from([("body".into(), Value::Utf8("staged".into()))]),
            }],
            vec![(HERE.to_vec(), vec![1])],
        )
        .expect("valid speculative edits");
        let committed = || cells(HERE, 1, [("body", Value::Utf8("committed".into()))]);
        Vector {
            name: "Primary pages and speculative row edits preserve the committed cut",
            features: &["typed.primary-rows", "typed.speculative-read"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(
                    self.batch(
                        2,
                        vec![
                            put(&def, row(HERE, 1, "committed")),
                            put(&def, row(THERE, 1, "outside the family")),
                        ],
                    ),
                    "committed",
                ),
                read(Some("committed"), primary, committed()),
                read(Some("committed"), unbounded, Expected::Read(ReadAnswer::InvalidQuery)),
                read(
                    Some("committed"),
                    speculative,
                    cells(HERE, 2, [("body", Value::Utf8("staged".into()))]),
                ),
                read(Some("committed"), rows(&def), committed()),
            ],
        }
    }

    fn primary_rows_empty_window_and_system_from(&self) -> Vector {
        let def = self.def("primary_empty_window_system_from");
        let filter = Some(Filter::Compare {
            column: Column::Field("body".into()),
            op: Compare::Eq,
            value: Value::Utf8("hit".into()),
        });
        let mut page1 = shape(
            &def,
            Shape::PrimaryRows {
                project: Projection::All,
                limit: 1,
                after: None,
                include_system_from: true,
            },
        );
        page1.predicate.filter = filter.clone();
        let mut page2 = shape(
            &def,
            Shape::PrimaryRows {
                project: Projection::All,
                limit: 1,
                after: Some(rtdb_typed::filter::Keyset(vec![Value::Binary(row_key(HERE, &[2]))])),
                include_system_from: true,
            },
        );
        page2.predicate.filter = filter;
        Vector {
            name: "Primary rows go on past an empty page and return _system_from",
            features: &["typed.rows-end-early", "typed.primary-rows-system-from"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(
                    self.batch(
                        2,
                        vec![
                            put(&def, row(HERE, 1, "skip-a")),
                            put(&def, row(HERE, 2, "skip-b")),
                            put(&def, row(HERE, 3, "hit")),
                        ],
                    ),
                    "seeded",
                ),
                read(Some("seeded"), page1, Expected::Rows { cells: vec![] }),
                read(Some("seeded"), page2, cells(HERE, 3, [("body", Value::Utf8("hit".into()))])),
            ],
        }
    }

    fn ranked_place_closure(&self) -> Vector {
        let mut def = with_text(&self.def("ranked_place_closure"));
        def.columns.push(column(
            "embedding",
            ColumnType::Vector { dims: 2 },
            false,
            None,
        ));
        def.columns
            .push(column("point", ColumnType::Point, false, None));
        def.indexes.extend([
            IndexDef {
                name: "by_embedding".into(),
                kind: IndexKind::Vector {
                    column: "embedding".into(),
                    filter_fields: vec![],
                    recall: None,
                    model: None,
                    router: Default::default(),
                },
            },
            IndexDef {
                name: "by_point".into(),
                kind: IndexKind::Spatial {
                    column: "point".into(),
                    partition_fields: vec![],
                },
            },
        ]);
        let make_row = |place, label, vector, lon| {
            let mut row = row(place, 1, label);
            row.columns
                .insert("embedding".into(), Term::Value(Value::Vector(vector)));
            row.columns.insert(
                "point".into(),
                Term::Value(Value::Point {
                    lon: F64(lon),
                    lat: F64(0.0),
                }),
            );
            put(&def, row)
        };
        let project = Projection::Columns(["body".into()].into());
        let vector = vec![F32(1.0), F32(0.0)];
        let expected = || cells(HERE, 1, [("body", Value::Utf8("fox here".into()))]);
        Vector {
            name: "C4 vector, fused and spatial answers stay within their selected place",
            features: &["typed.fuse-source-projection", "typed.vector-closed-distance", "typed.vector-route"],
            setup: vec![self.batch(
                1,
                vec![
                    define(&def),
                    make_row(HERE, "fox here", vec![F32(0.0), F32(1.0)], 1.0),
                    make_row(THERE, "fox there", vector.clone(), 0.0),
                ],
            )],
            operation: vec![
                read(
                    None,
                    shape(
                        &def,
                        Shape::Vector {
                            index: "by_embedding".into(),
                            vector: vector.clone(),
                            near: None,
                            project: project.clone(),
                            limit: 32,
                            after: None, within: None,
                        },
                    ),
                    expected(),
                ),
                read(
                    None,
                    shape(
                        &def,
                        Shape::Vector {
                            index: "by_embedding".into(),
                            vector: vec![F32(0.0), F32(1.0)],
                            near: Some(Nearness::Exact),
                            project: project.clone(),
                            limit: 32,
                            after: None,
                            within: Some(F64(-0.0)),
                        },
                    ),
                    expected(),
                ),
                read(
                    None,
                    shape(
                        &def,
                        Shape::Spatial {
                            index: "by_point".into(),
                            area: SpatialArea::Knn {
                                lon: F64(0.0),
                                lat: F64(0.0),
                            },
                            project: project.clone(),
                            limit: 32,
                            after: None,
                        },
                    ),
                    expected(),
                ),
                read(
                    None,
                    shape(
                        &def,
                        Shape::Fuse {
                            components: vec![
                                FuseComponent {
                                    project: project.clone(),
                                    predicate: predicate(&def, HERE),
                                    rank: FuseRank::Text { index: "by_body".into(), query: "fox".into() },
                                    weight: F64(1.0), staged: Default::default(),
                                },
                                FuseComponent {
                                    project: project.clone(),
                                    predicate: predicate(&def, HERE),
                                    rank: FuseRank::Vector { index: "by_embedding".into(), vector, near: None, within: None },
                                    weight: F64(1.0), staged: Default::default(),
                                },
                            ],
                            limit: 32,
                            after: None,
                        },
                    ),
                    expected(),
                ),
            ],
        }
    }

    fn bounded_add(&self) -> Vector {
        let mut def = self.def("counter");
        def.columns = vec![column("n", ColumnType::Int64, false, None)];
        let counter = |place, delta| Mutation::Add(add(&def, place, "n", delta, Overflow::Clamp));
        Vector {
            name: "C4 bounded add keeps counters of the same id distinct by place",
            features: &["typed.place-keyed-bounded-add"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                submit(
                    self.batch(2, vec![counter(HERE, 9), counter(THERE, 2)]),
                    Expected::Applied {
                        mark: "added",
                        adds: vec![9, 2],
                    },
                ),
                submit(
                    self.batch(3, vec![counter(HERE, 4)]),
                    Expected::Applied {
                        mark: "clamped",
                        adds: vec![1],
                    },
                ),
                read(
                    Some("clamped"),
                    rows(&def),
                    cells(HERE, 1, [("n", Value::Int64(10))]),
                ),
                read(
                    Some("clamped"),
                    Query {
                        predicate: predicate(&def, THERE),
                        ..rows(&def)
                    },
                    cells(THERE, 1, [("n", Value::Int64(2))]),
                ),
            ],
        }
    }

    fn answer_guard(&self) -> Vector {
        let mut def = self.def("answer_guard");
        def.indexes.push(IndexDef {
            name: "ordered_body".into(),
            kind: IndexKind::Ordered {
                columns: vec!["body".into()],
            },
        });
        let another = row(HERE, 2, "another");
        let query = shape(&def, Shape::Count);
        let stable = self.batch(2, vec![put(&def, row(HERE, 1, "replacement"))]);
        Vector {
            name: "C4 answer guard observes changes to the complete count",
            features: &["typed.answer-guards"],
            setup: vec![self.batch(1, vec![define(&def), put(&def, row(HERE, 1, "old"))])],
            operation: vec![
                Check {
                    operation: Operation::AnswerGuard {
                        query: query.clone(),
                        intervening: stable,
                        check: self.batch(3, vec![]),
                    },
                    expected: Expected::Validated,
                },
                Check {
                    operation: Operation::AnswerGuard {
                        query,
                        intervening: self.batch(4, vec![put(&def, another)]),
                        check: self.batch(5, vec![]),
                    },
                    expected: Expected::Refused(Refusal::AssertFailed { guard: 0, competitor: None }),
                },
            ],
        }
    }

    fn named_global_changes(&self) -> Vector {
        const COMMITS: [Mark; 17] = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16", "17"];
        let (alpha, omega, ignored) = (b"named-feed-alpha", b"named-feed-omega", b"named-feed-ignored");
        let keys = BTreeSet::from([alpha.to_vec(), omega.to_vec()]);
        let set = |key: &[u8], digest| Mutation::SetGlobal { key: key.to_vec(), value_digest: [digest; 32] };
        let page = |resume, save, through, edits| Check {
            operation: Operation::GlobalChanges { keys: keys.clone(), resume, save },
            expected: Expected::GlobalChanges { through, edits },
        };
        let mut operation = vec![
            applied(self.batch(1, vec![set(alpha, 1)]), "opened"),
            page(None, "initial", "opened", vec![]),
        ];
        for (index, mark) in COMMITS.into_iter().enumerate() {
            let retry = index as u8 + 2;
            let mut edits = vec![set(alpha, retry)];
            if mark == "16" { edits.insert(0, set(omega, retry)); }
            operation.push(applied(self.batch(retry, edits), mark));
        }
        operation.push(applied(self.batch(19, vec![set(ignored, 19)]), "head"));
        let mut expected = COMMITS[..16].iter().map(|&mark| (alpha.to_vec(), mark)).collect::<Vec<_>>();
        expected.push((omega.to_vec(), "16"));
        operation.extend([
            page(Some("initial"), "first-page", "16", expected),
            page(Some("first-page"), "current", "head", vec![(alpha.to_vec(), "17")]),
            page(Some("current"), "caught-up", "head", vec![]),
        ]);
        Vector { name: "named global pages keep same-commit changes whole and resume exclusively", features: &["typed.named-global-changes"],
            setup: vec![], operation }
    }

    fn global_guard_ordinal(&self) -> Vector {
        let unchanged = b"conformance-global-unchanged";
        let changed = b"conformance-global-changed";
        let set = |key: &[u8], digest| Mutation::SetGlobal { key: key.to_vec(), value_digest: [digest; 32] };
        let generations = |at, changed_at| Check {
            operation: Operation::GlobalGenerations {
                at,
                records: [unchanged.as_slice(), b"conformance-global-absent", changed.as_slice()].into_iter()
                    .map(|name| GlobalRef::Named(name.to_vec())).collect(),
            },
            expected: Expected::GlobalGenerations(vec![Some("initial"), None, Some(changed_at)]),
        };
        let update = |retry, generation, expected| Check {
            operation: Operation::GlobalGuards {
                check: self.batch(retry, vec![set(changed, retry)]),
                generations: vec![
                    (GlobalRef::Named(unchanged.to_vec()), "initial"),
                    (GlobalRef::Named(changed.to_vec()), generation),
                ],
            },
            expected,
        };
        Vector {
            name: "Named global generations follow their retained cut and refusals name the changed guard",
            features: &["typed.global-generations-at-cut", "typed.global-guard-ordinal"],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![set(unchanged, 1), set(changed, 1)]), "initial"),
                applied(self.batch(2, vec![set(changed, 2)]), "advanced"),
                generations("initial", "initial"),
                generations("advanced", "advanced"),
                update(3, "initial", Expected::Refused(Refusal::GlobalChangedAt { guard: 1 })),
                update(4, "advanced", Expected::Applied { mark: "updated", adds: vec![] }),
            ],
        }
    }

    fn deadline_terms(&self) -> Vector {
        let def = self.def("deadline_terms");
        let relative = 60_000_000;
        let minimum = 70_000_000;
        let first = |role: &str| RowDeadlineAddress {
            key: Key { table: def.table.table_ref(), bytes: Bytes::from(row_key(HERE, &[1])) },
            role: role.to_owned(),
        };
        let terms = [
            (first("relative"), Edit::SetAtCommit { plus_micros: relative }, Instant::CommitTime { plus_micros: relative }, None),
            (first("earlier"), Edit::SetMinimum { at_micros: i64::MAX, plus_micros: minimum },
                Instant::CommitTime { plus_micros: minimum }, Some(DeadlineMinimumArm::CommitRelative)),
            (first("absolute"), Edit::SetMinimum { at_micros: 1, plus_micros: minimum },
                Instant::At(1), Some(DeadlineMinimumArm::Absolute)),
        ];
        let mut writes = vec![put(&def, row(HERE, 1, "with deadlines"))];
        let mut deadlines = Vec::new();
        for (index, (address, edit, when, minimum_arm)) in terms.into_iter().enumerate() {
            writes.push(Mutation::RowDeadline(RowDeadlineEdit { address: address.clone(), edit }));
            deadlines.push(ExpectedDeadline { mutation_ordinal: index as u32 + 1, address, when, minimum_arm });
        }
        let batch = self.batch(2, writes);
        Vector {
            name: "row deadlines settle against the assigned commit time and replay the selected minimum",
            features: &["typed.row-deadline-commit-time", "typed.row-deadline-minimum"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                submit(batch.clone(), Expected::Armed { mark: "armed", deadlines }),
                applied(self.batch(3, vec![put(&def, row(HERE, 2, "later"))]), "later"),
                submit(batch, Expected::Replay("armed")),
            ],
        }
    }

    fn generation_admission(&self) -> Vector {
        let def = self.def("generation_admission");
        let first = GenerationUnit { protection: [8; 32], generation: 4 };
        let second = GenerationUnit { protection: [9; 32], generation: 7 };
        let replacement = GenerationUnit { generation: 5, ..first };
        let insert = |id, generation: GenerationUnit| {
            let mut row = row(HERE, id, "two protected generations");
            row.units = [generation.to_unit(), second.to_unit()].into();
            put(&def, row)
        };
        let leased = |batch, units, expected| Check {
            operation: Operation::SubmitWithLease {
                batch, issued_at: "generation-publication",
                before: self.time(3_600), units,
            },
            expected,
        };
        let with_unit = |unit: GenerationUnit| {
            let mut query = shape(&def, Shape::Count);
            query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(unit.to_unit()) });
            query
        };
        let denied = |floor| Expected::Refused(Refusal::GenerationBelowFloor {
            mutation: 0, protection: second.protection, generation: second.generation, floor,
        });
        Vector {
            name: "generation publications cover exact units until the ordered purge raises their floor",
            features: &["typed.generation-units", "typed.generation-units-multi", "typed.generation-lease", "typed.generation-floor"],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![define(&def)]), "generation-publication"),
                leased(self.batch(2, vec![insert(1, first)]), vec![first], denied(GenerationFloor::Exhausted)),
                leased(self.batch(3, vec![insert(1, first)]), vec![first, GenerationUnit { generation: 8, ..second }], denied(GenerationFloor::AtLeast(8))),
                read(None, shape(&def, Shape::Count), Expected::Read(ReadAnswer::Count(0))),
                leased(self.batch(4, vec![insert(1, first)]), vec![first, second], Expected::Applied { mark: "licensed", adds: vec![] }),
                submit(self.batch(4, vec![insert(1, first)]), Expected::Replay("licensed")),
                read(Some("licensed"), with_unit(first), Expected::Read(ReadAnswer::Count(1))),
                read(Some("licensed"), with_unit(second), Expected::Read(ReadAnswer::Count(1))),
                applied(self.batch(5, vec![Mutation::Erase(EraseUnits {
                    units: [first.to_unit()].into(), permit: [1; 32], hold: None,
                    requested_at: None,
                })]), "purged"),
                leased(self.batch(6, vec![insert(2, first)]), vec![first, second], Expected::Refused(Refusal::GenerationBelowFloor {
                    mutation: 0, protection: first.protection, generation: 4, floor: GenerationFloor::AtLeast(5),
                })),
                leased(self.batch(7, vec![insert(2, replacement)]), vec![replacement, second], Expected::Applied {
                    mark: "replacement", adds: vec![],
                }),
                read(Some("licensed"), with_unit(first), Expected::Read(ReadAnswer::Count(0))),
                read(Some("replacement"), with_unit(replacement), Expected::Read(ReadAnswer::Count(1))),
                read(Some("replacement"), with_unit(second), Expected::Read(ReadAnswer::Count(1))),
            ],
        }
    }

    fn live_minimum_witness(&self) -> Vector {
        let mut def = self.def("live_minimum_witness");
        def.columns.push(column("score", ColumnType::Int64, true, None));
        def.indexes.push(IndexDef { name: "ordered_score".into(),
            kind: IndexKind::Ordered { columns: vec!["body".into(), "score".into()] } });
        let put_score = |id, body, score: Option<i64>| {
            let mut row = row(HERE, id, body);
            row.columns.insert("score".into(), Term::Value(score.map_or(Value::Null, Value::Int64)));
            put(&def, row)
        };
        let mut query = shape(&def, Shape::LiveMin { index: "ordered_score".into(), column: "score".into() });
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("selected".into()),
        });
        let minimum = |score| Expected::Read(ReadAnswer::Groups(vec![Group { key: vec![], measures: vec![Value::Int64(score)] }]));
        let witness = |save, score| Check {
            operation: Operation::WitnessedRead { query: query.clone(), save }, expected: minimum(score),
        };
        let guard = |retry, witness, expected| Check {
            operation: Operation::WitnessGuard { check: self.batch(retry, vec![]), witness }, expected,
        };
        let conflict = || Expected::Refused(Refusal::AssertFailed { guard: 0, competitor: None });
        Vector {
            name: "a live minimum witness checks tied contributors within the ordered prefix",
            features: &["typed.live-min-witness"],
            setup: vec![self.batch(1, vec![define(&def), put_score(1, "selected", Some(4)), put_score(2, "selected", None)])],
            operation: vec![
                witness("original", 4),
                applied(self.batch(2, vec![put_score(4, "outside", Some(0))]), "outside"),
                guard(3, "original", Expected::Validated),
                applied(self.batch(4, vec![put_score(5, "selected", Some(4))]), "tie"),
                guard(5, "original", conflict()),
                witness("tied", 4),
                applied(self.batch(6, vec![put_score(6, "selected", Some(2))]), "lower"),
                guard(7, "tied", conflict()),
                read(Some("lower"), query, minimum(2)),
            ],
        }
    }

    fn empty_range_witness(&self) -> Vector {
        let mut def = self.def("empty_range_witness");
        def.columns.push(column("hash", ColumnType::Binary, false, None));
        def.indexes.push(IndexDef { name: "by_hash".into(), kind: IndexKind::Ordered { columns: vec!["hash".into()] } });
        let insert = |id, hash| {
            let mut row = row(HERE, id, "item");
            row.columns.insert("hash".into(), Term::Value(Value::Binary(vec![hash])));
            put(&def, row)
        };
        let empty_range = |after, witness, first_occupied| Check {
            operation: Operation::EmptyRange {
                table: def.table.clone(), place: HERE.to_vec(), index: "by_hash", lower: vec![100], upper: vec![200], after, witness,
            },
            expected: Expected::FirstOccupied(first_occupied),
        };
        let guard = |retry, witness, expected| Check {
            operation: Operation::WitnessGuard { check: self.batch(retry, vec![]), witness }, expected,
        };
        Vector {
            name: "empty range witnesses keep transient occupancy at the inclusive lower edge",
            features: &["typed.empty-range-witness"],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![define(&def)]), "defined"),
                applied(self.batch(2, vec![insert(1, 200)]), "upper-edge"),
                empty_range("defined", Some("before"), None),
                guard(3, "before", Expected::Validated),
                applied(self.batch(4, vec![insert(2, 100)]), "occupied"),
                applied(self.batch(5, vec![Mutation::Delete {
                    table: def.table.clone(), place: HERE.to_vec(), id: vec![2], units: Default::default(),
                }]), "deleted"),
                empty_range("defined", None, Some("occupied")),
                guard(6, "before", Expected::Refused(Refusal::AssertFailed { guard: 0, competitor: None })),
                empty_range("occupied", Some("after"), None),
                guard(7, "after", Expected::Validated),
            ],
        }
    }

    fn first_expiry(&self) -> Vector {
        let mut def = self.def("first_expiry");
        def.expires = true;
        let expiring = |seconds: i64| {
            let mut row = row(HERE, 1, "item");
            row.expires = Some(Instant::At(self.time(seconds).0));
            put(&def, row)
        };
        let first = |at, through: Option<i64>, expected| read(
            Some(at),
            shape(&def, Shape::FirstExpiry { after: self.time(0).0, through: through.map(|seconds| self.time(seconds).0) }),
            Expected::Read(ReadAnswer::FirstExpiry(expected)),
        );
        let at = |seconds| FirstExpiry::At(self.time(seconds).0);
        Vector {
            name: "a first expiry follows the row stored at its cut past a superseded deadline",
            features: &["typed.first-expiry"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![expiring(600)]), "granted"),
                applied(self.batch(3, vec![expiring(1200)]), "renewed"),
                applied(self.batch(4, vec![Mutation::Delete {
                    table: def.table.clone(), place: HERE.to_vec(), id: vec![1], units: Default::default(),
                }]), "deleted"),
                first("granted", None, at(600)),
                first("granted", Some(599), FirstExpiry::Absent),
                first("renewed", None, at(1200)),
                first("renewed", Some(600), FirstExpiry::Absent),
                first("deleted", None, FirstExpiry::Absent),
            ],
        }
    }

    fn complete_summary_witnesses(&self) -> Vector {
        let mut def = self.def("complete_summary_witnesses");
        def.indexes.push(IndexDef {
            name: "ordered_body".into(),
            kind: IndexKind::Ordered { columns: vec!["body".into()] },
        });
        let count_query = shape(&def, Shape::CompleteCount);
        let groups = shape(&def, Shape::CompleteGroups {
            group_by: vec!["body".into()],
            measures: vec![Measure::Count],
        });
        Vector {
            name: "Complete count and group witnesses hold their own admitted summaries",
            features: &["typed.complete-count-witness", "typed.complete-group-witness", "typed.held-answer"],
            setup: vec![self.batch(1, vec![define(&def), put(&def, row(HERE, 1, "old"))])],
            operation: vec![
                read(None, count_query.clone(), Expected::Read(ReadAnswer::Count(1))),
                Check {
                    operation: Operation::AnswerGuard {
                        query: count_query,
                        intervening: self.batch(2, vec![put(&def, row(HERE, 1, "changed"))]),
                        check: self.batch(3, vec![]),
                    },
                    expected: Expected::Validated,
                },
                read(None, groups.clone(), Expected::Read(ReadAnswer::Groups(vec![Group {
                    key: vec![Value::Utf8("changed".into())],
                    measures: vec![Value::Int64(1)],
                }]))),
                Check {
                    operation: Operation::AnswerGuard {
                        query: groups,
                        intervening: self.batch(4, vec![put(&def, row(HERE, 1, "another group"))]),
                        check: self.batch(5, vec![]),
                    },
                    expected: Expected::Refused(Refusal::AssertFailed { guard: 0, competitor: None }),
                },
            ],
        }
    }

    fn summary_contributor_witnesses(&self) -> Vector {
        let mut def = self.def("summary_contributor_witnesses");
        def.indexes.push(IndexDef {
            name: "ordered_body".into(),
            kind: IndexKind::Ordered { columns: vec!["body".into()] },
        });
        let count = shape(&def, Shape::CompleteCount);
        let groups = shape(&def, Shape::CompleteGroups {
            group_by: vec!["body".into()], measures: vec![Measure::Count],
        });
        let expected_count = || Expected::Read(ReadAnswer::Count(1));
        let expected_groups = || Expected::Read(ReadAnswer::Groups(vec![Group {
            key: vec![Value::Utf8("same".into())], measures: vec![Value::Int64(1)],
        }]));
        let guard = |retry, witness, expected| Check {
            operation: Operation::WitnessGuard { check: self.batch(retry, vec![]), witness }, expected,
        };
        let conflict = || Expected::Refused(Refusal::AssertFailed { guard: 0, competitor: None });
        Vector {
            name: "count and group witnesses detect a contributor replaced with the same values",
            features: &["typed.count-contributor-witness", "typed.aggregate-contributor-witness"],
            setup: vec![self.batch(1, vec![define(&def), put(&def, row(HERE, 1, "same"))])],
            operation: vec![
                Check { operation: Operation::WitnessedRead { query: count.clone(), save: "count" }, expected: expected_count() },
                Check { operation: Operation::WitnessedRead { query: groups.clone(), save: "groups" }, expected: expected_groups() },
                applied(self.batch(2, vec![put(&def, row(THERE, 2, "same"))]), "outside"),
                guard(3, "count", Expected::Validated),
                guard(4, "groups", Expected::Validated),
                applied(self.batch(5, vec![
                    Mutation::Delete { table: def.table.clone(), place: HERE.to_vec(), id: vec![1], units: Default::default() },
                    put(&def, row(HERE, 3, "same")),
                ]), "replaced"),
                read(Some("replaced"), count, expected_count()),
                read(Some("replaced"), groups, expected_groups()),
                guard(6, "count", conflict()),
                guard(7, "groups", conflict()),
            ],
        }
    }

    fn count_contributor_redemption(&self) -> Vector {
        let mut def = self.def("count_contributor_redemption");
        def.columns.push(column("unprojected", ColumnType::Utf8, true, None));
        def.indexes.push(IndexDef {
            name: "ordered_body".into(),
            kind: IndexKind::Ordered { columns: vec!["body".into()] },
        });
        let query = shape(&def, Shape::CompleteCount);
        let mut second = row(HERE, 2, "second");
        second.columns.insert("unprojected".into(), Term::Value(Value::Utf8("omit".into())));
        Vector {
            name: "a count at a retained cut redeems its contributor with the requested projection",
            features: &[rtdb_typed::count_contributors::FEATURE],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![define(&def), put(&def, row(HERE, 1, "first")), put(&def, second)]), "observed"),
                applied(self.batch(2, vec![put(&def, row(HERE, 2, "new value"))]), "newer"),
                Check {
                    operation: Operation::CountContributors {
                        query, at: "observed", columns: BTreeSet::from(["body".into()]),
                        after: Some(rtdb_typed::count_contributors::Position {
                            key: rtdb_value::place::row_key(HERE, &[1]), valid_from: ValidTime::ALWAYS.from, delivered: 1,
                        }),
                    },
                    expected: Expected::CountContributors { count: 2, rows: vec![Row {
                        id: vec![2], place: HERE.to_vec(), valid: ValidTime::ALWAYS, expires: None,
                        units: BTreeSet::from([table_unit(&def.table.name)]),
                        columns: BTreeMap::from([("body".into(), Value::Utf8("second".into()))]),
                    }] },
                },
            ],
        }
    }

    fn total_frames(&self) -> Vec<Vector> {
        let make = |name, table, on_expire, moving: bool| {
            let mut def = self.def(table);
            def.indexes.push(total_index(on_expire));
            def.valid_mode = (moving).into();
            def.expires = !moving;
            let boundary = self.time(120);
            let mut row = row(HERE, 1, "event");
            if moving {
                row.valid_from = Some(Instant::At(self.time(0).0));
                row.valid_to = Some(Instant::At(boundary.0));
            } else {
                row.expires = Some(Instant::At(boundary.0));
            }
            let frame = |live_at| {
                let mut query = total(
                    &def,
                    Some(TotalFrame {
                        live_at,
                        moving_valid_time: moving,
                    }),
                );
                if moving {
                    query.predicate.valid = ValidSelect::At(live_at.0);
                }
                query
            };
            let mut operation = vec![
                applied(self.batch(2, vec![put(&def, row)]), "fixed_cut"),
                read(
                    Some("fixed_cut"),
                    frame(Timestamp(boundary.0 - 1)),
                    count(1),
                ),
                read(
                    Some("fixed_cut"),
                    frame(boundary),
                    count(u64::from(on_expire == OnExpire::Fold)),
                ),
                read(
                    Some("fixed_cut"),
                    frame(Timestamp(boundary.0 + 1)),
                    count(u64::from(on_expire == OnExpire::Fold)),
                ),
            ];
            if moving {
                let mut missing_instant = frame(Timestamp(boundary.0 - 1));
                missing_instant.predicate.valid = ValidSelect::All;
                operation.push(read(
                    Some("fixed_cut"),
                    missing_instant,
                    Expected::Read(ReadAnswer::InvalidQuery),
                ));
            }
            Vector {
                name,
                features: if on_expire == OnExpire::Fold {
                    &[FRAME, "typed.on-expire-fold"]
                } else {
                    &[FRAME]
                },
                setup: vec![self.batch(1, vec![define(&def)])],
                operation,
            }
        };
        vec![
            make(
                "C5 live_at excludes expiry at a fixed system cut",
                "total_live",
                OnExpire::Drop,
                false,
            ),
            make(
                "C5 moving valid time crosses the exclusive end at a fixed system cut",
                "total_moving",
                OnExpire::Drop,
                true,
            ),
            make(
                "C5 fold preserves the total beyond expiry",
                "total_fold",
                OnExpire::Fold,
                false,
            ),
        ]
    }

    fn refusals(&self) -> Vec<Vector> {
        let def = self.def("refusals");
        let missing = self.def("missing");
        let mut changed = def.clone();
        changed.columns[0].ty = ColumnType::Int64;
        let mut counter = self.def("refusal_counter");
        counter.expires = true;
        counter.columns = vec![column("n", ColumnType::Int64, false, None)];
        let mut expired = row(HERE, 1, "");
        expired.columns = [("n".into(), Term::Value(Value::Int64(1)))].into();
        expired.expires = Some(Instant::CommitTime { plus_micros: 0 });
        let mut future_guard = self.batch(10, vec![]);
        future_guard.guards.push(Guard::Unchanged {
            predicate: predicate(&def, HERE),
            since: u64::MAX,
        });
        let mut invalid_witness = self.batch(11, vec![]);
        invalid_witness.guards.push(Guard::Answer {
            sealed: vec![0; 32], recipe: vec![0; 32],
        });
        let mut late = self.batch(12, vec![put(&def, row(HERE, 2, "late"))]);
        late.within = Some(HistoryWindow::Before(self.time(-60)));

        vec![Vector {
            name: "C6 engine refusals preserve the cause, ordinal and table",
            features: &[],
            setup: vec![self.batch(
                1,
                vec![
                    define(&def),
                    define(&counter),
                    put(&def, row(HERE, 1, "before")),
                ],
            )],
            operation: vec![
                submit(
                    self.batch(
                        2,
                        vec![Mutation::Delete {
                            table: missing.table.clone(),
                            place: HERE.to_vec(),
                            id: vec![1], units: Default::default(),
                        }],
                    ),
                    Expected::Refused(Refusal::UnknownTable {
                        table: missing.table.clone(),
                    }),
                ),
                submit(
                    self.batch(3, vec![define(&changed)]),
                    Expected::Refused(Refusal::IncompatibleDefinition {
                        mutation: 0,
                        table: def.table.clone(),
                    }),
                ),
                submit(
                    self.batch(
                        4,
                        vec![Mutation::Add(add(&def, HERE, "body", 1, Overflow::Refuse))],
                    ),
                    Expected::Refused(Refusal::CounterType { mutation: 0 }),
                ),
                submit(
                    self.batch(
                        5,
                        vec![Mutation::Add(add(
                            &counter,
                            HERE,
                            "n",
                            11,
                            Overflow::Refuse,
                        ))],
                    ),
                    Expected::Refused(Refusal::CounterBound { mutation: 0 }),
                ),
                submit(
                    self.batch(6, vec![put(&counter, expired)]),
                    Expected::Refused(Refusal::Expired { mutation: 0 }),
                ),
                submit(
                    self.batch(7, vec![deadline(&def, HERE, 2, "run", self.time(90))]),
                    Expected::Refused(Refusal::RowAbsent { mutation: 0 }),
                ),
                applied(
                    self.batch(8, vec![put(&def, row(HERE, 1, "changed"))]),
                    "changed",
                ),
                submit(
                    self.batch(8, vec![put(&def, row(HERE, 1, "different"))]),
                    Expected::Refused(Refusal::KeyConflict),
                ),
                applied(
                    self.batch(
                        9,
                        vec![Mutation::Erase(EraseUnits {
                            units: [table_unit(&def.table.name)].into(),
                            permit: [1; 32],
                            hold: None,
                            requested_at: None,
                        })],
                    ),
                    "erased",
                ),
                submit(
                    future_guard,
                    Expected::FutureBasis {
                        guard: 0,
                        at_least: "erased",
                    },
                ),
                submit(
                    invalid_witness,
                    Expected::Refused(Refusal::InvalidReadWitness { guard: 0, answer_floor: None }),
                ),
                submit(
                    late,
                    Expected::Refused(Refusal::OutsideWindow(WindowSide::Late)),
                ),
                submit(
                    self.batch(13, vec![put(&def, row(HERE, 1, "erased"))]),
                    Expected::Refused(Refusal::Erased {
                        mutation: 0,
                        unit: table_unit(&def.table.name),
                    }),
                ),
            ],
        }]
    }

    fn operand_kinds(&self) -> Vector {
        let mut def = self.def("operand_kinds");
        def.columns.extend([
            column("n", ColumnType::Int64, true, None),
            column("tags", ColumnType::List(Box::new(ColumnType::Utf8)), true, None),
            column("vec", ColumnType::Vector { dims: 2 }, true, None),
            column("shape", ColumnType::Geometry, true, None),
        ]);
        let field = |name: &str| Column::Field(name.into());
        // A point at (0, 0) in little-endian WKB, and the same point with a longitude of -0.
        let origin = |sign: u8| Value::Geometry([&[1, 1, 0, 0, 0][..], &[0, 0, 0, 0, 0, 0, 0, sign], &[0; 8]].concat());
        let vector = |length| Value::Vector(vec![F32(1.0); length]);
        let written = |id: u8| {
            let mut row = row(HERE, id, "kept");
            row.columns.insert("n".into(), Term::Value(Value::Int64(i64::from(id))));
            row.columns.insert("tags".into(), Term::Value(Value::List(vec![Value::Utf8("a".into())])));
            row.columns.insert("vec".into(), Term::Value(vector(2)));
            row.columns.insert("shape".into(), Term::Value(origin(0)));
            put(&def, row)
        };
        let selected = |filter: Filter| Query {
            predicate: Predicate { filter: Some(filter), ..predicate(&def, HERE) },
            ..shape(&def, Shape::Count)
        };
        let guarded = |retry, ops, filter: Filter| Batch {
            guards: vec![Guard::Absent { predicate: selected(filter).predicate }],
            ..self.batch(retry, ops)
        };
        let compare = |column: Column, op, value| Filter::Compare { column, op, value };
        let exact = |unscaled| Value::Decimal { scale: 1, unscaled };
        let half = || Value::Float64(rtdb_typed::model::F64(0.5));
        let bytes = |id: u8| Value::Binary(vec![id]);
        let tags = || Value::List(vec![Value::Utf8("a".into())]);
        let mut refused: Vec<Filter> = [Compare::Eq, Compare::Ne, Compare::Lt, Compare::Le, Compare::Gt, Compare::Ge]
            .into_iter().map(|op| compare(field("n"), op, half())).collect();
        refused.extend([
            compare(field("n"), Compare::Lt, Value::Utf8("z".into())),
            compare(Column::Id, Compare::Eq, bytes(1)),
            Filter::In { column: Column::Id, values: vec![Value::Id(vec![1]), bytes(1)] },
            Filter::Contains { column: field("tags"), value: Value::Int64(1) },
            Filter::Contains { column: Column::Units, value: Value::Id(vec![1]) },
            Filter::Contains { column: field("n"), value: Value::Int64(1) },
            Filter::Prefix { column: Column::Id, prefix: Value::Id(vec![1]) },
            Filter::Prefix { column: field("n"), prefix: Value::Int64(1) },
            Filter::Not(Box::new(Filter::Prefix { column: field("body"), prefix: bytes(1) })),
            Filter::Not(Box::new(compare(field("n"), Compare::Eq, half()))),
            compare(field("tags"), Compare::Eq, Value::List(vec![Value::Utf8("a".into()), Value::Null])),
            compare(field("tags"), Compare::Lt, tags()),
            compare(field("tags"), Compare::Ge, Value::Null),
            compare(Column::Units, Compare::Gt, Value::List(vec![])),
            compare(field("vec"), Compare::Eq, vector(3)),
            compare(field("vec"), Compare::Ne, vector(1)),
            Filter::In { column: field("vec"), values: vec![vector(2), vector(3)] },
            compare(field("shape"), Compare::Eq, origin(0x80)),
        ]);
        let admitted = [
            (Filter::Prefix { column: Column::Id, prefix: bytes(1) }, 1),
            (Filter::Prefix { column: field("body"), prefix: Value::Utf8("ke".into()) }, 2),
            (Filter::Contains { column: Column::Units, value: Value::Binary(table_unit(&def.table.name)) }, 2),
            (Filter::Contains { column: field("tags"), value: Value::Utf8("a".into()) }, 2),
            (compare(field("n"), Compare::Lt, exact(15)), 1),
            (Filter::In { column: field("n"), values: vec![exact(20), Value::Null] }, 1),
            (compare(field("n"), Compare::Ne, Value::Null), 0),
            (compare(field("tags"), Compare::Eq, tags()), 2),
            (compare(field("tags"), Compare::Ne, tags()), 0),
            (compare(field("vec"), Compare::Eq, vector(2)), 2),
            (compare(field("shape"), Compare::Eq, origin(0)), 2),
        ];
        let mut operation: Vec<Check> = refused.into_iter()
            .map(|filter| read(Some("written"), selected(filter), Expected::Read(ReadAnswer::InvalidQuery))).collect();
        operation.extend(admitted.into_iter()
            .map(|(filter, count)| read(Some("written"), selected(filter), Expected::Read(ReadAnswer::Count(count)))));
        operation.extend([
            submit(guarded(5, vec![written(3)], compare(field("tags"), Compare::Lt, tags())), Expected::Refused(Refusal::InvalidPredicate {
                detail: "Guard 0: Column tags is List, and a range test needs a column with an order".into(),
            })),
            submit(guarded(6, vec![written(3)], compare(field("vec"), Compare::Eq, vector(3))), Expected::Refused(Refusal::InvalidPredicate {
                detail: "Guard 0: The operand for column vec must be a vector of 2 components, and it has 3".into(),
            })),
            submit(guarded(7, vec![written(3)], Filter::IsNull(Column::Id)), Expected::Refused(Refusal::InvalidPredicate {
                detail: "Guard 0: No row has a null in column _id, so no row meets the condition".into(),
            })),
            submit(guarded(3, vec![written(3)], compare(field("n"), Compare::Lt, half())), Expected::Refused(Refusal::InvalidPredicate {
                detail: "Guard 0: The operand for column n must be Int64, and it is Float64".into(),
            })),
            applied(guarded(4, vec![written(3)], compare(field("n"), Compare::Eq, exact(30))), "guarded"),
            applied(guarded(8, vec![written(3)], Filter::And(vec![
                Filter::IsNull(Column::Id), Filter::Not(Box::new(Filter::IsNull(Column::Id))),
            ])), "nothing"),
            read(Some("guarded"), shape(&def, Shape::Count), Expected::Read(ReadAnswer::Count(3))),
        ]);
        operation.insert(0, applied(self.batch(2, vec![written(1), written(2)]), "written"));
        Vector {
            name: "a filter compares a column with operands of its own kind alone",
            features: &[],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation,
        }
    }

    fn position_kinds(&self) -> Vector {
        let mut def = self.def("position_kinds");
        def.columns.push(column("n", ColumnType::Int64, true, None));
        def.indexes.push(IndexDef { name: "by_n".into(), kind: IndexKind::Ordered { columns: vec!["n".into()] } });
        let written = |id: u8| {
            let mut row = row(HERE, id, "kept");
            row.columns.insert("n".into(), Term::Value(Value::Int64(i64::from(id))));
            put(&def, row)
        };
        let by = |column, descending| vec![OrderKey { column, descending }];
        let n = || by(Column::Field("n".into()), false);
        let page = |order: Vec<OrderKey>, after: Vec<Value>| shape(&def, Shape::Rows {
            project: Projection::All, order, limit: 32, after: Some(Keyset(after)),
        });
        let beyond = |values: Vec<Value>| Predicate {
            filter: Some(Filter::Keyset { order: n(), key: Keyset(values), side: KeysetSide::After }), ..predicate(&def, HERE)
        };
        let counted = |values: Vec<Value>| Query { predicate: beyond(values), ..shape(&def, Shape::Count) };
        let shown = |id: u8| cells(HERE, id, [("body", Value::Utf8("kept".into())), ("n", Value::Int64(i64::from(id)))]);
        let (key, id) = (|id: u8| Value::Binary(row_key(HERE, &[id])), |id: u8| Value::Id(vec![id]));
        let refused = || Expected::Read(ReadAnswer::InvalidQuery);
        let mut two_places = page(vec![], vec![key(2)]);
        two_places.predicate.places.insert(THERE.to_vec());
        let guarded = |retry, values| Batch {
            guards: vec![Guard::Absent { predicate: beyond(values) }], ..self.batch(retry, vec![written(4)])
        };
        let at = || Some("written");
        Vector {
            name: "a page resumes after a row key in storage order, and after values of its order's own kinds elsewhere",
            features: &[],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![written(1), written(2), written(3)]), "written"),
                read(at(), page(vec![], vec![key(2)]), shown(3)),
                read(at(), page(by(Column::Id, true), vec![key(2)]), shown(1)),
                read(at(), page(n(), vec![Value::Int64(2), id(2)]), shown(3)),
                read(at(), counted(vec![Value::Null, id(9)]), Expected::Read(ReadAnswer::Count(3))),
                read(at(), counted(vec![Value::Decimal { scale: 1, unscaled: 15 }, id(9)]), Expected::Read(ReadAnswer::Count(2))),
                read(at(), page(n(), vec![key(2), id(2)]), refused()),
                read(at(), page(n(), vec![Value::Int64(2), Value::Binary(vec![2])]), refused()),
                read(at(), page(vec![], vec![Value::Binary(vec![2])]), refused()),
                read(at(), two_places, refused()),
                read(at(), counted(vec![key(2), id(2)]), refused()),
                submit(guarded(3, vec![key(2), id(2)]), Expected::Refused(Refusal::InvalidPredicate {
                    detail: "Guard 0: The operand for column n must be Int64, and it is Binary".into(),
                })),
                applied(guarded(4, vec![Value::Int64(3), id(3)]), "guarded"),
            ],
        }
    }

    fn named_places(&self) -> Vector {
        let def = self.def("named_places");
        let most = rtdb_typed::model::MAX_KEY_BYTES;
        let at = |place: Vec<u8>| Predicate { places: [place].into(), ..predicate(&def, HERE) };
        let of = |family: Vec<u8>| Predicate { places: BTreeSet::new(), families: [family].into(), ..predicate(&def, HERE) };
        let counted = |predicate: &Predicate, expected| read(
            Some("written"), Query { predicate: predicate.clone(), ..shape(&def, Shape::Count) }, Expected::Read(expected),
        );
        let guarded = |retry, predicate: Predicate| Batch {
            guards: vec![Guard::Absent { predicate }], ..self.batch(retry, vec![put(&def, row(HERE, 2, "kept"))])
        };
        let mut operation = vec![applied(self.batch(2, vec![put(&def, row(HERE, 1, "kept"))]), "written")];
        for (retry, unnamed) in (3..).zip([at(vec![]), at(vec![1; most + 1]), of(HERE.to_vec()), of(vec![1; most + 1])]) {
            operation.push(counted(&unnamed, ReadAnswer::InvalidQuery));
            operation.push(submit(guarded(retry, unnamed), Expected::Refused(Refusal::InvalidMutation { mutation: 0 })));
        }
        operation.extend([(at(HERE.to_vec()), 1), (of(b"tenant".to_vec()), 1), (at(vec![1; most]), 0), (of(vec![]), 0)]
            .map(|(named, count)| counted(&named, ReadAnswer::Count(count))));
        let id = |value| Predicate { filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value }), ..predicate(&def, HERE) };
        let unnamed = id(Value::Id(vec![]));
        operation.push(counted(&unnamed, ReadAnswer::Count(0)));
        operation.push(submit(guarded(8, unnamed), Expected::Refused(Refusal::InvalidPredicate {
            detail: "Guard 0: No row has the key that the test over column _id names, as it is empty or longer than 1024 bytes".into(),
        })));
        operation.push(applied(guarded(9, at(vec![1; most])), "guarded"));
        operation.push(applied(guarded(10, id(Value::Null)), "null"));
        Vector {
            name: "a selection names places and families that a row can have",
            features: &[],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation,
        }
    }

    fn visibility_declarations(&self) -> Vector {
        let table = |name| {
            let mut def = self.def(name);
            def.columns[0].nullable = true;
            def.columns.extend([
                column("label", ColumnType::Binary, true, None),
                column("n", ColumnType::Int64, true, None),
            ]);
            def
        };
        let (def, open) = (table("visibility"), table("visibility_open"));
        let governed = |def: &TableDef, column: &str| Mutation::DefineGoverned {
            def: def.clone(),
            visibility: Visibility { column: column.into() },
        };
        let written = |id, label: Option<Value>| {
            let mut row = row(HERE, id, "kept");
            row.columns.insert("n".into(), Term::Value(Value::Int64(1)));
            if let Some(label) = label {
                row.columns.insert("label".into(), Term::Value(label));
            }
            put(&def, row)
        };
        let team = || Value::Binary(b"team".to_vec());
        let labelled = |id| written(id, Some(team()));
        let drop = |def: &TableDef| Mutation::DropTable { table: def.table.clone(), permit: [1; 32] };
        let place = rtdb_typed::model::PLACE;
        let incompatible = |mutation, def: &TableDef| {
            Expected::Refused(Refusal::IncompatibleDefinition { mutation, table: def.table.clone() })
        };
        let invalid = |mutation| Expected::Refused(Refusal::InvalidMutation { mutation });
        Vector {
            name: "a visibility is declared before the first row, outlives a drop, and gives every row a label",
            features: &[],
            setup: vec![self.batch(
                1,
                vec![
                    governed(&def, "label"),
                    labelled(2),
                    define(&open),
                    put(&open, row(HERE, 1, "open")),
                ],
            )],
            operation: vec![
                applied(self.batch(2, vec![governed(&def, "label"), labelled(3)]), "repeated"),
                submit(self.batch(3, vec![labelled(4), governed(&def, place)]), incompatible(1, &def)),
                submit(self.batch(4, vec![labelled(4), written(5, None)]), invalid(1)),
                submit(self.batch(5, vec![written(4, Some(Value::Null))]), invalid(0)),
                submit(self.batch(6, vec![written(4, Some(Value::Binary(vec![])))]), invalid(0)),
                submit(
                    self.batch(7, vec![Mutation::Add(add(&def, HERE, "n", 1, Overflow::Refuse))]),
                    invalid(0),
                ),
                submit(
                    self.batch(8, vec![put(&open, row(HERE, 2, "open")), governed(&open, "label")]),
                    incompatible(1, &open),
                ),
                applied(
                    self.batch(
                        9,
                        vec![Mutation::Delete {
                            table: open.table.clone(),
                            place: HERE.to_vec(),
                            id: vec![1],
                            units: Default::default(),
                        }],
                    ),
                    "deleted",
                ),
                submit(self.batch(10, vec![governed(&open, "label")]), incompatible(0, &open)),
                submit(
                    self.batch(11, vec![put(&open, row(HERE, 2, "open")), drop(&open)]),
                    invalid(1),
                ),
                applied(self.batch(12, vec![drop(&open)]), "dropped"),
                applied(self.batch(13, vec![governed(&open, "label")]), "declared"),
                applied(self.batch(14, vec![drop(&def)]), "gone"),
                submit(self.batch(15, vec![governed(&def, place)]), incompatible(0, &def)),
                applied(self.batch(16, vec![define(&def), labelled(4)]), "again"),
                submit(self.batch(17, vec![written(5, None)]), invalid(0)),
                applied(
                    self.batch(
                        18,
                        vec![Mutation::Delta(FieldDelta {
                            table: def.table.clone(),
                            place: HERE.to_vec(),
                            id: vec![4],
                            column: "n".into(),
                            delta: 1,
                            min_bound: None,
                            max_bound: None,
                        })],
                    ),
                    "edited",
                ),
                read(
                    Some("edited"),
                    rows(&def),
                    cells(HERE, 4, [
                        ("body", Value::Utf8("kept".into())),
                        ("label", team()),
                        ("n", Value::Int64(2)),
                    ]),
                ),
            ],
        }
    }

    fn placement_declarations(&self) -> Vector {
        let home = self.def("placement_home");
        let placed = TableDef { place_by: Some(PlaceBy::place()), ..self.def("placement_keyed") };
        let moved = [
            TableDef { place_by: Some(PlaceBy::place()), ..home.clone() },
            TableDef { place_by: None, ..placed.clone() },
        ];
        let drop = |def: &TableDef| Mutation::DropTable { table: def.table.clone(), permit: [1; 32] };
        let incompatible = |mutation, def: &TableDef| {
            Expected::Refused(Refusal::IncompatibleDefinition { mutation, table: def.table.clone() })
        };
        Vector {
            name: "a table name keeps its placement across a drop",
            features: &[],
            setup: vec![self.batch(1, vec![define(&home), define(&placed)])],
            operation: vec![
                submit(self.batch(2, vec![drop(&home), define(&moved[0])]), incompatible(1, &home)),
                submit(self.batch(3, vec![drop(&placed), define(&moved[1])]), incompatible(1, &placed)),
                applied(self.batch(4, vec![drop(&home), drop(&placed)]), "dropped"),
                submit(self.batch(5, vec![define(&moved[0])]), incompatible(0, &home)),
                submit(self.batch(6, vec![define(&moved[1])]), incompatible(0, &placed)),
                applied(self.batch(7, vec![
                    define(&home), define(&placed), put(&home, row(HERE, 1, "home")), put(&placed, row(HERE, 1, "keyed")),
                ]), "again"),
                read(Some("again"), rows(&home), cells(HERE, 1, [("body", Value::Utf8("home".into()))])),
                read(Some("again"), rows(&placed), cells(HERE, 1, [("body", Value::Utf8("keyed".into()))])),
            ],
        }
    }

    fn retraction(&self) -> Vector {
        let def = TableDef { valid_mode: ValidMode::Period, ..self.def("retraction") };
        let plain = self.def("retraction_plain");
        let retract = |def: &TableDef, id, from, to| Mutation::Retract {
            table: def.table.clone(), place: HERE.to_vec(), id: vec![id],
            from: Some(Instant::At(from)), to: Some(Instant::At(to)), units: BTreeSet::new(),
        };
        let written = PutRow { valid_from: Some(Instant::At(10)), valid_to: Some(Instant::At(40)), ..row(HERE, 1, "held") };
        let during = |from, to| {
            let mut query = rows(&def);
            query.predicate.valid = ValidSelect::Overlaps(ValidTime { from, to: Some(to) });
            query
        };
        let held = || cells(HERE, 1, [("body", Value::Utf8("held".into()))]);
        let none = || Expected::Rows { cells: vec![] };
        let invalid = || Expected::Refused(Refusal::InvalidMutation { mutation: 0 });
        Vector {
            name: "a retraction ends one interval of a row",
            features: &[],
            setup: vec![self.batch(1, vec![define(&def), define(&plain)])],
            operation: vec![
                applied(self.batch(2, vec![put(&def, written)]), "written"),
                submit(self.batch(3, vec![retract(&def, 1, 20, 20)]), invalid()),
                submit(self.batch(4, vec![retract(&plain, 1, 20, 30)]), invalid()),
                submit(self.batch(5, vec![retract(&def, 2, 20, 30)]), Expected::Validated),
                submit(self.batch(6, vec![retract(&def, 1, 50, 60)]), Expected::Validated),
                applied(self.batch(7, vec![retract(&def, 1, 20, 30)]), "retracted"),
                read(Some("written"), during(20, 30), held()),
                read(Some("retracted"), during(10, 20), held()),
                read(Some("retracted"), during(20, 30), none()),
                read(Some("retracted"), during(30, 40), held()),
                read(Some("retracted"), during(40, 50), none()),
            ],
        }
    }

    fn uniqueness(&self) -> Vector {
        let mut def = self.def("uniqueness");
        def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
        let tuple = |body: &str| UniqueCondition {
            table: def.table.clone(), index: "by_body".into(), place: HERE.to_vec(), values: vec![Value::Utf8(body.into())],
        };
        let write = |id, body| put(&def, row(HERE, id, body));
        let invalid = || Expected::Refused(Refusal::InvalidMutation { mutation: 0 });
        let either = |retry, condition, id, body, fallback| Batch {
            alternative: Some(Alternative { condition, on_false: vec![write(fallback, "kept")] }),
            ..self.batch(retry, vec![write(id, body)])
        };
        let arm = |mark, branch| Expected::SelectedArm { mark, branch, fit_denials: vec![] };
        let taken = either(7, Condition::RequireUnique(tuple("fox")), 3, "fox", 5);
        let either_taken = Condition::RequireUniqueAll(UniqueGroup::new(vec![tuple("owl"), tuple("fox")]).unwrap());
        let at = |id, body: &str| (HERE.to_vec(), vec![id], BTreeMap::from([("body".into(), Value::Utf8(body.into()))]));
        Vector {
            name: "uniqueness judges the live holders of one place after the writes of the arm",
            features: &[],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![
                    Mutation::RequireUnique(tuple("fox")), write(1, "fox"), put(&def, row(THERE, 9, "fox")),
                ]), "one"),
                submit(self.batch(3, vec![Mutation::RequireUnique(tuple("fox")), write(2, "fox")]),
                    Expected::Refused(Refusal::Duplicate {
                        table: def.table.clone(), index: "by_body".into(), mutation: Some(0),
                    })),
                applied(self.batch(4, vec![
                    write(2, "fox"), Mutation::RequireUnique(tuple("fox")),
                    Mutation::Delete { table: def.table.clone(), place: HERE.to_vec(), id: vec![1], units: Default::default() },
                ]), "swapped"),
                submit(self.batch(5, vec![Mutation::RequireUnique(UniqueCondition { index: "absent".into(), ..tuple("fox") })]), invalid()),
                submit(self.batch(6, vec![Mutation::RequireUnique(UniqueCondition { values: vec![Value::Int64(1)], ..tuple("fox") })]), invalid()),
                submit(taken.clone(), arm("taken", Branch::Alternative)),
                submit(either(8, either_taken, 3, "fox", 6), arm("group", Branch::Alternative)),
                submit(either(9, Condition::RequireUnique(tuple("owl")), 4, "owl", 7), arm("free", Branch::Primary)),
                submit(taken, Expected::Replay("taken")),
                read(Some("free"), rows(&def), Expected::Rows { cells: vec![at(2, "fox"), at(4, "owl"), at(5, "kept"), at(6, "kept")] }),
            ],
        }
    }

    fn instant_series(&self) -> Vector {
        use instant::{Edit, Op, Sample};

        let mut def = self.def("instant_series");
        def.valid_mode = ValidMode::Instant;
        def.columns = ["value", "label"].map(|name| column(name, ColumnType::Binary, false, None)).into();
        let plain = self.def("instant_series_plain");
        let edit = |def: &TableDef, op| Mutation::InstantSeries(Edit {
            table: def.table.clone(), place: HERE.to_vec(), series_id: vec![7], key_payload: vec![7], label: vec![1], op,
        });
        let sample = |at_micros, value, expires_micros| Op::Put(Sample {
            at_micros, value: vec![value], label: vec![1], units: BTreeSet::new(),
            accepted_micros: None, expires_after_micros: None, expires_micros,
        });
        let write = |at_micros, value| edit(&def, sample(at_micros, value, None));
        let invalid = || Expected::Refused(Refusal::InvalidMutation { mutation: 0 });
        let missing = self.def("instant_series_missing");
        let samples = |mark, expected: &[(i64, u8)]| read(
            Some(mark),
            shape(&def, Shape::InstantSeries { ids: [vec![7]].into(), prefix: None, limit: 10, after: None }),
            Expected::Samples(expected.iter().map(|(at, value)| (*at, vec![*value])).collect()),
        );
        Vector {
            name: "the edits of an instant series apply in their order within one batch",
            features: &[],
            setup: vec![self.batch(1, vec![define(&def), define(&plain)])],
            operation: vec![
                applied(self.batch(2, vec![write(10, 1), write(30, 3), write(40, 4)]), "first"),
                applied(self.batch(3, vec![
                    write(20, 2), edit(&def, Op::Span { from: 35, to: Some(50) }), write(45, 5), edit(&def, Op::Point(10)), write(30, 6),
                ]), "edited"),
                submit(self.batch(4, vec![put(&def, row(HERE, 1, "row"))]), invalid()),
                submit(self.batch(5, vec![Mutation::DropTable { table: def.table.clone(), permit: [1; 32] }]), invalid()),
                submit(self.batch(6, vec![edit(&plain, Op::Point(10))]), invalid()),
                submit(self.batch(7, vec![edit(&def, sample(50, 7, Some(i64::MAX)))]), invalid()),
                submit(self.batch(8, vec![edit(&missing, Op::Point(10))]),
                    Expected::Refused(Refusal::UnknownTable { table: missing.table.clone() })),
                samples("first", &[(10, 1), (30, 3), (40, 4)]),
                samples("edited", &[(20, 2), (30, 6), (45, 5)]),
            ],
        }
    }

    fn indexed_sealed_changes(&self) -> Vector {
        let def = self.def("sealed_indexed");
        let mut registry = self.def("sealed_registry");
        registry.columns = vec![
            column("rank", ColumnType::Int64, false, None),
            column("member", ColumnType::Id, false, None),
        ];
        registry.indexes.push(IndexDef {
            name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "member".into()] },
        });
        let registry_place = b"registry";
        let grant = |id, rank, member: &[u8]| {
            let mut record = row(registry_place, id, "");
            record.columns = BTreeMap::from([
                ("rank".into(), Term::Value(Value::Int64(rank))),
                ("member".into(), Term::Value(Value::Id(member.to_vec()))),
            ]);
            put(&registry, record)
        };
        let interval = |family: &[u8], lower, upper| MembershipInterval {
            family: family.to_vec(), lower: Some(vec![Value::Int64(lower)]), upper: Some(vec![Value::Int64(upper)]),
        };
        let selector = PlaceSetSelector::IndexedIntervals {
            registry: MembershipRegistry {
                table: registry.table.clone(), index: "by_rank".into(), place: registry_place.to_vec(),
                valid: None, member_column: "member".into(),
            },
            intervals: MembershipIntervalSet::new(vec![interval(b"tenant", 1, 3), interval(b"other_", 5, 7)]).unwrap(),
        };
        let selection = Selection {
            table: def.table.clone(), places: BTreeSet::new(), families: BTreeSet::new(), projection: rtdb_typed::interest::ChangeProjection::Full,
            filter: Some(Filter::PlaceSetUnion { union: PlaceSetUnion::new([selector]).unwrap(), residual: None }),
        };
        let window = |after, keys: Vec<(&[u8], u8)>, registry_changed_at| Check {
            operation: Operation::SealedIndexedChanges { after, selection: selection.clone() },
            expected: Expected::SealedIndexed {
                keys: keys.into_iter().map(|(place, id)| (place.to_vec(), vec![id])).collect(), registry_changed_at,
            },
        };
        Vector {
            name: "a sealed indexed window ends at the first membership change and reopens there",
            features: &["typed.indexed-sealed-changes"],
            setup: vec![self.batch(1, vec![define(&def), define(&registry)])],
            operation: vec![
                applied(self.batch(2, vec![grant(1, 1, HERE)]), "granted"),
                applied(self.batch(3, vec![put(&def, row(HERE, 1, "first")), put(&def, row(THERE, 2, "outside"))]), "first"),
                applied(self.batch(4, vec![grant(2, 5, THERE)]), "admitted"),
                applied(self.batch(5, vec![put(&def, row(THERE, 3, "second"))]), "second"),
                Check { operation: Operation::Seal, expected: Expected::Done },
                window("granted", vec![(HERE, 1)], Some("admitted")),
                window("admitted", vec![(THERE, 3)], None),
            ],
        }
    }

    fn keyed_reactions(&self) -> Vector {
        use rtdb_typed::{
            changes::{KeySelector, lanes::LaneCount},
            submit::reaction::{ReactionInterest, ReactionMutation},
        };

        let def = self.def("keyed_reactions");
        let reaction = uuid::Uuid::from_u128(0x6b65_7965_642d_7265_6163_7469_6f6e_0001);
        let count = LaneCount::try_from(2).unwrap();
        let interest = ReactionInterest::new_keyed(reaction, def.table.clone(), None, KeySelector::RowId, count).unwrap();
        let dues = |through, save, places: Vec<Vec<u8>>| Check {
            operation: Operation::ReactionDues { table: def.table.clone(), reaction, through, save },
            expected: Expected::ReactionDues { places, generation: "enrolled", count },
        };
        let debt = |place: &[u8], armed, fired, earliest| Check {
            operation: Operation::ReactionDebt { table: def.table.clone(), reaction, place: place.to_vec() },
            expected: Expected::ReactionDebt { armed, fired, earliest },
        };
        Vector {
            name: "a keyed reaction fires one exact lane wake that its enroller looks up and settles",
            features: &["typed.keyed-reactions", "typed.keyed-reactions-fixed-fanout", "typed.reaction-debt", "typed.reaction-lane-lookup"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![Mutation::Reaction(ReactionMutation::Enroll(interest))]), "enrolled"),
                Check { operation: Operation::ReactionLayout { reaction }, expected: Expected::ReactionLayout { generation: "enrolled", count } },
                applied(self.batch(3, vec![put(&def, row(HERE, 1, "wake"))]), "written"),
                dues(self.time(3), Some("firing"), vec![HERE.to_vec()]),
                debt(HERE, 0, 1, false),
                debt(THERE, 0, 0, false),
                Check {
                    operation: Operation::ReactionLane { table: def.table.clone(), firing: "firing", save: "lane" },
                    expected: Expected::ReactionLane { key: KeySelector::RowId, generation: "enrolled", revised: "enrolled", count },
                },
                Check {
                    operation: Operation::SettleReaction { batch: self.batch(4, vec![]), firing: "firing", lane: "lane", through: "written" },
                    expected: Expected::Applied { mark: "settled", adds: vec![] },
                },
                dues(self.time(4), None, vec![]),
                debt(HERE, 0, 0, false),
                applied(self.batch(5, vec![Mutation::Reaction(ReactionMutation::Withdraw {
                    id: reaction, owed: rtdb_typed::submit::reaction::OwedWork::Refuse,
                })]), "withdrawn"),
            ],
        }
    }

    fn change_cursor_pin(&self) -> Vector {
        let def = self.def("change_cursor_pin");
        let selection = Selection {
            table: def.table.clone(), places: [HERE.to_vec()].into(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full,
        };
        Vector {
            name: "an enrolled change cursor holds the floor and resumes under its pin",
            features: &["typed.change-cursor-pin"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![put(&def, row(HERE, 1, "start"))]), "start"),
                Check { operation: Operation::EnrollCursor { pin: 11, at: "start" }, expected: Expected::Done },
                applied(self.batch(3, vec![put(&def, row(HERE, 2, "second"))]), "second"),
                Check { operation: Operation::EnrollCursor { pin: 12, at: "second" }, expected: Expected::Done },
                applied(self.batch(4, vec![put(&def, row(HERE, 3, "third"))]), "third"),
                Check { operation: Operation::RaiseFloor { through: "third" }, expected: Expected::FloorAtMost("start") },
                Check {
                    operation: Operation::PinnedChanges { pin: 12, after: "second", through: "third", selection: selection.clone() },
                    expected: Expected::Changes(vec![(HERE.to_vec(), vec![3])]),
                },
                Check {
                    operation: Operation::PinnedChanges { pin: 11, after: "start", through: "third", selection },
                    expected: Expected::Changes(vec![(HERE.to_vec(), vec![2]), (HERE.to_vec(), vec![3])]),
                },
            ],
        }
    }

    fn held_census_ranges(&self) -> Vector {
        let def = self.def("held_census");
        let place = |name: &str| [b"tenant\0".as_slice(), name.as_bytes()].concat();
        let insert = |name: &str, id| put(&def, row(&place(name), id, "occupied"));
        let census = |resume, witness, continuation, places: &[&str], more| Check {
            operation: Operation::HeldCensus {
                pin: 7, table: def.table.clone(), resume, limit: NonZeroUsize::new(2).unwrap(), witness, continuation,
            },
            expected: Expected::HeldCensusPage { places: places.iter().map(|name| place(name)).collect(), more },
        };
        let guard = |retry, expected| Check {
            operation: Operation::WitnessGuard { check: self.batch(retry, vec![]), witness: "first" }, expected,
        };
        Vector {
            name: "a held census page witnesses only the range it passed and resumes at the fresh head",
            features: &["typed.place-census-held-ranges"],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![define(&def)]), "defined"),
                applied(self.batch(2, vec![insert("a", 1), insert("m", 2), insert("z", 3)]), "occupied"),
                Check { operation: Operation::PinFeed { pin: 7, after: "defined", until: self.time(300) }, expected: Expected::Done },
                census(None, "first", "resume", &["a", "m"], true),
                applied(self.batch(3, vec![insert("q", 4)]), "outside"),
                guard(4, Expected::Validated),
                applied(self.batch(5, vec![insert("b", 5)]), "inside"),
                guard(6, Expected::Refused(Refusal::AssertFailed { guard: 0, competitor: None })),
                census(Some("resume"), "last", "unused", &["q", "z"], false),
                Check { operation: Operation::ReleaseFeedPin { pin: 7 }, expected: Expected::Done },
            ],
        }
    }

    fn erased_put(&self) -> Vector {
        let def = self.def("erased_put");
        let subject = table_unit("erased_put_subject");
        let mut erased = row(HERE, 1, "closed unit");
        erased.units.insert(subject.clone());
        let selection = Selection {
            table: def.table.clone(), places: [HERE.to_vec()].into(), families: BTreeSet::new(),
            filter: Some(Filter::Compare { column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("closed unit".into()) }),
            projection: rtdb_typed::interest::ChangeProjection::Full,
        };
        let changes = |expected| Check {
            operation: Operation::Changes { after: "put", through: "moved", selection: selection.clone() }, expected,
        };
        Vector {
            name: "a put that leaves the selection over an erased image names its row and shows no image",
            features: &["typed.put-names-erased-row"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![put(&def, erased)]), "put"),
                applied(self.batch(3, vec![put(&def, row(HERE, 1, "moved"))]), "moved"),
                changes(Expected::ChangeImages(vec![Change {
                    matched: None,
                    place: HERE.to_vec(), id: vec![1],
                    before: vec![Row {
                        id: vec![1], place: HERE.to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS,
                        expires: None, columns: BTreeMap::from([("body".into(), Value::Utf8("closed unit".into()))]),
                    }],
                    action: rtdb_typed::changes::ChangeAction::Delete,
                }])),
                applied(self.batch(4, vec![Mutation::Erase(EraseUnits { units: [subject].into(), permit: [1; 32], hold: None, requested_at: None })]), "erased"),
                changes(Expected::ChangeImages(vec![Change {
                    matched: None,
                    place: HERE.to_vec(), id: vec![1], before: vec![], action: rtdb_typed::changes::ChangeAction::Erased,
                }])),
            ],
        }
    }

    fn erased_delete(&self) -> Vector {
        let def = self.def("erased_delete");
        let subject = table_unit("erased_delete_subject");
        let mut erased = row(HERE, 1, "closed unit");
        erased.units.insert(subject.clone());
        let selection = Selection {
            table: def.table.clone(), places: [HERE.to_vec()].into(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full,
        };
        let changes = |expected| Check {
            operation: Operation::Changes { after: "put", through: "deleted", selection: selection.clone() }, expected,
        };
        Vector {
            name: "a delete whose replaced image is erased names its row and shows no image",
            features: &["typed.delete-names-erased-row"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![put(&def, erased)]), "put"),
                applied(self.batch(3, vec![Mutation::Delete { table: def.table.clone(), place: HERE.to_vec(), id: vec![1], units: Default::default() }]), "deleted"),
                changes(Expected::ChangeImages(vec![Change {
                    matched: None,
                    place: HERE.to_vec(), id: vec![1],
                    before: vec![Row {
                        id: vec![1], place: HERE.to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS,
                        expires: None, columns: BTreeMap::from([("body".into(), Value::Utf8("closed unit".into()))]),
                    }],
                    action: rtdb_typed::changes::ChangeAction::Delete,
                }])),
                applied(self.batch(4, vec![Mutation::Erase(EraseUnits { units: [subject].into(), permit: [1; 32], hold: None, requested_at: None })]), "erased"),
                changes(Expected::ChangeImages(vec![Change {
                    matched: None,
                    place: HERE.to_vec(), id: vec![1], before: vec![], action: rtdb_typed::changes::ChangeAction::Erased,
                }])),
            ],
        }
    }

    /// Closing what a delete depends on masks its evidence and never the delete.
    fn closed_delete(&self) -> Vector {
        use rtdb_typed::changes::ChangeAction;

        let def = self.def("closed_delete");
        let subject = table_unit("closed_delete_subject");
        let units: BTreeSet<_> = [subject.clone()].into();
        let selection = Selection {
            table: def.table.clone(), places: [HERE.to_vec()].into(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full,
        };
        let image = || Row {
            id: vec![1], place: HERE.to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS,
            expires: None, columns: BTreeMap::from([("body".into(), Value::Utf8("removed".into()))]),
        };
        let change = |before, action| Change { matched: None, place: HERE.to_vec(), id: vec![1], before, action };
        let changes = |after, through, images| Check {
            operation: Operation::Changes { after, through, selection: selection.clone() }, expected: Expected::ChangeImages(images),
        };
        let delete = |id, units: &BTreeSet<Vec<u8>>| Mutation::Delete {
            table: def.table.clone(), place: HERE.to_vec(), id: vec![id], units: units.clone(),
        };
        let absent = || Expected::Rows { cells: vec![] };
        let present = || cells(HERE, 1, [("body", Value::Utf8("removed".into()))]);
        let closed = || Expected::Refused(Refusal::Erased { mutation: 0, unit: subject.clone() });
        Vector {
            name: "a closed delete keeps its row absent and reads as an erasure at its own position",
            features: &["typed.delete-units"],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![define(&def)]), "defined"),
                applied(self.batch(2, vec![put(&def, row(HERE, 1, "removed"))]), "put"),
                applied(self.batch(3, vec![delete(1, &units)]), "deleted"),
                read(Some("put"), rows(&def), present()),
                read(Some("deleted"), rows(&def), absent()),
                changes("defined", "deleted", vec![
                    change(vec![], ChangeAction::Put(image())), change(vec![image()], ChangeAction::Delete),
                ]),
                applied(self.batch(4, vec![Mutation::Erase(EraseUnits { units: units.clone(), permit: [1; 32], hold: None, requested_at: None })]), "closed"),
                read(Some("put"), rows(&def), present()),
                read(Some("deleted"), rows(&def), absent()),
                read(Some("closed"), rows(&def), absent()),
                changes("defined", "closed", vec![
                    change(vec![], ChangeAction::Put(image())), change(vec![], ChangeAction::Erased), change(vec![], ChangeAction::Erased),
                ]),
                changes("deleted", "closed", vec![change(vec![], ChangeAction::Erased)]),
                submit(self.batch(5, vec![delete(1, &units)]), closed()),
                submit(self.batch(6, vec![delete(9, &units)]), closed()),
                applied(self.batch(7, vec![put(&def, row(HERE, 1, "removed"))]), "again"),
                read(Some("again"), rows(&def), present()),
                read(Some("closed"), rows(&def), absent()),
            ],
        }
    }

    fn forked_closed_delete(&self) -> Vector {
        let def = self.def("forked_closed_delete");
        let subject = table_unit("forked_delete_subject");
        let child = || Check {
            operation: Operation::Read { database: Database::Fork, at: None, query: rows(&def) }, expected: Expected::Rows { cells: vec![] },
        };
        Vector {
            name: "a fork keeps an inherited delete whose unit its issuer closes",
            features: &["typed.delete-units"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![put(&def, row(HERE, 1, "removed"))]), "put"),
                applied(self.batch(3, vec![Mutation::Delete {
                    table: def.table.clone(), place: HERE.to_vec(), id: vec![1], units: [subject.clone()].into(),
                }]), "deleted"),
                Check { operation: Operation::Fork { at: "deleted" }, expected: Expected::Done },
                child(),
                applied(self.batch(4, vec![Mutation::Erase(EraseUnits { units: [subject].into(), permit: [1; 32], hold: None, requested_at: None })]), "closed"),
                child(),
                read(Some("closed"), rows(&def), Expected::Rows { cells: vec![] }),
            ],
        }
    }

    fn held_unit_erasure(&self) -> Vector {
        let def = self.def("held_unit_erasure");
        let subject = table_unit("held_unit_subject");
        let hold = b"conformance-held-unit".to_vec();
        let mut protected = row(HERE, 1, "protected");
        protected.units.insert(subject.clone());
        let held = |unit: Vec<u8>| Query {
            predicate: Predicate {
                filter: Some(Filter::Contains { column: Column::Units, value: Value::Binary(unit) }),
                ..predicate(&rtdb_typed::model::legal_hold_definition(), HERE)
            },
            ..shape(&def, Shape::Count)
        };
        let held = held(rtdb_typed::erase::hold_unit(&hold));
        let erase = |units: Vec<u8>, hold| Mutation::Erase(EraseUnits { units: [units].into(), permit: [1; 32], hold, requested_at: None });
        Vector {
            name: "an erase's held copy survives its subject and disappears when the hold unit is erased",
            features: &["typed.held-unit-erasure"],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![put(&def, protected)]), "protected"),
                applied(self.batch(3, vec![erase(subject.clone(), Some(rtdb_typed::submit::Hold {
                    id: hold.clone(), at: rtdb_typed::submit::HoldAt::Source, on: [(subject, rtdb_typed::submit::HeldUnit::Stands)].into(), rows: [].into(),
                }))]), "held"),
                read(Some("held"), held.clone(), Expected::Read(ReadAnswer::Count(1))),
                read(Some("held"), shape(&def, Shape::Count), Expected::Read(ReadAnswer::Count(0))),
                applied(self.batch(4, vec![erase(rtdb_typed::erase::hold_unit(&hold), None)]), "released"),
                read(Some("released"), held, Expected::Read(ReadAnswer::Count(0))),
            ],
        }
    }

    fn purge_family_mask(&self) -> Vector {
        let def = self.def("purge_family_mask");
        let subject = table_unit("family_mask_subject");
        let mut erased = row(HERE, 1, "closed unit");
        erased.units.insert(subject.clone());
        let child = |expected| Check {
            operation: Operation::Read { database: Database::Fork, at: None, query: rows(&def) }, expected,
        };
        let surviving = || cells(HERE, 2, [("body", Value::Utf8("kept".into()))]);
        Vector {
            name: "an issuer's purge masks its retained cut and the unchanged fork cut",
            features: &["typed.purge-family-mask"],
            setup: vec![],
            operation: vec![
                applied(self.batch(1, vec![define(&def), put(&def, erased), put(&def, row(HERE, 2, "kept"))]), "birth"),
                Check { operation: Operation::Fork { at: "birth" }, expected: Expected::Done },
                child(Expected::Rows { cells: vec![
                    (HERE.to_vec(), vec![1], BTreeMap::from([("body".into(), Value::Utf8("closed unit".into()))])),
                    (HERE.to_vec(), vec![2], BTreeMap::from([("body".into(), Value::Utf8("kept".into()))])),
                ] }),
                applied(self.batch(2, vec![Mutation::Erase(EraseUnits {
                    units: [subject].into(), permit: [1; 32], hold: None,
                    requested_at: None,
                })]), "purged"),
                read(Some("birth"), rows(&def), surviving()),
                read(Some("purged"), rows(&def), surviving()),
                child(surviving()),
            ],
        }
    }

    fn retention(&self) -> Vector {
        let def = self.def("retention");
        let expected = || cells(HERE, 1, [("body", Value::Utf8("pinned".into()))]);
        Vector {
            name: "C7 a pinned fork keeps the pre-drop generation",
            features: &[],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(
                    self.batch(2, vec![put(&def, row(HERE, 1, "pinned"))]),
                    "pinned",
                ),
                Check {
                    operation: Operation::Fork { at: "pinned" },
                    expected: Expected::Done,
                },
                applied(
                    self.batch(
                        3,
                        vec![Mutation::DropTable {
                            table: def.table.clone(),
                            permit: [1; 32],
                        }],
                    ),
                    "dropped",
                ),
                read(
                    Some("dropped"),
                    rows(&def),
                    Expected::Read(ReadAnswer::UnknownTable),
                ),
                Check {
                    operation: Operation::RaiseFloor { through: "dropped" },
                    expected: Expected::FloorPinnedAt("pinned"),
                },
                read(Some("pinned"), rows(&def), expected()),
                applied(
                    self.batch(
                        4,
                        vec![define(&def), put(&def, row(HERE, 2, "new generation"))],
                    ),
                    "recreated",
                ),
                read(
                    Some("recreated"),
                    rows(&def),
                    cells(HERE, 2, [("body", Value::Utf8("new generation".into()))]),
                ),
                Check {
                    operation: Operation::Read {
                        database: Database::Fork,
                        at: None,
                        query: rows(&def),
                    },
                    expected: expected(),
                },
            ],
        }
    }

    fn dropped_and_defined_again(&self) -> Vector {
        let def = self.def("dropped_and_defined_again");
        let drop = || Mutation::DropTable { table: def.table.clone(), permit: [1; 32] };
        let body = |id, text: &str| cells(HERE, id, [("body", Value::Utf8(text.into()))]);
        let count = |n| Expected::Read(ReadAnswer::Count(n));
        Vector {
            name: "a table defined again in the commit of its drop never shows a row of the old one",
            features: &[],
            setup: vec![self.batch(1, vec![define(&def)])],
            operation: vec![
                applied(self.batch(2, vec![put(&def, row(HERE, 1, "old"))]), "old"),
                applied(self.batch(3, vec![drop(), define(&def)]), "empty"),
                read(Some("empty"), rows(&def), Expected::Rows { cells: vec![] }),
                read(Some("empty"), shape(&def, Shape::Count), count(0)),
                read(Some("old"), rows(&def), body(1, "old")),
                applied(self.batch(4, vec![put(&def, row(HERE, 1, "second"))]), "second"),
                applied(self.batch(5, vec![drop(), define(&def), put(&def, row(HERE, 1, "third"))]), "third"),
                read(Some("old"), rows(&def), body(1, "old")),
                read(Some("empty"), rows(&def), Expected::Rows { cells: vec![] }),
                read(Some("second"), rows(&def), body(1, "second")),
                read(Some("third"), rows(&def), body(1, "third")),
                read(Some("third"), shape(&def, Shape::Count), count(1)),
            ],
        }
    }

    fn unit_bindings(&self) -> Vector {
        let def = self.def("unit_bindings");
        let governed = |def| Mutation::DefineGoverned {
            def,
            visibility: Visibility { column: rtdb_typed::model::PLACE.into() },
        };
        let parent_place = b"family\0parent".to_vec();
        let child_place = b"family\0child".to_vec();
        let subject = [7; 32];
        let mint_ms = u64::try_from(self.epoch.0.max(0) / 1_000).expect("positive epoch millis");
        let submit_bound = |database, retry, id, place: &Vec<u8>, intent, expected| Check {
            operation: Operation::SubmitBound {
                database,
                batch: self.batch(retry, vec![]),
                table: def.table.clone(),
                row: row(place, id, "bound"),
                place: place.clone(),
                subject,
                intent,
            },
            expected,
        };
        let routes = Predicate {
            table: binding::table(),
            places: BTreeSet::new(),
            families: [b"family".to_vec()].into(),
            valid: ValidSelect::All,
            filter: None,
        };
        Vector {
            name: "ordered unit binding proposals, lineage attachments, adoption and family subject hits",
            features: &[
                "typed.ordered-unit-binding-proposals",
                "typed.unit-binding-lineage",
                "typed.unit-binding-adoption",
                "typed.family-subject-hits",
            ],
            setup: vec![],
            operation: vec![
                Check {
                    operation: Operation::WaitUntil(self.time(0)),
                    expected: Expected::Done,
                },
                applied(
                    self.batch(1, vec![
                        define(&def),
                        governed(binding::definition()),
                        governed(binding::attachment_definition()),
                    ]),
                    "defined",
                ),
                Check {
                    operation: Operation::MintBoundUnit {
                        place: parent_place.clone(), subject, mint_ms, tag: [1; 10], save: "old",
                    },
                    expected: Expected::Done,
                },
                Check {
                    operation: Operation::MintBoundUnit {
                        place: parent_place.clone(), subject, mint_ms, tag: [2; 10], save: "next",
                    },
                    expected: Expected::Done,
                },
                Check {
                    operation: Operation::MintBoundUnit {
                        place: child_place.clone(), subject, mint_ms, tag: [3; 10], save: "child",
                    },
                    expected: Expected::Done,
                },
                submit_bound(
                    Database::Parent, 2, 1, &parent_place, BoundIntentSpec::Propose("old"),
                    Expected::Applied { mark: "proposed_old", adds: vec![] },
                ),
                submit_bound(
                    Database::Parent, 3, 2, &parent_place, BoundIntentSpec::Propose("old"),
                    Expected::Applied { mark: "idempotent_old", adds: vec![] },
                ),
                submit_bound(
                    Database::Parent, 4, 3, &parent_place, BoundIntentSpec::Propose("next"),
                    Expected::BindingConflict {
                        mutation: 0,
                        current: "old",
                        binding_ref_index: 0,
                        place: parent_place.clone(),
                        subject,
                        proposed: "next",
                    },
                ),
                Check {
                    operation: Operation::EraseBoundUnit {
                        database: Database::Parent,
                        batch: self.batch(5, vec![]),
                        unit: "old",
                        permit: [1; 32],
                    },
                    expected: Expected::Applied { mark: "erased_old", adds: vec![] },
                },
                submit_bound(
                    Database::Parent, 6, 4, &parent_place, BoundIntentSpec::Propose("old"),
                    Expected::BindingClosed {
                        mutation: 0,
                        binding_ref_index: 0,
                        place: parent_place.clone(),
                        subject,
                        proposed: "old",
                    },
                ),
                submit_bound(
                    Database::Parent, 7, 5, &parent_place, BoundIntentSpec::Propose("next"),
                    Expected::Applied { mark: "proposed_next", adds: vec![] },
                ),
                Check {
                    operation: Operation::Fork { at: "proposed_next" },
                    expected: Expected::Done,
                },
                Check {
                    operation: Operation::WaitUntil(self.time(8)),
                    expected: Expected::Done,
                },
                submit_bound(
                    Database::Fork, 8, 6, &child_place, BoundIntentSpec::Propose("child"),
                    Expected::Applied { mark: "child_proposed", adds: vec![] },
                ),
                submit_bound(
                    Database::Parent, 9, 7, &child_place,
                    BoundIntentSpec::Attach { unit: "child", descendant: Database::Fork },
                    Expected::Applied { mark: "attached", adds: vec![] },
                ),
                Check {
                    operation: Operation::DeleteAttachment {
                        database: Database::Parent,
                        batch: self.batch(10, vec![]),
                        place: child_place.clone(),
                        unit: "child",
                    },
                    expected: Expected::Refused(Refusal::InvalidMutation { mutation: 0 }),
                },
                submit_bound(
                    Database::Parent, 11, 8, &child_place,
                    BoundIntentSpec::Adopt { unit: "child", descendant: Database::Fork },
                    Expected::Applied { mark: "adopted", adds: vec![] },
                ),
                Check {
                    operation: Operation::FamilySubjectPage {
                        database: Database::Parent,
                        routes: routes.clone(),
                        subject,
                        ceiling: None,
                        limit: 1,
                        resume: None,
                        save: Some("page1"),
                    },
                    expected: Expected::SubjectHits {
                        hits: vec![(Database::Parent, "child", child_place.clone())],
                        more: true,
                    },
                },
                Check {
                    operation: Operation::FamilySubjectPage {
                        database: Database::Parent,
                        routes: routes.clone(),
                        subject,
                        ceiling: Some("page1"),
                        limit: 2,
                        resume: Some("page1"),
                        save: None,
                    },
                    expected: Expected::SubjectHits {
                        hits: vec![(Database::Parent, "next", parent_place.clone())],
                        more: false,
                    },
                },
                Check {
                    operation: Operation::FamilySubjectPage {
                        database: Database::Fork,
                        routes,
                        subject,
                        ceiling: None,
                        limit: 4,
                        resume: None,
                        save: None,
                    },
                    expected: Expected::SubjectHits {
                        hits: vec![
                            (Database::Fork, "child", child_place),
                            (Database::Fork, "next", parent_place),
                        ],
                        more: false,
                    },
                },
            ],
        }
    }
}

fn column(name: &str, ty: ColumnType, nullable: bool, backfill: Option<Value>) -> ColumnDef {
    ColumnDef {
        name: name.into(),
        ty,
        nullable,
        backfill,
    }
}

fn define(def: &TableDef) -> Mutation {
    Mutation::Define(def.clone())
}

pub(crate) fn row(place: &[u8], id: u8, body: &str) -> PutRow {
    PutRow {
        bound_debits: Default::default(),
        id: vec![id],
        place: place.to_vec(),
        units: BTreeSet::new(),
        valid_from: None,
        valid_to: None,
        expires: None,
        columns: [("body".into(), Term::Value(Value::Utf8(body.into())))].into(),
    }
}

pub(crate) fn table_unit(name: &str) -> Vec<u8> {
    let mut unit = rtdb_value::unit_digest::HOME_UNIT_PREFIX.to_be_bytes().to_vec();
    unit.extend_from_slice(name.as_bytes());
    unit
}

fn put(def: &TableDef, mut row: PutRow) -> Mutation {
    row.units.insert(table_unit(&def.table.name));
    Mutation::Put {
        table: def.table.clone(),
        row,
    }
}

fn deadline(def: &TableDef, place: &[u8], id: u8, role: &str, at: Timestamp) -> Mutation {
    Mutation::RowDeadline(RowDeadlineEdit {
        address: RowDeadlineAddress {
            key: Key {
                table: def.table.table_ref(),
                bytes: Bytes::from(row_key(place, &[id])),
            },
            role: role.into(),
        },
        edit: Edit::Set { at_micros: at.0 },
    })
}

fn add(def: &TableDef, place: &[u8], column: &str, delta: i64, overflow: Overflow) -> BoundedAdd {
    BoundedAdd {
        bound_debits: Default::default(),
        table: def.table.clone(),
        place: place.to_vec(),
        id: vec![1],
        column: column.into(),
        delta,
        min: 0,
        max: 10,
        overflow,
        expires: None,
        units_on_create: BTreeSet::new(),
        bindings: Vec::new(),
    }
}

fn text_index() -> IndexDef {
    IndexDef {
        name: "by_body".into(),
        kind: IndexKind::Text {
            column: "body".into(),
            analyzer: Default::default(),
            filter_fields: vec![],
        },
    }
}

fn with_text(base: &TableDef) -> TableDef {
    let mut def = base.clone();
    def.indexes.push(text_index());
    def
}

fn total_index(on_expire: OnExpire) -> IndexDef {
    IndexDef {
        name: "total".into(),
        kind: IndexKind::Total {
            group_by: vec![],
            sums: vec![],
            keeps_erased: on_expire == OnExpire::Fold,
            overflow: Overflow::Refuse,
            on_expire,
            bound: None,
        },
    }
}

fn stage(def: &TableDef, owner: &[u8], expires_at: Timestamp) -> Mutation {
    Mutation::PrepareIndex {
        def: def.clone(),
        lease: StageLease {
            owner: owner.to_vec(),
            expires_at_micros: expires_at.0,
        },
    }
}

fn predicate(def: &TableDef, place: &[u8]) -> Predicate {
    Predicate {
        table: def.table.clone(),
        places: BTreeSet::from([place.to_vec()]),
        families: BTreeSet::new(),
        valid: ValidSelect::All,
        filter: None,
    }
}

fn shape(def: &TableDef, shape: Shape) -> Query {
    Query {
        predicate: predicate(def, HERE),
        shape,
        staged: Default::default(),
        section_after: None,
    }
}

fn rows(def: &TableDef) -> Query {
    shape(
        def,
        Shape::Rows {
            project: Projection::All,
            order: vec![],
            limit: 32,
            after: None,
        },
    )
}

fn ranked(def: &TableDef) -> Query {
    shape(
        def,
        Shape::Text {
            index: "by_body".into(),
            query: "fox".into(),
            project: Projection::All,
            limit: 32,
            after: None,
        },
    )
}

fn total(def: &TableDef, frame: Option<TotalFrame>) -> Query {
    shape(
        def,
        Shape::Total {
            index: "total".into(),
            group: vec![],
            frame,
        },
    )
}

fn describe(def: &TableDef) -> Query {
    rtdb_typed::read::Read::Describe {
        table: def.table.clone(),
    }
    .into()
}

fn read(at: Option<Mark>, query: Query, expected: Expected) -> Check {
    Check {
        operation: Operation::Read {
            database: Database::Parent,
            at,
            query,
        },
        expected,
    }
}

fn described(def: &TableDef, stage: Option<Stage>) -> Expected {
    Expected::Described {
        def: def.clone(),
        added: BTreeMap::new(),
        stage,
    }
}

fn submit(batch: Batch, expected: Expected) -> Check {
    Check {
        operation: Operation::Submit(batch),
        expected,
    }
}

fn applied(batch: Batch, mark: Mark) -> Check {
    submit(batch, Expected::Applied { mark, adds: vec![] })
}

fn cells<const N: usize>(place: &[u8], id: u8, columns: [(&str, Value); N]) -> Expected {
    let columns = columns
        .into_iter()
        .map(|(name, value)| (name.into(), value))
        .collect();
    Expected::Rows {
        cells: vec![(place.to_vec(), vec![id], columns)],
    }
}

fn count(count: u64) -> Expected {
    Expected::Read(ReadAnswer::Total {
        count,
        sums: vec![],
    })
}
