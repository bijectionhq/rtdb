"""Mutation controls for the protocol shells (spec/transaction.allium): adapter, native, gRPC, pgwire and FFI surfaces."""

from shell_tests.base import ShellCase


class ProtocolsShellTests(ShellCase):
    def test_change_cursor_keeps_explicit_genesis_and_partial_events(self):
        law = "cursor decoding retains the event and refuses an absent position by name"
        self.check_rejected_replacements(
            "change-feed", law, "data_step::read_feed_cursor(cursor.position, cursor.event)",
            ("data_step::read_feed_cursor(Some(cursor.position.unwrap_or(0)), cursor.event)",
             "data_step::read_feed_cursor(cursor.position, None)"))
        self.check_rejected_replacements(
            "change-feed", law, 'present("change_cursor.position", fields)', ('present("change_cursor.event", fields)',))
        self.check_rejected_replacements(
            "change-feed", "cursor encoding forwards both original coordinates",
            "data_step::write_feed_cursor(cursor.position, cursor.event)",
            ("data_step::write_feed_cursor(0, cursor.event)", "data_step::write_feed_cursor(cursor.position, None)"))

    def test_status_admission_keeps_the_exchange_and_both_sources(self):
        for law, original, mutant in (
            ("the exchange must fit the operation and open route before projecting its own detail",
             "self.operation == Operation::Read, granted, self.route, self.error.as_ref().is_some_and(key_is_closed)",
             "self.operation == Operation::Read, granted, self.route, false"),
            ("an unverifiable header owns even its missing position",
             "step::receipt_position(metadata.map(|e| e.receipt_position), body)",
             "step::receipt_position(None, body)"),
            ("the selected route controls whether metadata can supplement a decisive body",
             "step::body_root(route, error)", "error"),
            ("key failures precede effect admission and an unresolved kind stays open",
             "error_reports_fork_state(&error), unresolved,", "error_reports_fork_state(&error), false,"),
            ("status routes use the decoded header and detail of this operation",
             "select_route(status, operation == Operation::Read, error.as_ref(), reply.as_ref())",
             "select_route(status, true, error.as_ref(), reply.as_ref())"),
            ("metadata order follows key closure after checking protobuf fields",
             "match step::select_header(first, error, closed)", "match step::select_header(None, error, closed)"),
            ("closed keys act before inspecting the original number of headers and presence of detail",
             "status.metadata().get_all_bin(ERROR_HEADER).iter().count()", "if error.is_some() { 1 } else { 0 }"),
            ("the metadata view uses the metadata fork and effect",
             "decides_fork: error_reports_fork_state(error)", "decides_fork: true"),
            ("the detail view uses the detail fork and effect",
             "decides_fork: reply.reason.as_ref().is_some_and(reports_fork_state)", "decides_fork: true"),
            ("missing diagnostics supply an unspecified effect",
             "map_or(error_wire::OutcomeEffect::Unspecified as i32, |diagnostics| diagnostics.effect)",
             "map_or(error_wire::OutcomeEffect::NotApplied as i32, |diagnostics| diagnostics.effect)"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_unary_admission_charges_the_checked_body_before_handoff(self):
        self.check_rejected_replacements(
            "staged-publication", "the shared writer forwards the same admitted request and deadline to its peer",
            "controls.deadline, stream, &metadata, body, peer).await,",
            ("None, stream, &metadata, body, peer).await,",))
        authority = "shared unary admission checks feature requirements and request authority before dispatch"
        budget = "unary admission checks the measured read before holding its reservation"
        stage = "unary refusals distinguish admission from failures during execution"
        for law, original, mutant in (
            (authority, "unary_step::read_limited(budget)", "false"),
            (budget, "unary_step::needs_size(budget)", "true"),
            (budget, "unary_step::charge_plan(budget, body.encoded_len())", "unary_step::charge_plan(budget, 0)"),
            (budget, "require_read_request_budget(bytes)?;", ""),
            (budget, "charge(admitted.memory(), bytes, factor)", "charge(admitted.memory(), 0, factor)"),
            (stage, "unary_step::after_handoff(FailureAt::Execution)", "false"),
            (stage, "unary_step::after_handoff(FailureAt::Admission)", "true"),
        ):
            self.check_rejected_replacements("suspension", law, original, (mutant,))

    def test_logical_census_requires_its_query_and_disjoint_names(self):
        self.check_rejected_replacements(
            "history-evidence-requests", "Each census entry is checked against its own query in a complete batch",
            "census_step::slot(&query.database_id, &entry.database_id, entry.outcome.as_ref())",
            ("census_step::slot(&entry.database_id, &entry.database_id, entry.outcome.as_ref())",))
        self.check_rejected_replacements(
            "history-evidence-requests", "A census counter cannot reuse a group name",
            "groups.groups.binary_search_by(|group| group.name.cmp(&counter.name)).is_ok()", ("false",))

    def test_typed_query_wire_bindings(self):
        filters = "Typed predicates preserve keyset, logical structure and membership residuals"
        shape = "Typed queries check the continuation, bind both total coordinates and keep predicates local to fusion components"
        total = "A present total frame uses the checked pair without defaults"
        for law, original, mutant in (
            (filters, "Wire::Or(filters(terms))", "Wire::And(filters(terms))"),
            (filters, "place_set_to_wire(membership, residual.as_deref())", "place_set_to_wire(membership, None)"),
            (shape, "check_continuation(query, section_after)?;", ""),
            (shape, "total_frame::fields(frame.live_at.0, frame.moving_valid_time)", "total_frame::fields(0, false)"),
            (shape, "outer_predicate(matches!(query.shape, Shape::Fuse { .. }),", "outer_predicate(false,"),
            (total, "total_frame::read(frame.live_at_micros, frame.moving_valid_time)", "total_frame::read(frame.live_at_micros, Some(false))"),
        ):
            self.check_rejected_replacements("queries-filter", law, original, (mutant,))

    def test_submit_refusal_binding_and_gap(self):
        pair = "Every ordered binding refusal reports both coordinates and the reference or current unit when given"
        gap = "An unresolved binding reports the checked gap and preserves the cause through site attribution"
        self.check_rejected_replacements(
            "binding-cross-owner", pair, "binding_coordinates(mutation, binding_ref_index)",
            ("binding_coordinates(binding_ref_index, mutation)",), occurrences=3)
        for original, mutant in (
            ("unresolved(Gap::UnreadDescendant)", "unresolved(Gap::Binding)"),
            ("unresolved(Gap::RetiredProbe)", "unresolved(Gap::ParkedBinding)"),
            ("(submit_refusal(database, cause), site.map(wire_site))", "(submit_refusal(database, cause), None)"),
        ):
            self.check_rejected_replacements("binding-cross-owner", gap, original, (mutant,))

    def test_typed_answer_evidence_and_time_columns(self):
        evidence = "Typed answers check their local evidence before interpreting a description, section or ranked page"
        times = "A typed row answer checks system time cardinality before pairing rows and keeps a present empty column"
        for law, original, mutant in (
            (evidence, "step::local_evidence(summary.is_some(), !wire.recorded_answer.is_empty())",
             "step::local_evidence(summary.is_some(), false)"),
            (evidence, "step::local_evidence(summary.is_some(), rows.resume.is_some())",
             "step::local_evidence(false, rows.resume.is_some())"),
            (evidence, "step::section_footprint(section_footprint, footprint)", "section_footprint"),
            (times, "step::system_column(rows.len(), system_from)", "step::system_column(0, system_from)"),
            (times, "if system_from.is_some() {", "if !extras.is_empty() {"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (mutant,))

    def test_typed_answer_component_columns(self):
        fusion = "Fused pages check every component column before encoding hits or pairing component evidence"
        summary = "Only summary answers forward their section footprint in the summary field"
        for law, original, mutant in (
            (fusion, "step::fused_columns(footprints, served, truncated, rtdb_typed::query::MAX_FUSE_COMPONENTS)",
             "step::fused_columns(footprints, served, truncated, usize::MAX)"),
            (fusion, ".zip(columns.truncated)", ".zip(columns.truncated.iter().rev())"),
            (fusion, "truncated: Some(*truncated)", "truncated: Some(false)"),
            (summary, "Answer::Total { .. } => section_footprint.map(&footprint)", "Answer::Total { .. } => None"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (mutant,))

    def test_purge_receipt_surface_and_cut_framing(self):
        law = "Purge receipt framing preserves the cut, time coordinates, surface variants and counts, and held presence"
        for original, mutant in (
            ("step::presence_byte(receipt.erased.is_some())", "0"),
            ("Status::Deleted(_) => step::Surface::Deleted", "Status::Deleted(_) => step::Surface::Pending"),
            ("step::part_word(receipt.surfaces.len())", "step::part_word(receipt.databases.len())"),
            ("step::presence_byte(receipt.held.is_some())", "1"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_fork_reservation_route_preserves_its_request(self):
        query = "The reservation route carries the exact parent cut and child and feed under the parent database"
        reply = "Fork reservation routing checks database and query identity, fallback generation, and pool name before delivery"
        for law, original, mutant in (
            (query, "child_database_id: order.child_database_id.clone()", "child_database_id: order.feed_key.clone()"),
            (query, "parent_cut: order.parent_cut.clone()", "parent_cut: None"),
            (query, "feed_key: order.feed_key.clone()", "feed_key: order.child_database_id.clone()"),
            (query, "child_database_id: child.clone()", "child_database_id: feed.clone()"),
            (query, "parent_cut: Some(parent.clone())", "parent_cut: None"),
            (reply, "exact: route.query == asked.fork_reservation", "exact: true"),
            (reply, "generation: route.route_generation", "generation: 1"),
            (reply, "route::destination(reply.database_id == asked.database_id, outcome)", "route::destination(true, outcome)"),
            (reply, "route::named(pool.len(), pool)", "route::named(1, pool)"),
        ):
            self.check_rejected_replacements("fork-discard-fence", law, original, (mutant,))

    def test_census_register_projection_keeps_the_canonical_declaration(self):
        law = "The canonical census declaration retains its version, ordered selector groups, tables and counter fields"
        for original, mutant in (
            ("register.groups().iter().map(|group|", "register.groups().iter().rev().map(|group|"),
            ("ValueSelector::Family(family) => Kind::Family(Bytes::copy_from_slice(family))",
             "ValueSelector::Family(family) => Kind::Family(Bytes::new())"),
            ("key: Bytes::copy_from_slice(&counter.key), field: counter.field.clone()", "key: Bytes::new(), field: counter.field.clone()"),
            ("version: register.version(), groups, counters", "version: 0, groups, counters"),
        ):
            self.check_rejected_replacements("history-evidence-requests", law, original, (mutant,))

    def test_fork_replay_child_identity_and_successor(self):
        law = "Only a replay of the exact child can admit a spent or lost result with its original prefix"
        for original, mutant in (
            ("matches!(self.mode(), ForkMode::ReplayOnly | ForkMode::ResolveForkExpiry)", "true"),
            ("GoneCause::Lost => route::Cause::Lost", "GoneCause::Lost => route::Cause::Ended"),
            ("cut.database_id.as_ref() == echoed, cut.position", "true, cut.position"),
            ("successor == echoed, target.certificate.is_some(), prefix", "false, false, None"),
            ("surviving_prefix: target.surviving_prefix", "surviving_prefix: None"),
        ):
            self.check_rejected_replacements("fork-discard-fence", law, original, (mutant,))

    def test_strict_scan_cursor_and_signed_history_handoff(self):
        handoff = "Strict scans authenticate the exact query, selected certificate and writer before handing paired cursor tokens to held history"
        shape = "Strict scan successors come only from the single continuing section without another cursor"
        for law, original, mutant in (
            (handoff, "step::scan_item(queries.len(), strict)", "step::scan_item(1, strict)"),
            (handoff, "self.admit_writer(&frame)?;", ""),
            (handoff, "next.map(|cursor| (cursor.cut.as_ref() == Some(cut), cursor.token.as_ref()))",
             "next.map(|cursor| (true, cursor.token.as_ref()))"),
            (handoff, "window, previous, before, after", "window, previous, after, before"),
            (shape, "step::scan_shape(page.complete, true)", "true"),
            (shape, "(rows, Some(required(&section.resume)?))", "(rows, None)"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_audit_row_and_struct_fields_have_distinct_scopes(self):
        values = "Typed audit values use their canonical writers and retain every list slot"
        typed = "A typed struct counts only the exact named members it emits"
        arrow = "An Arrow struct counts the admitted members in canonical name order"
        rows = "Both audit row encoders check the first byte of each original column name"
        for law, original, mutant in (
            (values, "encoder.write_point(lon.0, lat.0)", "encoder.write_point(lat.0, lon.0)"),
            (values, "encode_typed_value(encoder, v);", "if !v.is_null() { encode_typed_value(encoder, v); }"),
            (typed, "Scope::Member, name, value, value.is_null()", "Scope::Member, name, value, false"),
            (typed, "encoder.begin_struct(non_null.len())", "encoder.begin_struct(fields.len())"),
            (arrow, "Scope::Member, field.name().as_str(), col", "Scope::Column(Some(95)), field.name().as_str(), col"),
            (arrow, "entries.sort_unstable_by(|left, right| left.0.cmp(right.0));", ""),
            (rows, "named_field(scope, name, value, value.is_null())", "named_field(audit_step::Scope::Member, name, value, value.is_null())"),
            (rows, "named_field(scope, name, col, col.is_null(row))", "named_field(scope, name, col, col.is_null(0))"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_purge_seal_binds_both_names_and_the_final_byte(self):
        write = "A purge seal writes its activation cell pool and receipt in that order"
        read = "The purge reader checks arity and the final digest before releasing either name"
        for law, original, mutant in (
            (write, "step::seal_form(self.activation,", "step::seal_form(0,"),
            (write, ".str(form.cell).str(form.pool)", ".str(form.pool).str(form.cell)"),
            (read, "step::is_seal(decoder.array()?)", "step::is_seal(4)"),
            (read, "step::read_seal(form, decoder.finished())", "step::read_seal(form, true)"),
            (read, "pool: seal.pool.to_owned()", "pool: seal.cell.to_owned()"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_commit_hold_and_clock_wire_projections(self):
        write = "Only an empty commit proof is omitted and all other proofs carry their four fields"
        read = "Absence supplies the default and present evidence goes through the full decoder"
        identity = "A hold carries distinct dropped and listed databases and the optional restore identity"
        ruling = "All four hold authorities keep their matching evidence and explicit zero positions"
        for law, original, mutant in (
            (write, "if *proof == CommitProof::default()", "if proof.links.is_empty()"),
            (write, "held: held.into(),", "held: Default::default(),"),
            (read, "&wire.successor, &wire.successor_seal", "&wire.successor_seal, &wire.successor"),
            (read, "&wire.held)", "&[])"),
            (identity, "statement.dropped.as_bytes()", "statement.listed.as_bytes()"),
            (identity, "statement.restore.map(|id| id.to_vec())", "None"),
            (ruling, "position: Some(position), fence_version:", "position: None, fence_version:"),
            (ruling, "statement_digest: statement.to_vec()", "statement_digest: Vec::new()"),
            (ruling, "Authority::TargetOnly =>", "Authority::ParentEnd { .. } =>"),
            (ruling, "position: Some(position),\n            }),", "position: None,\n            }),"),
            ("Clock diagnostics distinguish malformed bounds from a mismatched or unexpected seal",
             "Refusal::Unbound =>", "Refusal::Unexpected =>"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_completed_read_uses_the_reported_executor_counters_and_plan(self):
        access = "Each reported path keeps its own access class in plan validation"
        strategy = "The chosen plan alone determines executor and precision evidence"
        requirement = "Each typed executor selects its access and strategy requirement"
        tags = "Read tags and executor access are checked before the reported fallback"
        counts = "Completed read admission binds the two sides probes and original total before the plan"
        plan = "Only the original checked plan can answer a completed read"
        for law, original, mutant in (
            (access, "AccessPath::Total => Access::Total,", "AccessPath::Total => Access::Ordered,"),
            (access, "AccessPath::VectorExact => Access::ExactVector,", "AccessPath::VectorExact => Access::ApproximateVector,"),
            (strategy, "Strategy::RankSpatialRegion => Choice::Region,", "Strategy::RankSpatialRegion => Choice::Distance,"),
            (strategy, "Strategy::WindowMaterializedSort => Choice::OtherOperator,", "Strategy::WindowMaterializedSort => Choice::Grouped,"),
            (strategy, "plan.is_well_formed(), path, choice,", "true, path, choice,"),
            (strategy, "executor.map_or(Requirement::Any, requirement)", "Requirement::Any"),
            (strategy, "exact, exact_fallback.is_some(), has_join,", "exact, false, true,"),
            (requirement, "Executor::IndexOnlyCount => Requirement::IndexCount", "Executor::IndexOnlyCount => Requirement::IndexRows"),
            (requirement, "Executor::StrictScan => Requirement::Scan", "Executor::StrictScan => Requirement::Any"),
            (tags, "read_tags(work.submit.is_some(),", "read_tags(false,"),
            (tags, "requirement(exec),", "work_step::Requirement::Any,"),
            (counts, "right: join.right_rows_examined", "right: join.left_rows_examined"),
            (counts, "total: work.rows_examined", "total: work.rows_returned"),
            (counts, "probes: join.right_probes", "probes: 1"),
            (counts, "work_step::completion(work.exact, exact_fallback.is_some(), join)", "work_step::completion(work.exact, false, None)"),
            (plan, 'Receipt::Missing => Err(invalid("completed read query work is missing its plan receipt"))',
             "Receipt::Missing => Ok(None)"),
            (plan, "work.join.is_some(),\n            )", "true,\n            )"),
        ):
            self.check_rejected_replacements("read-consistency", law, original, (mutant,))

    def test_signed_selection_requires_the_requested_scope_and_all_windows(self):
        scope = "The original request and signer scope are checked before pairing any signed bindings"
        binding = "Each placed query carries its exact tables ordered windows and strict scan certificate"
        returned = "The returned selection retains the verified cut and page digest"
        for law, original, mutant in (
            (scope, "bound_queries(queries.len(), bindings.queries.len())", "bound_queries(queries.len(), queries.len())"),
            (scope, "statement.activation, slot.version()", "statement.activation, statement.activation"),
            (scope, "statement.digest, digest(cut, certificate, query_digest(queries))?", "statement.digest, statement.digest"),
            (binding, "selection_step::sole_window(&windows)", "windows.first()"),
            (binding, "before.end_wide(), after.start", "before.start as u128, after.start"),
            (binding, "binding.row_cells.len()", "0"),
            (binding, "exact, certificate.scan_window.is_some(), queries.len()", "exact, exact.is_some(), 1"),
            (binding, "BindingFault::ScanWindow => Invalid::ScanWindow.anomaly()", "BindingFault::ScanWindow => invalid()"),
            (returned, "certificate_digest: super::certificate::page_digest(certificate)", "certificate_digest: statement.digest"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_placed_selection_framing_and_reopening(self):
        frame = "The binding covers the named cut and frames every field after clearing only the selection seal"
        pair = "A selection compares its stored cut and certificate against the presented pair"
        catalog = "A catalog identifier is checked against its previous table before counting unique names"
        for law, original, mutant in (
            (frame, "digest.update(queries);", ""),
            (frame, "digest.update(cut.encode_length_delimited_to_vec());", "digest.update(cut.encode_to_vec());"),
            (frame, "digest.update(certificate.encode_length_delimited_to_vec());", ""),
            (frame, ".seal = Bytes::new();", ".seal = Bytes::from_static(&[0]);"),
            (pair, "(database_id, *position, *time_micros)", "(held, *at, *time)"),
            (pair, "selection_step::attests(self.certificate_digest, super::certificate::page_digest(wire))", "true"),
            (catalog, "selection_step::oid_stands(entry.oid, prior)", "selection_step::oid_stands(entry.oid, None)"),
            (catalog, "oids.into_values().collect::<BTreeSet<_>>().len()", "tables.len()"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_refusal_method_framing(self):
        self.check_rejected_replacements(
            "cell-ingress", "The refusal verb uses only the final method of a delimited path",
            "Self::from_method(path.get(start..)?)", ("Self::from_method(path)",))
        self.check_rejected_replacements(
            "cell-ingress", "The method decoder accepts exactly the named variants",
            "Some(Self::$name),)+ _ => None", ("Some(Self::$name),)+ _ => Some(Self::Read)",))

    def test_reaction_lane_firing_and_loss(self):
        request = "An enrollment sends the exact firing with a present empty host cursor"
        response = "The scoped writer returns the matching lane or member answer and preserves typed history loss"
        for law, original, mutant in (
            (request, "host: Some(proto::ChangeCursor { position, event }),", "host: None,"),
            (request, "bytes::Bytes::copy_from_slice(firing.event().as_bytes())", "bytes::Bytes::new()"),
            ("The writer must report the erased reason and exact frontier",
             "keyed_step::enrollment_loss(lost.reason == LossReason::Erased, lost.through.0)",
             "keyed_step::enrollment_loss(true, lost.through.0)"),
            ("The lane read decodes the host before consulting the keyed firing route",
             "match member_wake(body)?", "match None"),
            (response, "Some(lost) => refused(Reason::HistoryLost(lost_history_to_wire(lost)))", "Some(_) => pre(error)"),
            (response, "NoErasable::ReactionLane), release", "NoErasable::ReactionLane), other"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_reaction_layout_cut_and_witness(self):
        layout = "The same scoped layout supplies the released cut generation count and witness"
        for law, original, mutant in (
            ("Cut encoding keeps the position and delegates timestamp presence to the same cut",
             "epoch_step::write_cut_time(position, cut.system_time.0)", "Some(cut.system_time.0)"),
            ("The layout lookup binds the writer read to the supplied database and reaction",
             "WriterRead::LookupReactionLayout, request,", "WriterRead::LookupReactionLane, request,"),
            (layout, "Some(rtdb_adapter_api::typed::epochs::cut_to_wire(read.cut))", "None"),
            (layout, "witness: read.witness.into(),", "witness: Default::default(),"),
            (layout, "NoErasable::ReactionLayout), release", "NoErasable::ReactionLayout), other"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_epoch_observations_cannot_be_truncated_or_relabelled(self):
        self.check_rejected_replacements(
            "adapter-evidence", "Both epoch directions zip the full admitted frame",
            "epoch_step::exact_frame(expected.domains(), &observed.domains)?",
            ("(expected.domains(), &observed.domains)",))
        self.check_rejected_replacements(
            "adapter-evidence", "A reported mismatch reproduces exactly the receiver's change",
            "if !mismatch_step::same_claim(&changed, &mismatch.changed) { return None; }",
            ("", "if !mismatch_step::same_claim(&changed, &changed) { return None; }"))

    def test_renewal_uses_both_clocks_and_requires_the_live_account(self):
        for law, original, mutant in (
            ("a renewal samples the capability and account again before releasing a page",
             "principal.revalidate(Timestamp(now.as_micros())).await?;", ""),
            ("a renewal samples the capability and account again before releasing a page",
             "capability.check(wall.now())?;", ""),
            ("a renewal retries only the unjudged account until its original deadline",
             "retry_micros(waited.as_micros()), patience_us", "0, patience_us"),
            ("a renewal retries only the unjudged account until its original deadline",
             "AfterAsking::AskAgain => monotonic.sleep(ASKING_PERIOD).await,", "AfterAsking::AskAgain => return Ok(Self { principal }),"),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))

    def test_flight_upload_fixture_mutants(self):
        for law, original, mutant in (
            ("the LZ4 fixture reads the wire length independently",
             "i64::from_le_bytes(body[offset..offset + 8].try_into().unwrap())",
             "compressed_length(&body[offset..]).unwrap()"),
            ("nested admission renders the typed resource refusal on gRPC",
             "assert_eq!(error.code(), tonic::Code::ResourceExhausted);\n        let anomaly =",
             "assert_eq!(error.code(), tonic::Code::InvalidArgument);\n        let anomaly ="),
        ):
            self.check_rejected_replacements("flight-upload-fixtures", law, original, (mutant,))

    def test_ffi_tenant_fixture_comment_mutant(self):
        self.check_forbidden_replacements(
            "ffi-tenant-fixtures", "the FFI fixtures do not use the retired open fallback",
            "Attaching a fresh name creates a database whose birth grants tenant access to the local root account.",
            ("Each node fixture explicitly opens its unprovisioned test attachments.",),
        )

    def test_embedded_work_class_mutants(self):
        for law, original, mutant in (
            ("the counter is on the embedded catalog lookup",
             "self.catalog_lookups.fetch_add(1, Ordering::Relaxed);", ""),
            ("both denied sessions leave their own catalog lookup baseline fixed",
             "assert_eq!(region.catalog_lookup_count(), before);", ""),
            ("opening the same database as the configured owner exercises the counted port",
             "assert_eq!(region.catalog_lookup_count(), before + 1);", ""),
        ):
            self.check_rejected_replacements("authz-embedded-work-classes", law, original, (mutant,))

    def test_ffi_retained_release_mutants(self):
        for law, original, mutant in (
            ("C row and schema publication claim retained delivery after preparing the output",
             "grant.check()?;\n        Ok(accept(", "Ok(accept("),
            ("cursor schema cannot write Arrow output outside the cursor claim",
             "cursor.deliver_schema(|schema| arrow::export_schema(schema, cursor.region.memory()), |schema| *out = schema)",
             "*out = arrow::export_schema(cursor.schema(), cursor.region.memory())?; Ok(())"),
            ("the C delivery claim re-admits the original statement before taking current custody",
             "drop(self.state.service.admit_retained_statement(read, cancellation).await?);", ""),
        ):
            self.check_rejected_replacements("authz-embedded-work-classes", law, original, (mutant,))

    def test_client_admission_ingress_mutants(self):
        for law, original, mutant in (
            ("Native validates the tag before obtaining the database",
             ".map(rtdb_value::admission::ClientAdmissionTag::try_from).transpose()", ".map(|_| Ok::<(), Anomaly>(())).transpose()"),
            ("Data decodes the first tag before routing",
             "let first_decoded = DecodedSubmit::decode(&first, first_wire_bytes, admitted.memory())?;", ""),
            ("Publish validates the tag before both entry points route",
             "let tag = decode_client_admission_tag(request.body.client_admission_tag.as_ref())?;", "let tag = None;"),
            ("Publish compares the client's tag commitment before any fresh effect",
             "custody_edep, client_admission_tag.as_ref().map(ClientAdmissionTag::commitment),", "custody_edep, None,"),
            ("only the original tag permits a committed publication replay",
             "client_admission_tag: Some(ClientAdmissionTag { version: 1, payload: vec![0xff, 0, 4] }), ..publish.clone()",
             "client_admission_tag: publish.client_admission_tag.clone(), ..publish.clone()"),
        ):
            self.check_rejected_replacements("authz-client-admission-ingress", law, original, (mutant,))

    def test_r105_strict_scan_producer_mutants(self):
        for law, original, mutant in (
            ('R105 every strict scan page carries the completed window',
             'wire.scan_window = Some(proto::CellWindow { start: Some(window.start), end: window.end });',
             'wire.scan_window = None;'),
            ('R105 a strict scan supports its sealed section cursor',
             'matches!(shape, Shape::Rows { .. } | Shape::StrictScan { .. } | Shape::Count',
             'matches!(shape, Shape::Rows { .. } | Shape::Count'),
            ('R105 a strict scan continuation routes to the sealed cut',
             "(None, Some(after), None) => CursorCut::Ranked(join_cursor(after)?.cut),\n            (None, None, Some(after)) if matches!(query.shape, Some(Shape::Rows(_) | Shape::StrictScan(_) | Shape::Count(_)",
             "(None, Some(after), None) => CursorCut::Ranked(join_cursor(after)?.cut),\n            (None, None, Some(after)) if matches!(query.shape, Some(Shape::Rows(_) | Shape::Count(_)"),
            ('R105 the resume remembers the pool-signed certificate',
             '*predecessor = Some(rtdb_adapter_api::evidence::certificate::scan_predecessor(certificate, opening));',
             '*predecessor = None;'),
        ):
            self.check_rejected_replacements('strict-scan-producer', law, original, (mutant,))

    def test_installation_placement_authority_mutants(self):
        for law, original, mutant in (
            ("The admitted Admin Create goes to the Control placement port",
             "actor: actor.clone(), statement,\n        };", "actor: default_actor, statement,\n        };"),
            ("The receiving Control requires a live node and selects the pool from its certified identity",
             "self.plane.require_live_node(&peer, &pool).await?;\n        let now = rtdb_cell_records::timing::wall_millis(self.plane.wall.as_ref());\n        request.admit",
             "let now = rtdb_cell_records::timing::wall_millis(self.plane.wall.as_ref());\n        request.admit"),
            ("The receiving Control binds founder access and settlement to the same current receipt actor",
             "|| order.principal != principal {", "{"),
            ("The receiving Control binds founder access and settlement to the same current receipt actor",
             "TenantSelectors::provision(self.actor.clone(), None)?", "TenantSelectors::provision(unrelated.clone(), None)?"),
            ("The receiving Control binds founder access and settlement to the same current receipt actor",
             "records.require_current_actor(cell, &self.actor).await.map_err(Anomaly::with_prior_use_unknown)?;", ""),
            ("Create never participates in same-pool writer forwarding",
             "Self::RetirePool { .. } | Self::Create { .. } | Self::ClearQuarantine", "Self::RetirePool { .. } | Self::ClearQuarantine"),
        ):
            self.check_rejected_replacements("founder-installation-create", law, original, (mutant,))

    def test_admin_work_classes_mutants(self):
        for law, original, mutant in (
            ("Admin checks the exact proved actor and erasure before dispatch",
             "authority.authorize(&actor, action).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;", ""),
            ("Admin checks the exact proved actor and erasure before dispatch",
             "admin_step::configured_account(principal.capability(), principal.proved_account()).ok_or_else(deny)?;",
             "if principal.capability().is_some() { return Err(deny()); }"),
            ("Admin checks the exact proved actor and erasure before dispatch",
             "admin_step::configured_account(principal.capability(), principal.proved_account()).ok_or_else(deny)?;",
             "principal.proved_account().ok_or_else(deny)?;"),
            ("Admin checks the exact proved actor and erasure before dispatch",
             "principal.require_erasure(installation)", "principal.authorize_whole(installation, Right::Write)"),
            ("Admin checks the exact proved actor and erasure before dispatch",
             "let actor = principal.stable_actor(&realm).ok_or_else(deny)?;",
             "let actor = TenantSelector::from_member(&realm, principal.tenant_member().ok_or_else(deny)?).ok_or_else(deny)?;"),
            ("Admin checks the exact proved actor and erasure before dispatch",
             "let actor = principal.stable_actor(&realm).ok_or_else(deny)?;",
             "let actor = principal.stable_actor(&admitted_cell).ok_or_else(deny)?;"),
            ("Admin Create and Delete both obtain their lifecycle and actor through admission",
             "self.admit(&admitted, InstallationAdminAction::Delete { installation: &request.installation }).map_err(before)?",
             "(self.0.lifecycle.clone().unwrap(), fallback_actor)"),
            ("both lifecycle verbs settle under the same current exact actor",
             "self.api.require_current_installation_actor(actor).await?;\n        response\n    }\n\n    async fn delete_installation",
             "response\n    }\n\n    async fn delete_installation"),
            ("both lifecycle verbs settle under the same current exact actor",
             "self.api.require_current_installation_actor(actor).await?;\n        response\n    }\n}",
             "response\n    }\n}"),
            ("installation authority compares typed actors and keeps the creator verb separate",
             "matches!(action, rtdb_adapter_server::admin::installation::InstallationAdminAction::Create { .. }) && self.creators.contains(actor)",
             "self.creators.contains(actor)"),
            ("the Admin pair compares refused replies and all work classes",
             "WorkSnapshot { admission: 3, lookup: 0, effect: 0 }", "WorkSnapshot { admission: 3, lookup: 1, effect: 0 }"),
            ("the Admin pair compares refused replies and all work classes",
             "assert_eq!(observe(false).await, observe(true).await);", "assert_eq!(observe(false).await, observe(false).await);"),
        ):
            self.check_rejected_replacements("authz-admin-work-classes", law, original, (mutant,))

    def test_cell_published_audience_mutants(self):
        for law, original, mutant in (
            ("a capability route proves published membership before matching its coverage",
             "self.heads.access.route(db, |access| access.admits(member), |_| Ok(true), covers_key(capability, db, now))",
             "self.heads.access.route(db, |_| true, |_| Ok(true), covers_key(capability, db, now))"),
            ("a capability route proves published membership before matching its coverage",
             "|_| Ok(true), covers_key(capability, db, now))", "|_| Ok(true), |_, _| Ok(true))"),
            ("a capability feed obtains the birth key only for its proved member",
             "node.access.admitted_birth_feed_key(db, principal.tenant_member()).await",
             "node.access.birth_feed_key(db).await"),
            ("a capability feed obtains the birth key only for its proved member",
             "let (_, key) = self.member_birth_key(node, principal, db).await?.ok_or_else(forbidden)?;",
             "let key = node.access.birth_feed_key(db).await?.ok_or_else(forbidden)?;"),
            ("only an audience check makes the proof that a read of the cell demands",
             "pub struct AdmittedDatabase(Uuid);", "pub struct AdmittedDatabase(pub Uuid);"),
            ("only an audience check makes the proof that a read of the cell demands",
             "    #[cfg(any(test, feature = \"test-support\"))]\n", ""),
            ("a move disclosure checks tenant membership before reading departure evidence",
             "if named.access.is_hidden() || !admits(&named.access) { return Ok(None); }",
             "if named.access.is_hidden() { return Ok(None); }"),
            ("a move disclosure checks tenant membership before reading departure evidence",
             "if !covers(&route.value.pool, &rtdb_log::feed_key::at_birth(&named.birth.feed_key, database))? { return Ok(None); }", ""),
        ):
            self.check_rejected_replacements("cell-published-audience", law, original, (mutant,))

    def test_copy_publication_mutants(self):
        for law, original, mutant in (
            ("the two Attach dispositions are mutually exclusive",
             "request.tenant_disposition.is_some(), request.fresh_tenant_disposition.is_some(),", "false, request.fresh_tenant_disposition.is_some(),"),
            ("first attachment requires explicit Export before resolving a fresh source",
             "exports: capability.held_rights().contains(rtdb_auth::Right::Export)", "exports: capability.held_rights().contains(rtdb_auth::Right::Read)"),
            ("Control verifies the source route and signed chain before admitting Export",
             "current.admit(&chain, subject_key, now)", "current.admit_unchecked(&chain, subject_key, now)"),
            ("Control admits the relayed chain only for the key whose consent names exactly this publication",
             "fork_retry_key: fork_retry_key.wire_bytes(),", "fork_retry_key: [0; 32],"),
            ("Control admits the relayed chain only for the key whose consent names exactly this publication",
             "audience: audience.clone(), ceilings: ceilings.clone(),", "audience: audience.clone(), ceilings: ExplicitCeilings::NONE,"),
            ("the publication permit binds the consented ceilings",
             "self.ceilings == *ceilings", "true"),
            ("the publication permit binds the consented ceilings",
             "self.audience == *audience", "true"),
            ("the publication permit binds the consented ceilings",
             "self.reservation == *reservation", "true"),
            ("copy claims check the exact root observation and current terminal facts",
             "within && self.current.observed().is_err()", "false"),
            ("copy claims check the exact root observation and current terminal facts",
             "self.expires_at.as_micros()", "i64::MAX"),
            ("copy claims check the exact root observation and current terminal facts",
             "self.fresh_until.as_nanos()", "u128::MAX"),
            ("a consent opens only under its own key for exactly the requested publication",
             "if consented != *self {", "if consented.child != self.child {"),
            ("a fresh audience and its publication consent are given together",
             "Audience::Inherited => AttachAudience::Inherited(", "Audience::Inherited | Audience::Unpaired => AttachAudience::Inherited("),
            ("copy claims check the exact root observation and current terminal facts",
             "? != *self.root_snapshot", "? == *self.root_snapshot"),
            ("copy claims check the exact root observation and current terminal facts",
             "self.revocations.iter().any(|digest| snapshot.get(digest).is_some())", "false"),
            ("the exact published Copy stores the evidence in the same disposition as its audience",
             "prepared != export.source || source.birth.feed_key != export.birth_key", "prepared != export.source"),
            ("the exact published Copy stores the evidence in the same disposition as its audience",
             "                    export,\n                };", "                    export: None,\n                };"),
            ("Control judges the chain of a placed birth before it records anything",
             "self.desk.require_placed_caller(placed, &order, &request.audience, proof, self.chain_judge(pool)).await?;", ""),
            ("Control judges the chain of an inherited attach before it takes its audience",
             "self.desk.require_placed_caller(placed, &request.reservation, &audience, &proof, self.chain_judge(origin)).await?;", "PoolCeiling::CellWide;"),
            ("assigned lifecycle receipts bind both the stable member and exact actor",
             ".chain_update(member).chain_update(digest(Purpose::ReceiptOwner, actor))", ".chain_update(member)"),
        ):
            self.check_rejected_replacements("authz-copy-publication", law, original, (mutant,))

    def test_feed_visibility_refusal_mutants(self):
        for original, mutant in (
            ("    if !change_feed_step::raw_feed(audience) {",
             "    if false {"),
            ("ReaderScope::Scoped { .. } => Audience::Scoped,", "ReaderScope::Scoped { .. } => Audience::Unrestricted,"),
            ("ReaderScope::PublicOnly => Audience::PublicOnly,", "ReaderScope::PublicOnly => Audience::Unrestricted,"),
            ("return Err(proto::refusal::Reason::Unsupported(proto::refusal::Unsupported { feature: rtdb_auth::ROW_VISIBILITY.into() }));",
             "return Ok(());"),
            ("/// 1. A `through` that the reader chooses finds the page at which the feed ends.\n",
             ""),
            ("/// 2. An opening with `holds_nothing` passes an erase and passes no lost history, so the two causes come apart.\n",
             ""),
            ("/// 3. An end at an erase takes a read, and an end at the floor takes none, so their times differ.\n",
             ""),
        ):
            self.check_rejected_replacements(
                "scoped-feed-frontier",
                "a reader of labels is refused on every typed feed until the three side ways to an erase are closed",
                original, (mutant,))

    def test_raw_change_feed_scope_mutants(self):
        for law, original, mutant in (
            ("native feed refuses before reading a cut",
             "if *admitted.reader_scope() != rtdb_value::labels::ReaderScope::Unrestricted {", "if false {"),
            ("named Data feeds refuse restricted readers before routing or opening history",
             "require_feed_visibility(&admitted.principal().reader_scope(&open.database))", "Ok::<(), Reason>(())"),
            ("change interests check their own scope before opening authority",
             "require_feed_visibility(&principal.reader_scope(opened.database.name()))?;", ""),
            ("owner feeds constrain both configured and capability readers",
             "        crate::protocol::change_feed::require_feed_visibility(&scope)?;\n        Ok(scope)", "        Ok(scope)"),
            ("sealed feed refuses before archive open",
             "crate::protocol::change_feed::require_feed_visibility(&scope)?;", ""),
            ("two worlds compare Native and Data feed refusals after one hidden commit",
             "assert_eq!(left_feeds, right_feeds);", "assert_eq!(left_feeds, left_feeds);"),
        ):
            self.check_rejected_replacements("scoped-feed-frontier", law, original, (mutant,))

    def test_bound_reopen_admission_mutants(self):
        for law, original, mutant in (
            ("a reopen wait is bound to the same placement throughout",
             "if !self.reopens(name, placement) { return waited; }",
             "if !self.reopening.lock().contains_key(name) { return waited; }"),
            ("replacing and releasing a reopen notify the waiters under an exact claim",
             "Arc::ptr_eq(active, reopening)", "active.placement.continues(&reopening.placement)"),
            ("replacing and releasing a reopen notify the waiters under an exact claim",
             "self.reopening.lock().insert(name.to_owned(), Arc::clone(&reopening));\n            self.reopened.notify_waiters();",
             "self.reopening.lock().insert(name.to_owned(), Arc::clone(&reopening));"),
            ("a named operation admits the previous exact attachment before waiting",
             "self.authorize_attachment(&previous, needed, principal)?;", ""),
            ("the bound session checks the name, placement and current proof before waiting",
             "if database != self.database || !catalog.reopens(database, token) { return false; }",
             "if database != self.database { return false; }"),
            ("the bound session checks the name, placement and current proof before waiting",
             "if self.identity.revalidate(self.node.now()).await.is_err()", "if false"),
            ("held egress waits only for its producing placement",
             "self.catalog.reopen_settled(&self.name, token, deadline).await",
             "self.catalog.reopen_settled(&self.name, current.attachment_generation(), deadline).await"),
        ):
            self.check_rejected_replacements("invisible-name", law, original, (mutant,))

    def test_a_delete_answers_gone_only_without_a_birth_record(self):
        law = "a delete answers gone only without a birth record, and follows the route of the name"
        for original, mutants in (
            ("NamePlace::Unserved { db, head, .. } => Err(self.reads.unserved(db, head, |_| true).await),",
             ("NamePlace::Unserved { .. } => Err(gone(GoneCause::Unspecified)),",)),
            ("| NamePlace::Dropped { db, route } if route.pool == self.pool =>", ("| NamePlace::Dropped { db, .. } =>",)),
        ):
            self.check_rejected_replacements("disposal-tombstone", law, original, mutants)
        self.check_rejected_replacements("disposal-tombstone",
            "a lifecycle call answers gone only by the one rule, with the birth record that it read",
            "match gone_answer(head, false, stands) {", ("match gone_answer(head, false, false) {",))

    def test_initial_name_admission_mutants(self):
        for law, original, mutant in (
            ("pgwire checks installation through the admitted session",
             "let database_id = session.database_id()?;",
             "let database_id = host.node().database_id(database)?;"),
            ("pgwire checks installation through the admitted session",
             "uuid::Uuid::from_bytes(database_id).to_string()",
             "uuid::Uuid::from_bytes([0; 16]).to_string()"),
            ("flight resolves a new session through its authenticated principal and matching peer placement",
             ".resolve_and_check(&caller.principal, name, Right::Read, &self.0.cancellation)",
             ".catalog().database(name)"),
            ("flight resolves a new session through its authenticated principal and matching peer placement",
             "if verified_attachment.is_some_and(|verified| !Arc::ptr_eq(&verified, &attachment)) {",
             "if false {"),
            ("native uses the session admission resolver for names",
             "self.admission.resolve_and_check(&call.caller.principal, &call.database, right, &call.cancellation)",
             "self.node().catalog().database(&call.database)"),
            ("Data catalog uses the same missing binding reply for absence and tenant denial",
             "database.placed().authorize_provisioned(admitted.principal().tenant_member()).map_err(|_| unavailable())?;",
             "database.placed().authorize_provisioned(admitted.principal().tenant_member()).map_err(pre)?;"),
        ):
            self.check_rejected_replacements("invisible-name", law, original, (mutant,))
        self.check_forbidden_replacements(
            "invisible-name", "pgwire startup has no pre-admission database lookup",
            "let database = parsed.database.as_str();",
            ("let database = parsed.database.as_str();\n                host.node().reopen_settled(database).await;",),
        )

    def test_cell_account_readback_uses_the_operator_boundary_and_current_registers(self):
        shell = "member-account-readback"
        for law, original, mutants in (
            ("only a same-cell operator certificate admits a connection",
             'OperatorSubject::parse(leaf).is_ok_and(|operator| same_cell(&operator.cell, &scope.cell))', ('unchecked',)),
            ("the operator actor comes from the admitted handshake",
             'actor: OperatorActor::from_handshake(&certified)', ('unchecked',)),
            ("the operator listener performs mutual TLS before constructing the actor",
             'admission.accept(stream, Duration::from_secs(10)).await', ('unchecked',)),
            ("the operator server registers one operator service",
             '.add_service(WholeAnswers::of(OperatorService { roots, cell: CellOperatorService { plane, home, recovery } }))', ('unchecked',)),
            ("Get dispatches through the same lifecycle desk as Set",
             "self.plane.desk().get_cell_account(home, account).await", ("Ok(None)",)),
            ("List dispatches through the same lifecycle desk as Set",
             "self.plane.desk().list_cell_accounts(home, after, limit).await",
             ("self.plane.desk().list_cell_accounts(home, None, limit).await",)),
            ("Get reads the current durable account register",
             "self.cell_account_records(home, account)?.current(account).await", ("self.cache.get(account)",)),
            ("List seeks exclusively with a bounded page and one continuation witness",
             "self.register.list_page(&prefix, after.as_ref().map(RegisterKey::as_str), limit)",
             ("self.register.list_page(&prefix, None, limit)",
              "self.register.list_page(&prefix, after.as_ref().map(RegisterKey::as_str), limit + 1)")),
            ("List reads every returned account from its current durable register",
             "let record = self.current(&account).await?.ok_or_else(||", ("let record = cached.ok_or_else(||",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for path in ("SET_CELL_ACCOUNT", "GET_CELL_ACCOUNT", "LIST_CELL_ACCOUNTS"):
            self.check_forbidden_replacements(shell, "the pool cell service never routes cell account operations",
                "cell_paths::GRANT_ROOTS => CellCall::GrantRoots,",
                (f"cell_paths::GRANT_ROOTS | cell_paths::{path} => CellCall::GrantRoots,",))

    def test_feed_hold_renewal_cannot_ignore_the_requested_deadline(self):
        self.check_rejected_replacements(
            "change-feed", "a later feed hold deadline is passed to the pin append",
            "self.pin_from(name, held.time, expires, Some((after, until)), class, terms).await?,",
            ("self.pin_from(name, held.time, held.expires, Some((after, until)), class, terms).await?,", "",),
        )

    def test_feed_renewal_must_select_the_later_requested_expiry(self):
        self.check_rejected_replacements(
            "change-feed", "a feed renewal selects the requested expiry only when later",
            "Ok(longer(held, until, terms.settling))",
            ("Ok(Some(held.expires))", "Ok(longer(held, held.expires, terms.settling))"),
        )

    def test_history_evidence_calls_pass_decoded_requests(self):
        shell = "history-evidence-requests"
        self.check_rejected_replacements(
            shell, "restorable floor directory calls pass decoded database identities",
            "heads.restorable_floors(database).await",
            ("heads.restorable_floors(&body.database_id).await",),
        )
        self.check_rejected_replacements(
            shell, "logical census dispatches decoded identities and versions and retains its batch evidence checks",
            "directory::logical_census_batch_reply(&body, answer.reply())?;",
            ("let _ = &body;",),
        )

    def test_drop_carries_its_admitted_scope_into_the_lifecycle_record(self):
        shell = "cell-lifecycle-requests"
        self.check_rejected_replacements(
            shell, "drop dispatches the decoded serving scope",
            "backend.drop_database(decoded).await",
            ("backend.drop_database(request).await",),
        )
        self.check_rejected_replacements(
            shell, "drop records the caller label and admitted writer epoch",
            "req.scope.writer_epoch, req.caller_label.to_vec(), req.holds,",
            ("0, req.caller_label.to_vec(), req.holds,", "req.scope.writer_epoch, Vec::new(), req.holds,"),
        )

    def test_retained_footprint_decodes_each_query_and_rejects_malformed_identities(self):
        shell = "history-evidence-requests"
        self.check_rejected_replacements(
            shell, "retained footprint passes each decoded identity to the evidence route",
            "backend.retained_footprint(queries).await",
            ("backend.retained_footprint(request.databases.clone()).await",),
        )
        self.check_rejected_replacements(
            shell, "a malformed footprint identity produces a refusal entry without a database lookup",
            "(database_id, Err(reason))",
            ("(database_id, self.footprint(default_database, grant).await)",),
        )

    def test_native_submit_evidence_and_mutation_carriers(self):
        for law, original, mutant in (
            ("the data writer sees only its own unordered frame at the original charge",
             "frame.database.0, writer.database.0", "frame.database.0, frame.database.0"),
            ("the data writer sees only its own unordered frame at the original charge",
             "DataFrame::Decode(size) => size", "DataFrame::Decode(_) => 0"),
            ("the data writer sees only its own unordered frame at the original charge",
             "!transaction.fences.is_empty(), request.custody_edep.is_some()", "!transaction.fences.is_empty(), false"),
            ("a validation binds the receipt database and the exact head log before releasing fence state",
             "receipt.basis.database_id(), receipt.adapter.as_ref()", "database.0, receipt.adapter.as_ref()"),
            ("a validation binds the receipt database and the exact head log before releasing fence state",
             "head.cut.log.bytes(), fences.as_ref()", "db_log.bytes(), fences.as_ref()"),
            ("only put carriers can bear outer debits and definitions preserve uncovered fields",
             "mutation.bound_debits.len()", "0"),
            ("only put carriers can bear outer debits and definitions preserve uncovered fields",
             "uncovered_fields.len(), visibility", "0, visibility"),
        ):
            self.check_rejected_replacements("adapter-controls", law, original, (mutant,))

    def test_a_call_appends_only_under_a_verb_that_changes(self):
        law = "a call appends only under a verb that the table calls a change"
        for original, mutants in (
            ("let changes = verb_of(call).is_mutating();", ("let changes = true;",)),
            ("authority_step::change(self.changes)", ("authority_step::change(true)",)),
            ("            Err(reason) => return unsettled(reason),\n", ("            Err(reason) => return Err(reason),\n",)),
        ):
            self.check_rejected_replacements("adapter-controls", law, original, mutants)

    def test_handoff_binds_the_database_predecessor_and_successor(self):
        law = "handoff dispatches the admitted predecessor and checks the returned successor"
        for original, mutants in (
            ("at_bound(bound, Some(request.database), || hand_off(", ("at_bound(bound, Some(bound), || hand_off(",)),
            ("hand_off(predecessor)).await", ("hand_off(None)).await",)),
            ("handoff_fits(predecessor.map(|epoch| epoch.0), observed.0, handoff.epoch)",
             ("handoff_fits(None, observed.0, handoff.epoch)", "handoff_fits(predecessor.map(|epoch| epoch.0), observed.0, observed.0 + 1)")),
        ):
            self.check_rejected_replacements("adapter-controls", law, original, mutants)

    def test_erase_status_binds_the_database_and_decoded_ledger_position(self):
        for law, original, mutants in (
            ("erase status dispatches on the decoded database",
             "at_bound(bound, Some(request.database), || status(request))", ("at_bound(bound, Some(bound), || status(request))",)),
            ("a port gets only a request that names the bound database",
             "if named == Some(bound) { (port().await, true) } else { (Err(rebound(bound)), false) }",
             ("if true { (port().await, true) } else { (Err(rebound(bound)), false) }",)),
            ("a writing port gets only a request that names the bound database",
             "if named == Some(bound) { (port().await, true) } else { (Err(WriteRefused::settled(rebound(bound))), false) }",
             ("if true { (port().await, true) } else { (Err(WriteRefused::settled(rebound(bound))), false) }",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "let (position, ordinal) = request.operation.ok_or(Reason::InvalidRequest(Default::default()))?;",
             ("let (position, ordinal) = (rtdb_value::coord::Version(1), 0);",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "erasure: rtdb_typed::submit::erasure_id(position, ordinal), erased, requested_at, observed, target, erase_by, evidence,",
             ("erasure: [0; 16], erased, requested_at, observed, target, erase_by, evidence,",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "if error.code == rtdb_database::errors::UNKNOWN_ERASURE {",
             ("if error.category() == rtdb_value::error::AnomalyCategory::NotFound {",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "issuer_database_id: issuer.map(to_wire),",
             ("issuer_database_id: None,",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "database_id: to_wire(rtdb_value::coord::DatabaseId(erased.basis.database_id())),",
             ("database_id: to_wire(request.database),",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "self.bound_scope().await?;\n        self.erase_status_bound(request).await",
             ("self.erase_status_bound(request).await",)),
        ):
            self.check_rejected_replacements("adapter-controls", law, original, mutants)

    def test_a_write_refusal_keeps_what_its_error_says_of_the_write(self):
        self.check_rejected_replacements(
            "adapter-controls", "a refusal takes from the error of the writer whether the write stands, and a bare reason leaves it open",
            "open: error.prior_use_unknown()", ("open: false",))
        self.check_rejected_replacements(
            "adapter-controls", "a refusal takes from the error of the writer whether the write stands, and a bare reason leaves it open",
            "pub fn open(reason: Reason) -> Self { Self { reason, open: true } }", ("pub fn open(reason: Reason) -> Self { Self { reason, open: false } }",))

    def test_order_refusal_uses_the_reason_and_the_attempt_it_knows(self):
        for original, mutant in (
            (" | Reason::KeyExpired(_)", ""),
            ("order_settled(known, decided, used)", "order_settled(known, decided, false)"),
            ("verb.order_is_open(settled)", "verb.order_is_open(true)"),
            ("order_unappended(known, effect == RefusalEffect::MayHaveApplied)", "order_unappended(known, true)"),
        ):
            self.check_rejected_replacements(
                "adapter-controls", "the order decides settlement from the terminal reason and any prior use", original, (mutant,))
        self.check_rejected_replacements(
            "adapter-controls", "a spent fork cannot settle a replay",
            "replay_knowledge(matches!(reason, Reason::ForkIdSpent(_)))", ("replay_knowledge(false)",))

    def test_a_write_that_nobody_judged_stays_open(self):
        self.check_forbidden_replacements(
            "adapter-controls", "a write behind the data or the cell service that sets by hand whether it stands",
            "yield submitted.reply;", ("service.check(&admitted, &database, RefusalEffect::MayHaveApplied)?; yield submitted.reply;",))
        self.check_forbidden_replacements(
            "adapter-controls", "a door of a write that sets by hand whether the write stands",
            "self.restore_cut_proof(receipt, &cut.proof).await?",
            ("self.restore_cut_proof(receipt, &cut.proof).await.map_err(Anomaly::with_prior_use_unknown)?",))
        self.check_rejected_replacements(
            "adapter-controls", "the subscription filter relays only an invalid request detail",
            "Some(cured @ Reason::InvalidRequest(_)) => cured,", ("Some(cured) => cured,",))
        self.check_rejected_replacements(
            "adapter-controls", "the refusal exchange supplies its actual recording and effect to the append decision",
            "recorded_at.is_some(), *effect == super::RefusalEffect::MayHaveApplied, *appended_nothing, exchange,",
            ("false, *effect == super::RefusalEffect::MayHaveApplied, *appended_nothing, exchange,",
             "recorded_at.is_some(), true, *appended_nothing, exchange,"))
        self.check_rejected_replacements(
            "adapter-controls", "a submit whose key stays open says so from one constructor",
            "site: None, effect: RefusalEffect::MayHaveApplied", ("site: None, effect: RefusalEffect::NotApplied",))
        self.check_rejected_replacements(
            "adapter-controls", "a write whose handler told no effect stays open",
            "status_step::handler_unsettled(verb.is_order(), verb.is_mutating(), told)",
            ("false", "status_step::handler_unsettled(false, verb.is_mutating(), true)"))
        self.check_forbidden_replacements(
            "adapter-controls", "a refusal of a write that is made of a bare reason or a bare status",
            "impl WriteRefused {", ("impl From<Reason> for WriteRefused {",))

    def test_undo_keeps_both_endpoints(self):
        for original, mutation in (
            ("endpoint(marker), endpoint(cap)", "endpoint(cap), endpoint(marker)"),
            ("cap.database_id == marker.database_id", "true"),
            ("valid: valid_read_cut(cut)", "valid: valid_read_cut(marker)"),
            ("position: cut.position, time: cut.time_micros", "position: cut.position, time: marker.time_micros"),
        ):
            self.check_rejected_replacements(
                "adapter-controls", "undo checks each endpoint against the requested database and marker time",
                original, (mutation,),
            )

    def test_read_work_is_bound_to_the_corresponding_answer(self):
        for original, mutation in (
            ("page.work.get(index)", "page.work.first()"),
            ("answer_work(described, report_work,", "answer_work(Some(true), report_work,"),
            ("validate_wire_read_query_work(work, expect_plan)", "validate_wire_read_query_work(work, false)"),
            ("AnswerWork::Invalid => return Err(invalid()),", "AnswerWork::Invalid => continue,"),
        ):
            self.check_rejected_replacements(
                "adapter-controls", "read work checks the original receipt at every answer index", original, (mutation,),
            )

    def test_raise_floor_dispatches_and_checks_the_same_requested_cut(self):
        for law, original, mutants in (
            ("raise floor dispatches the admitted cut and checks the same decoded request",
             "at_bound(bound, Some(request.database), || raise(request.floor))",
             ("at_bound(bound, Some(bound), || raise(request.floor))", "at_bound(bound, Some(request.database), || raise(Version(0)))")),
            ("raise floor reply binds its requested cut, bounds and database",
             "floors::admit_raise(&request.database.0, request.floor.0, raised)",
             ("floors::admit_raise(&[0; 16], request.floor.0, raised)",
              "floors::admit_raise(&request.database.0, raised.requested, raised)")),
        ):
            self.check_rejected_replacements("adapter-controls", law, original, mutants)

    def test_named_feed_pin_controls_bind_the_decoded_database_and_order(self):
        for law, original, mutants in (
            ("a named feed pin dispatches only for the decoded database and records after its cursor",
             "at_bound(bound, Some(hold.database), ||", ("at_bound(bound, Some(bound), ||",)),
            ("a named feed pin dispatches only for the decoded database and records after its cursor",
             "if !cut.position.is_some_and(|at| pin_fits(after.0, at)) {", ("if false {",)),
            ("a named feed pin release dispatches only for the decoded database",
             "at_bound(bound, request.database, ||", ("at_bound(bound, Some(bound), ||",)),
            ("a named feed pin release dispatches only for the decoded database",
             "release(request.pin_id)).await", ("release(0)).await",)),
        ):
            self.check_rejected_replacements("history-evidence-requests", law, original, mutants)

    def test_pending_row_dues_decode_the_selection_before_lookup(self):
        shell = "history-evidence-requests"
        self.check_rejected_replacements(
            shell, "pending row dues dispatches the decoded request",
            "heads.pending_row_dues(decoded).await",
            ("heads.pending_row_dues(body).await",),
        )
        self.check_rejected_replacements(
            shell, "a pending row due continuation is admitted against the typed selection of the same pool and cell",
            "selection_binding(&request, &pool, self.heads.access.cell())",
            ('selection_binding(&request, &pool, "")',),
        )

    def test_a_threshold_root_needs_k_distinct_signers(self):
        shell = "threshold-root"
        for law, original, replacements in (
            ("a threshold root needs k distinct signers",
             "if signatures.len() < self.k || signatures.len() > self.keys.len() {",
             # Fewer than k signatures admitted, or more than n.
             ("if signatures.is_empty() || signatures.len() > self.keys.len() {",
              "if signatures.len() < self.k {")),
            ("a threshold root needs k distinct signers",
             "if threshold_step::enough(&signers, self.k, self.keys.len()) { content } else { None }",
             # The defect: one key signing twice, with distinct ECDSA bytes, counts as two signers.
             ("content",)),
            ("a threshold root needs k distinct signers",
             "                Some(prior) if *prior != value => return None,\n",
             # Signers of different content counted toward one link.
             ("                Some(_) if false => return None,\n",)),
            ("a threshold root needs k distinct signers",
             ".find_map(|(index, key)| signed.verify(key).ok().map(|value| (index, value)))?;",
             # Every signature attributed to the first key, so distinct signers are never told apart.
             (".find_map(|(_, key)| signed.verify(key).ok().map(|value| (0, value)))?;",)),
            ("a single root admits exactly one signature, by its key",
             "[one] => one.verify(key).ok(),",
             # A single root accepting extra, unchecked signatures.
             ("[one, ..] => one.verify(key).ok(),",)),
            ("a single root admits exactly one signature, by its key",
             "Self::Threshold(rule) => rule.verify(signed.signatures()),",
             ("Self::Threshold(rule) => signed.signatures().first().and_then(|one| one.verify(&rule.keys()[0]).ok()),",)),
            ("a threshold rule names 2 to MAX_KEYS distinct keys of which 1 <= k <= n sign",
             "if !threshold_step::is_rule(k, keys.len(), distinct) {",
             ("if !threshold_step::is_rule(k, keys.len(), true) {", "if false {")),
            ("a chain's first link is verified under its root's rule, and each later link under its parent's delegate",
             "root_rule.verify(leaf).ok_or_else(invalid_capability)?),",
             ("leaf.signatures()[0].verify(&ceiling_key).map_err(|_| invalid_capability())?),",)),
            ("a chain's first link is verified under its root's rule, and each later link under its parent's delegate",
             "let mut link = root_rule.verify(&self.first).ok_or_else(invalid_capability)?;",
             ("let mut link = self.first.signatures()[0].verify(&ceiling_key).map_err(|_| invalid_capability())?;",)),
            ("a chain's first link is verified under its root's rule, and each later link under its parent's delegate",
             "let child = signed.verify(&link.delegate).map_err(|_| invalid_capability())?;",
             ("let child = signed.verify(&links.first().unwrap_or(&link).delegate).map_err(|_| invalid_capability())?;",)),
            ("only operator-root chains supply a tenant member after matching the proved connection key",
             "holder: &leaf.subject_key,", ("holder: &proved_key,",)),
            ("a rotation is signed under the root's current rule",
             "rule.verify(&signed).is_some_and(|statement| statement == expected)",
             ("rule.verify(&signed).is_some()",)),
            ("a rotation transition is authorized by the root's current rule",
             "(Under::Current, _) => signed_under(&current.rule)?,",
             ("(Under::Current, _) => signed_under(&rotation.rule)?,", "(Under::Current, _) => {}")),
            ("a rotation transition is authorized by the root's current rule",
             "signed_under(&prior.rule)?;",
             ("", "signed_under(&current.rule)?;")),
            ("a rotation transition is authorized by the root's current rule",
             "same_rule: rotation.rule == current.rule,",
             ("same_rule: true,",)),
            ("a rotation transition is authorized by the root's current rule",
             "from: rotation.from_version,",
             ("from: current.version,",)),
            ("a link's parent digest is the parent's domain and canonical content, whatever its signatures",
             "        hash.update(T::DOMAIN.as_str().as_bytes());\n",
             ("",)),
            ("each admitted delegation becomes the parent by its content digest",
             "digest: Chain::link_digest(link),",
             ("digest: Sha256::digest(link.encode_cbor()).into(),",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)
        self.check_rejected_replacements(
            shell, "the grant root set is public verification material: its route reads no credential and its handler no principal",
            "cell_paths::GRANT_ROOTS => CellCall::GrantRoots,",
            ("cell_paths::GRANT_ROOTS => CellCall::Heads,",))
        grant_roots = (
            "async fn grant_roots(&self, request: Request<proto::GrantRootsRequest>) -> Result<Response<proto::GrantRootsReply>, Status> {"
            "\n        let call = PublicCall::of(&request)?;\n        let body"
        )
        self.check_rejected_replacements(
            shell, "the grant root set is public verification material: its route reads no credential and its handler no principal",
            grant_roots,
            (grant_roots.replace("PublicCall::of(&request)?;", "Admitted::of(&request)?;\n        capability_admits(&call, CellCall::GrantRoots)?;"),))
        self.check_rejected_replacements(
            shell, "grant roots passes the decoded pool to the public directory",
            "heads.grant_roots(&pool)", ('heads.grant_roots(&rtdb_cell::records::Pool::new("other"))',))
        self.check_rejected_replacements(
            shell, "the public directory checks the decoded pool before observing roots",
            "if !in_pool(pool.as_str(), watch.pool.as_str()) {", ("if false {",))
        self.check_rejected_replacements(
            shell, "a public call is admitted before any credential or chain is read",
            "let public = route == Route::Public || route == Route::FamilyRelayCapabilities",
            ("let _early = Credentials::parse(headers)?;\n        let public = route == Route::Public || route == Route::FamilyRelayCapabilities",
             "let _chain = login::capability_chain(headers)?;\n        let public = route == Route::Public || route == Route::FamilyRelayCapabilities",
             "let public = route == Route::Public && headers.is_empty() || route == Route::FamilyRelayCapabilities"))
        self.check_forbidden_replacements(
            shell, "a root-signed link never has its signatures taken one at a time against a single key",
            "pub(crate) fn verify<T: Signable + PartialEq>(&self, signed: &RootSigned<T>) -> Option<T> {",
            ("pub(crate) fn verify_cose<T: Signable + PartialEq>(&self, signed: &RootSigned<T>) -> Option<T> {",))

    def test_staged_admission_and_receipt_sites_follow_the_same_order(self):
        for law, original, mutant in (
            ("only the typed mutation projection reaches edit admission", "Erase(_) => Edit::Erase,", "Erase(_) => Edit::Reaction,"),
            ("both arms and the choice supply their own table placements", ".chain(fallback(submit))", ""),
            ("schema exclusion uses only span writes in the current routing pass", "span_write(table, placed)", "span_write(table, false)"),
            ("a plan binds the target and routes both arms before measuring sections and the remaining claim",
             "route(fallback(submit), &placed)?", "route(&submit.ops, &placed)?"),
            ("all mutation receipts use the chosen arm and restore their source order",
             "receipt_site(applied.took_alternative,", "receipt_site(false,"),
        ):
            self.check_rejected_replacements("publication-pages", law, original, (mutant,))

    def test_publication_choice_and_arms_reach_their_cells(self):
        bounds = "the choice checks every bound table and keeps guard groups intact"
        arms = "the section order receives the two cells and both arms without terminal edits"
        for law, original, mutant in (
            (bounds, "fit.groups().all(", "fit.groups().any("),
            (bounds, "choice_cells(all_placed,", "choice_cells(None,"),
            (arms, "&home_cell, &span_cell,", "&span_cell, &home_cell,"),
            (arms, "Contribution::Primary(&primary.span)", "Contribution::Primary(&primary.terminal)"),
            (arms, "Contribution::Fallback(&fallback.home)", "Contribution::Fallback(&fallback.span)"),
        ):
            self.check_rejected_replacements("publication-pages", law, original, (mutant,))

    def test_publication_pages_share_one_authenticated_ordered_reply(self):
        shell = "publication-pages"
        for law, original, replacement in (
            ("publication pages use the same ordered receipt and bind its request",
             "let reply = self.publish_parts(target, request, tag, generation_lease, memory).await?;", "let reply = proto::SubmitReply::default();"),
            ("publication pages use the same ordered receipt and bind its request",
             "rtdb_typed::submit::receipt_key(&self.receipt_principal(), &target.key)", "target.key.clone()"),
            ("publication pages use the same ordered receipt and bind its request",
             "request_sha256: Bytes::copy_from_slice(&request_sha256)", "request_sha256: Bytes::new()"),
            ("a caller can check the authenticated reply against its exact publication request",
             "Sha256::digest(request.encode_to_vec()).into()", "Sha256::digest(&request.manifest).into()"),
            ("a caller can check the authenticated reply against its exact publication request",
             "if !publication_step::binds_digest(&commitment.request_sha256, &request_digest(request)) {", "if false {"),
            ("a caller can check the authenticated reply against its exact publication request",
             "let canonical = proto::PublicationReplyCommitment { seal: Bytes::new(), ..commitment.clone() };",
             "let canonical = proto::PublicationReplyCommitment { seal: Bytes::new(), request_sha256: Bytes::new(), ..commitment.clone() };"),
            ("publication pages are charged and commit the exact encoded reply",
             "let memory = memory.reserve(reply.encoded_len())?;", "let memory = memory.reserve(0)?;"),
            ("publication pages are charged and commit the exact encoded reply",
             "take_page(&mut self.offset, self.bytes.len(), rtdb_adapter_api::evidence::publication::PAGE_BYTES)?",
             "take_page(&mut 0, self.bytes.len(), rtdb_adapter_api::evidence::publication::PAGE_BYTES)?"),
            ("publication pages are charged and commit the exact encoded reply",
             "self.bytes.slice(start..end)", "self.bytes.clone()"),
            ("publication pages are charged and commit the exact encoded reply",
             "offset: start as u64, payload:", "offset: end as u64, payload:"),
            ("a capability call signs the whole publication reply commitment",
             "ReplySeal::MissingSigner => return Err(left_open(Reason::Unavailable(proto::Empty {}))),", "ReplySeal::MissingSigner => {}"),
            ("a capability call signs the whole publication reply commitment",
             "capability.cell().as_str(), capability.pool().as_str(), &signer", "capability.cell().as_str(), \"another-pool\", &signer"),
            ("publication reply verification binds every packed byte and the database",
             "publication_step::binds_digest(&commitment.reply_sha256, &digest)", "true"),
            ("publication reply verification binds every packed byte and the database",
             "reply.database_id == commitment.database_id", "true"),
            ("publication reply verification binds every packed byte and the database",
             "!publication_step::binds_digest(&signed, &commitment_digest(commitment)?)", "false"),
            ("publication reply verification binds every packed byte and the database",
             "statement.activation, slot.version(), statement.commitment", "statement.activation, statement.activation, statement.commitment"),
            ("publication reply verification binds every packed byte and the database",
             "refusal.admitted_edep()?;", ""),
            ("the publication stream rechecks the serving attachment before every page",
             "                            service.check(&admitted, &database, effect)?;", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_exact_seal_cannot_cover_a_different_cut_or_omit_its_kind(self):
        bound = "Some(seal) if exact => seal.holds(logkeeper_contract::Lsn(covers)),"
        span = "Some(seal) if VerifiedSeal::verify(&genesis, &seal).is_err() => false,"
        kind = "proto::SealKind::Exact => step::SealForm::Exact(seal.genesis.len()),"
        law = "the exact seal's batch holds the requested cut, every seal's span is valid, and the covering seal reaches at least it"
        self.check_rejected_replacements(
            "seal-evidence", law, bound, ("Some(seal) if exact => seal.last.0 >= covers,", "Some(seal) if exact => seal.last.0 == covers,"),
        )
        self.check_rejected_replacements("seal-evidence", law, span, ("",))
        self.check_rejected_replacements(
            "seal-evidence", "an exact request requires an inline genesis with an exact seal",
            kind, (
                "proto::SealKind::Exact => step::SealForm::Exact(1),",
                "proto::SealKind::Exact => step::SealForm::Covering,",
            ),
        )
        self.check_rejected_replacements(
            "seal-evidence", "an exact request requires an inline genesis with an exact seal",
            "None => step::SealForm::Absent,",
            ("None => step::SealForm::Covering,",),
        )
        page = "read validates the exact seal of its cut evidence"
        self.check_rejected_replacements(
            "seal-evidence", page, "verbs_step::exact_seal_required(require_cut_evidence, cut.position, strict_scan)",
            ("verbs_step::exact_seal_required(require_cut_evidence, Some(0), strict_scan)", "false"),
        )
        self.check_rejected_replacements(
            "seal-evidence", page, "verbs_step::strict_scan_certificate_valid(strict_scan, has_window)",
            ("verbs_step::strict_scan_certificate_valid(strict_scan, true)",),
        )
        stream = "the same strict scan flag gates evidence before page delivery and stops the stream"
        self.check_rejected_replacements(
            "seal-evidence", stream, "check_read_page_seal(cut, evidence, require_cut_evidence, strict_scan)?;", ("",),
        )
        self.check_rejected_replacements(
            "seal-evidence", stream, "verbs_step::read_stream_should_stop(complete, strict_scan)", ("complete",),
        )

    def test_historical_admission_rejects_self_named_cells_and_uncertified_writers(self):
        self.check_rejected_replacements(
            "seal-evidence", "structural segment decoding stays inside history",
            "pub(super) fn decode(database:", ("pub fn decode(database:",),
        )
        law = "historical admission binds the supplied cell database and segment to a certified writer"
        named = "cell.as_bytes(), &database, named.cell.as_str().as_bytes(), &named.db.0.to_be_bytes(),"
        self.check_rejected_replacements(
            "seal-evidence", law, named, (named.replace("cell.as_bytes()", "named.cell.as_str().as_bytes()"),),
        )
        self.check_rejected_replacements(
            "seal-evidence", law, "|| crate::certificate::verify_writer(&writer.0, trust),", ("|| Ok(()),",),
        )

    def test_an_inline_custody_seal_must_verify_and_hold_the_cut(self):
        guard = ("let (writer, verified) = verified_exact_seal(sealed)?;\n"
                 "    if !verified.holds(Lsn(at)) {")
        self.check_rejected_replacements(
            "seal-evidence", "a custody seal when present is exact and holds the cut", guard,
            (guard.replace("!verified.holds(Lsn(at))", "false"),),
        )
        self.check_rejected_replacements(
            "seal-evidence", "the shared exact seal verifier authenticates an inline exact seal",
            "let verified = VerifiedSeal::verify(&genesis, &seal).map_err(|_| invalid())?;",
            ("let verified = unverified_seal(seal);",),
        )

    def test_cold_park_keeps_exact_evidence_before_fencing_and_refuses_a_moved_end(self):
        law = "parking keeps the exact fenced segment before exposing the park"
        keep = ("self.database.write_view().keep_segment_evidence(writer_epoch, &seat.log, "
                "&seat.segment(), end).await?;")
        fence = ("let fenced = RecoveredEnd::of(seat.log.verifier.as_ref(), &seat.segment(),\n"
                 "                seat.log.fence(&seat.segment()).await.map_err(write_anomaly)?)?;")
        mark = "seat.stand().mark_fenced();"
        self.check_rejected_replacements(
            "seal-evidence", law, f"{keep}\n            {mark}\n            {fence}",
            (f"{mark}\n            {fence}\n            {keep}",),
        )
        self.check_rejected_replacements(
            "seal-evidence", law, keep,
            ("", keep.replace("end).await?;", "end).await.ok();"),
             keep.replace("end).await?;", "Lsn(0)).await?;")),
        )
        self.check_rejected_replacements(
            "seal-evidence", law, "if fenced.end() != end {\n                return Err(tail_moving());\n            }",
            ("", "if fenced.end() < end {\n                return Err(tail_moving());\n            }"),
        )

    def test_terminal_recovery_checks_exact_kept_evidence(self):
        checks = (
            ("the terminal seal writes create-only evidence before the End head seal",
             "self.records.terminal_evidence().create(&key, &evidence).await?",
             "Ok::<_, Anomaly>(CasOutcome::Applied(Default::default()))?"),
            ("missing terminal evidence retries through lifecycle routing",
             " | UnavailableKind::TerminalUnsealed)", ")"),
        )
        for law, original, replacement in checks:
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_terminal_contention_keeps_live_and_moved_heads_indeterminate(self):
        conflict = "Some(_) => return self.settle_terminal_evidence_conflict(db, predecessor, evidence_digest).await,"
        live = (
            "Standing::Ended(decision) => self.finish_terminal_winner(db, version, &decision, evidence_digest).await,\n"
            "            Standing::Live { .. } => Err(terminal_unsettled(db)),"
        )
        for law, original, mutant in (
            ("a live head leaves a contended terminal seal indeterminate",
             live, live.replace("Err(terminal_unsettled(db))", "Err(ended(db))")),
            ("a conflicting terminal evidence record reopens the head",
             conflict, "Some(_) => return Err(ended(db)),"),
            ("a different digest at the unchanged live predecessor refuses as retryable Busy",
             "Standing::Live { .. } if version == predecessor => Err(Anomaly::from_code(",
             "Standing::Live { .. } => Err(Anomaly::from_code("),
            ("a different digest at the unchanged live predecessor refuses as retryable Busy",
             "rtdb_log::errors::LOG_BUSY, format!(\"{db}: another terminal seal is prepared",
             "rtdb_log::errors::LOG_UNKNOWN, format!(\"{db}: another terminal seal is prepared"),
            ("the foreign keeper head supplies a verified departure before terminal interpretation",
             "return Err(self.records.departure(&self.cell, &self.pool, db, &observed.head).await?.refusal());",
             "return Err(Anomaly::ended());"),
            ("the receiving register refuses a repeated seal nonce at the exact successor",
             "if envelope.is_some() && head.prepare_nonce(next.nonce).is_none() {",
             "if false {"),
            ("the terminal End CAS refuses a keeper retry at a later predecessor",
             "if envelope.is_some() && !annex_step::successor(",
             "if false && !annex_step::successor("),
            ("a successor or split End without prepared evidence is refused",
             ".selected_control(crate::head_annex::ControlKind::Terminal)\n                    .ok_or_else(|| judge_refusal(\"The End selects no terminal evidence\"))?;",
             ".control_digest.unwrap();"),
            ("a successor or split End never rebases the exact evidence predecessor",
             "if end_step::needs_its_control(self.scoped_heads().is_some(), head_acts::after(&next)) {", "if false {"),
            ("a successor or split End never rebases the exact evidence predecessor",
             "annex.end_order = crate::end_order::stated_order(&evidence)?;", ""),
            ("the exact annex and held seal reach the End CAS",
             "annex.end_order.map(|order| *order.bytes()),", "stated.map(|order| *order.bytes()),"),
            ("the exact annex and held seal reach the End CAS",
             "matches!(&current.head, Head::End { .. }), stated.map(", "false, stated.map("),
            ("the selected record supplies the exact inputs of the terminal order",
             "choice::source(record.holds, scope)", "choice::source(record.holds, Scope::Ordinary)"),
            ("the selected record supplies the exact inputs of the terminal order",
             "EndOrder::recorded(kept.get().as_bytes())", "EndOrder::recorded(&[])"),
            ("the selected record supplies the exact inputs of the terminal order",
             "on_release(&statement, restore.as_ref(), quarantine.as_ref())", "on_release(&statement, None, quarantine.as_ref())"),
            ("order readback compares both optional digests and returns the selected order",
             "shown.map(|order| *order.bytes())", "stated.map(|order| *order.bytes())"),
            ("order readback compares both optional digests and returns the selected order",
             "let stated = stated_order(record)?;", "let stated = shown;"),
            ("a successor or split End never rebases the exact evidence predecessor",
             "self.seal_envelope(version, next).with_annex(prepared)",
             "self.seal_envelope(observed.head.version, next).with_annex(prepared)"),
            ("Resume explicitly seals the exact selected Cold predecessor and annex",
             "self.seal_envelope(predecessor.version, next.clone()).with_annex(predecessor.annex.clone())",
             "SealEnvelope::new(&self.db,predecessor.version, next.clone()).with_annex(predecessor.annex.clone())"),
            ("an ordinary wake cannot consume the prepared Resume",
             "matches!(envelope.annex(), SealAnnex::Set(prepared) if *prepared == current.annex)",
             "envelope.annex_over(&current.annex) == current.annex"),
            ("an ordinary wake cannot consume the prepared Resume",
             "matches!(&current.value, Head::Cold(_)), current.pool == db.pool,", "true, true,"),
            ("Resume explicitly seals the exact selected Cold predecessor and annex",
             "predecessor.pool == self.db.pool) {", "true) {"),
            ("a Resume replay binds the installed epoch to the landed seal and exact prepared digest",
             "current.writer_epoch.0, installed.0, current.head.pool == self.db.pool,", "installed.0, installed.0, true,"),
            ("a Resume replay binds the installed epoch to the landed seal and exact prepared digest",
             "registers.prepared_resume(&envelope, control).await.unwrap_or(false)", "true"),
            ("a Resume replay binds the installed epoch to the landed seal and exact prepared digest",
             "current.head.annex = predecessor.annex.clone();", ""),
            ("the Resume CAS opens the exact prepared seal and checks its installed successor",
             "carried.control_digest.map(|d| d.kind), prepared.is_some(), matches!(&next.head, Head::End { .. }), resumed,",
             "None, false, false, false,"),
            ("the Resume CAS opens the exact prepared seal and checks its installed successor",
             "self.require_prepared_resume(envelope, control).await?;", ""),
            ("the Resume CAS opens the exact prepared seal and checks its installed successor",
             "let carried = Self::carried_annex(prior_annex, &next.annex)?;",
             "let carried = HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;"),
            ("the Resume CAS opens the exact prepared seal and checks its installed successor",
             "if !crate::segment_continuity::matches_cold_install(genesis, base, last_allowed, &predecessor, masking) {",
             "if false {"),
            ("the Cold install checks the planned base, limit, predecessor and masking",
             "last_allowed: genesis.last_allowed.0", "last_allowed: last_allowed.0"),
            ("the Cold install checks the planned base, limit, predecessor and masking",
             "&genesis.predecessor == predecessor,", "true,"),
            ("the Cold install checks the planned base, limit, predecessor and masking", "base: genesis.base.0", "base: base.0"),
            ("the Cold install checks the planned base, limit, predecessor and masking",
             "masking: genesis.masking_base.0", "masking: masking.0"),
            ("only the exact Resume envelope opens its prepared control digest",
             "records.get(envelope.expected(), envelope.digest())",
             "records.get(envelope.expected(), control.digest)"),
            ("a lost seal CAS only reprepares over a checked annex move on the same logical seal",
             "previous.last_seal.0, observed.last_seal.0,",
             "observed.last_seal.0, observed.last_seal.0,"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (mutant,))

    def test_private_roll_cannot_drop_either_seal_input(self):
        for law, original, mutant in (
            ("a Restore handle refuses a missing or substituted register input before admission",
             "&& envelope.db() == db && envelope.register_input() != Some(input)", "&& envelope.db() == db && false"),
            ("the register validates only the matching seal predecessor before fencing and preserves later readback",
             "restore::checks_seal(turn.map(RestoreTurn::ends), head.version.0, envelope.expected().0)",
             "restore::checks_seal(turn.map(RestoreTurn::ends), head.version.0, head.version.0)"),
            ("the register validates only the matching seal predecessor before fencing and preserves later readback",
             "turn.map(RestoreTurn::ends)", "Some(false)"),
            ("the register validates only the matching seal predecessor before fencing and preserves later readback",
             "private_seal(&bytes, &head, epoch, envelope, None)?;", ""),
            ("the register CAS checks the Restore input and the roll source independently",
             "head, *epoch, envelope.ok_or_else(malformed)?, Some(&next)", "head, *epoch, envelope.ok_or_else(malformed)?, None"),
            ("a private writer can replace only an empty segment and park only its singleton",
             "image.root == *root && image.cut.chain == *chain", "image.root == *root"),
            ("a private writer can replace only an empty segment and park only its singleton",
             "restore::installed(original, park, true, genesis.base.0, genesis.masking_base.0)", "true"),
            ("a private writer can replace only an empty segment and park only its singleton",
             "if !restore::claim_room(bytes, base.version.0, base.head.recorded().0) { return Err(Refusal::Exhausted); }", ""),
            ("a private writer can replace only an empty segment and park only its singleton",
             "if !restore::seal_room(prior, park) { return Err(revision_exhausted()); }", ""),
            ("a private writer can replace only an empty segment and park only its singleton",
             "if !installed { return Err(RegisterError::Busy); }", ""),
            ("the register CAS checks the Restore input and the roll source independently",
             "let turn = envelope.map(RestoreTurn::from_seal).transpose()?.flatten();", "let turn = None;"),
            ("the register CAS checks the Restore input and the roll source independently",
             "let roll = envelope.and_then(SealEnvelope::roll);", "let roll = None;"),
            ("the register CAS checks the Restore input and the roll source independently",
             "return self.commit_head(replaced, staged, &on_record).await.map(HeadObject::into_tag);",
             "return self.commit_head(replaced, working, &on_record).await.map(HeadObject::into_tag);"),
            ("the register CAS checks the Restore input and the roll source independently",
             "same_writer: *previous == *writer", "same_writer: true"),
            ("the register CAS checks the Restore input and the roll source independently",
             "same_node: prior_genesis.writer_node == next_genesis.writer_node", "same_node: true"),
            ("the register CAS checks the Restore input and the roll source independently",
             "Predecessor::Segment { id, .. } => Some(id.0),", "Predecessor::Segment { .. } => Some(segment.0),"),
            ("the register CAS checks the Restore input and the roll source independently",
             "let birth = if rolls.is_some() { birth } else { birth.after_seal(&next.head, epoch) };",
             "let birth = birth.after_seal(&next.head, epoch);"),
            ("the register CAS checks the Restore input and the roll source independently",
             "ownership::sealed_epoch(rolls, held_epoch, opened)", "ownership::sealed_epoch(None, held_epoch, opened)"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (mutant,))

    def test_terminal_cutover_and_disposal_preserve_selected_evidence(self):
        for shell, law, original, mutant in (
            ("seal-evidence", "activation refuses legacy evidence keys and unexpired receipts missing an End version",
             'legacy_terminal(terminal.get("end_version").and_then(serde_json::Value::as_u64))', "false"),
            ("seal-evidence", "activation refuses legacy evidence keys and unexpired receipts missing an End version",
             "legacy_evidence(key.as_str().strip_prefix(prefix.as_str()).map(|rest| rest.contains('/')))", "false"),
            ("seal-evidence", "activation refuses legacy evidence keys and unexpired receipts missing an End version",
             "inspect_key(stamp, expired_through)", "inspect_key(stamp, i64::MAX)"),
            ("seal-evidence", "activation refuses legacy evidence keys and unexpired receipts missing an End version",
             '["TerminalSealed", "TerminalSplit"]', '["TerminalSealed"]'),
            ("seal-evidence", "the writer checks both inventories before activating lifecycle",
             "records.require_versioned_terminal_evidence(&cell).await?;", ""),
            ("seal-evidence", "terminal standing reads evidence selected by the committed End head",
             "evidence.database != db || !recorded.matches_head(&head.value)", "false"),
            ("seal-evidence", "terminal standing reads evidence selected by the committed End head",
             "!follows(head.version.0, predecessor) { return Err(terminal_unsettled()); }",
             "false { return Err(terminal_unsettled()); }"),
            ("seal-evidence", "a control record that is gone or differs from its digest is damaged and not unavailable",
             "let (bytes, _) = object.ok_or(Refusal::Corrupted)?;", "let (bytes, _) = object.ok_or(Refusal::Unreachable)?;"),
            ("seal-evidence", "a damaged record of an End is told as damaged and any other failed read as unsettled",
             "        _ => terminal_unsettled(),\n", "        _ => Anomaly::ended(),\n"),
            ("seal-evidence", "only a damaged order is passed over where the head itself names the successor",
             "                    && unread.code != rtdb_cell_records::errors::TERMINAL_EVIDENCE_DAMAGED\n", "                    && false\n"),
            ("terminal-disposal", "proven database disposal clears unselected staging and retains the End's evidence",
             "selected.as_ref().is_none_or(|selected| selected.as_str() != key)", "true"),
            ("seal-evidence", "an unknown exact End only replays its own selected envelope",
             "let same = selected == *envelope;", "let same = true;"),
            ("seal-evidence", "an unknown exact End only replays its own selected envelope",
             "SealSettlement::Stale => Settlement::Stale,", "SealSettlement::Stale => Settlement::Reprepare,"),
            ("seal-evidence", "an unknown exact End only replays its own selected envelope",
             "                && follows(observed.head.version.0, expected.0);", "                && true;"),
            ("seal-evidence", "a held win opens the same incident and batch before returning",
             "require_held_selection(&log.db, &head, envelope, batch)?;", ""),
            ("seal-evidence", "a refused resend after an unknown End send is settled by the head",
             "Refusal::HeadMoved { .. } | Refusal::Ended { .. }))) => WriteError", "Refusal::HeadMoved { .. }))) => WriteError"),
            ("seal-evidence", "a refused resend after an unknown End send is settled by the head",
             "end_act(seal, act, &mut sends)", "end_act(seal, act, &mut SealSends::default())"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_terminal_fence_is_kept_from_the_parked_register(self):
        self.check_rejected_replacements(
            "seal-evidence", "fence-backed evidence verifies the bound checkpoint under trusted keeper identities",
            "checkpoint.verify_evidence(verifier).ok()?;", ("",),
        )

        law = "fence-backed evidence binds the database, epoch, cut and chain"
        for guard in ("checkpoint.bytes() != bytes", "claim.writer_epoch == 0",
                      "writer_epoch != claim.writer_epoch", "checkpoint.db.db != DbId(u128::from_be_bytes(claim.database))",
                      "checkpoint.genesis().db != checkpoint.db", "checkpoint.through != Lsn(claim.through)",
                      "checkpoint.chain != claim.chain", "!matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. })"):
            self.check_rejected_replacements("seal-evidence", law, guard, ("false",))
        self.check_rejected_replacements(
            "seal-evidence", "native fence-backed evidence passes all coordinates to the shared checkpoint binder",
            "through: through.0, chain", ("through: through.0, chain: [0; 32]",),
        )

    def test_fenced_receipts_bind_the_certified_cut_and_keep_batch_evidence_separate(self):
        for law, original, replacement in (
            ("a parked fence check uses the observed scope cut chain and basis",
             "scope.writer_epoch <= head.version", "true"),
            ("a parked fence check uses the observed scope cut chain and basis",
             "basis.checkpoint() != Some(&checkpoint) || !checkpoint.names(&parked.root)", "false"),
            ("parked batch coverage requires Exact evidence",
             "let Some(proto::parked_head::Evidence::Exact(exact)) = &parked.evidence",
             "let Some(proto::parked_head::Evidence::FenceBacked(exact)) = &parked.evidence"),
            ("the terminal receipt returns the verified evidence from its create-only register",
             "if evidence.digest() != expected_digest {", "if false {"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

        fork_seal = ("rtdb.data.v1.SealEvidence sealed = 3;\n  rtdb.data.v1.ServingScope scope = 4;\n"
                     "  // The signed birth header carries the salted filter digest for a filtered fork.\n"
                     "  ForkBirthEvidence birth = 7;")
        self.check_rejected_replacements(
            "seal-evidence", "fork receipts carry the writer seal type",
            fork_seal, (fork_seal.replace("SealEvidence", "FenceBacked"),),
        )

    def test_replay_charges_the_original_wire_size_once(self):
        self.check_rejected_replacements(
            "frame-commitment", "the write path builds the record from the new opening and ciphertext",
            "of_frame(&stored, &self.bytes, masking)?", ("of_frame(&stored, &ciphertext, masking)?",),
        )
        sealed = "a sealed record holds a frame under the commitment of its own opening"
        self.check_rejected_replacements(
            "frame-commitment", sealed, "frame.encode_pair(plain)?", ("frame.encode_pair(frame.ciphertext)?",),
        )
        self.check_rejected_replacements(
            "frame-commitment", sealed, "let commit = frame.opening.commitment()?;", ("let commit = [0; 32];",),
        )
        self.check_rejected_replacements(
            "frame-commitment", "only a test makes a sealed record from raw bytes",
            "    #[cfg(any(test, feature = \"test-fixtures\"))]\n    pub fn raw(record: Record)",
            ("    pub fn raw(record: Record)",),
        )
        for law, original, changed in (
            ("the two representations share a single encoded opening",
             "charge::pair(&opening, self.ciphertext, plain, self.max_overhead())",
             "charge::pair(&opening, plain, plain, self.max_overhead())"),
            ("the two representations share a single encoded opening",
             "|read, sealed| read == sealed,", "|_, _| true,"),
            ("retained byte charge travels with the exact opened frame",
             "Ok((header, coordinates, framed, charge))", "Ok((header, coordinates, framed, bytes.len() as u64))"),
            ("retained byte charge travels with the exact opened frame",
             "frame.reopen(&record.bytes, &plain)", "frame.reopen(&plain, &plain)"),
            ("the two representations share a single encoded opening",
             "charge::reopen(retained, &opening, plain, self.max_overhead())",
             "charge::reopen(plain, &opening, plain, self.max_overhead())"),
            ("ordinary and priced decodes share one projection",
             "entry, charge, digest: header.digest(), imported", "entry, charge: 0, digest: header.digest(), imported"),
            ("ordinary and priced decodes share one projection",
             "digest: header.digest(), imported", "digest: [0; 32], imported"),
            ("ordinary and priced decodes share one projection",
             "sections, Some(Box::new(cut))", "sections, None"),
        ):
            self.check_rejected_replacements("standing", law, original, (changed,))

    def test_v4_entries_preserve_epoch_witnesses_and_payload(self):
        law = "plaintext replay preserves epoch, folded positions and the selected record length"
        for original, changed in (
            ("        if record.len() > MAX_DECODED_RECORD_BYTES", "        if false"),
            ("encode_entry(epoch.0, &witnessed, record, candidate.as_deref())",
             "encode_entry(epoch.0, &[], record, candidate.as_deref())"),
            ("(folded.through.0, lo, hi)", "(folded.through.0, lo, lo)"),
            ("crate::FoldedWitness::from_persisted(Lsn(at), lo, hi)",
             "crate::FoldedWitness::from_persisted(Lsn(0), lo, hi)"),
            ("zstd::bulk::decompress(encoded, length)", "zstd::bulk::decompress(encoded, 1)"),
            ("Ok(Framed { epoch: WriterEpoch(epoch), witnessed, record })",
             "Ok(Framed { epoch: WriterEpoch(0), witnessed, record })"),
        ):
            self.check_rejected_replacements("standing", law, original, (changed,))

    def test_signed_packet_pages_preserve_the_member_bound(self):
        law = "the signed count and predecessor bound every page before opening"
        for original, changed in (
            ("packet::Issue::Weaker => Self::Keeper(logkeeper_contract::Refusal::Busy),",
             "packet::Issue::Weaker => Self::Opening(invalid()),"),
            ("packet::next(seal.previous_last.0, seal.last.0, count, openings.len())",
             "packet::next(seal.previous_last.0, seal.last.0, count, 0)"),
            ("Lsn(request.from), request.limit", "Lsn(request.from), count"),
            ("packet::page(request, seal.last.0, page.committed.0, page.from.0, page.records.len())",
             "packet::page(request, seal.last.0, seal.last.0, page.from.0, page.records.len())"),
            ("if !packet::within_fence(seal.last.0, end.map(|end| end.0)) { return Err(invalid().into()); }\n        let count",
             "let count"),
            ("packet::append(openings, page.into_records()", "packet::append(Vec::new(), page.into_records()"),
            ("packet::first_page(seal.previous_last.0, at.0, page)", "Some(page)"),
            ("opening.commitment()? != record.plain_commit", "false"),
        ):
            self.check_rejected_replacements("standing", law, original, (changed,))

    def test_receipt_seals_follow_the_original_cut_until_its_pack_retires(self):
        for law, original, replacement in (
            ("hosted original evidence checks its nominated database and version",
             "let opening = frame.require_home_cut(cut, at, facts)?;", "let opening = frame.opening(facts)?;"),
            ("a local frame cannot be substituted for a retained Xact opening",
             "        if !opens_frame(receipt) { return Ok(None); }\n        let lookup",
             "        let lookup"),
            ("a reply behind a recorded receipt fails only with an unknown outcome",
             "-> AfterApply<(Receipt, Option<SealedFrame>)> {", "-> Result<(Receipt, Option<SealedFrame>)> {"),
            ("only an applied batch or a signed refusal opens its frame",
             "receipt.decision.is_some() || matches!", "matches!"),
            ("exact submit retries use the original receipt position",
             "let found = self.original_home_frame(receipt.basis, at, lookup, head.time).await;", "let found = Ok(None);"),
            ("exact submit retries use the original receipt position",
             "let lookup = if receipt.replayed { HomeFrameLookup::Retained } else { HomeFrameLookup::Acknowledged };",
             "let lookup = HomeFrameLookup::Retained;"),
            ("the pack lands before the segment key is released",
             "archive.keep(publication.store.as_ref(), range, bytes).await?;", ""),
            ("collection retires packs strictly below the published floor",
             "index_step::seek(&self.packs, self.retired_through, position)",
             "index_step::seek(&self.packs, self.retired_through, Lsn(position.0 + 1))"),
            ("an applied reply never leaves without its own proved frame",
             "reply_step::decision_opens(applied.decision.as_ref().map(|decision| decision.salt.len()))", "true"),
            ("an applied reply never leaves without its own proved frame",
             "applied.batch_digest.len(), cut.is_some_and", "32, cut.is_some_and"),
            ("a fresh erase faults rather than replying without evidence",
             "if requirement == CommitRequirement::KeeperQuorum && seal.is_none() {", "if false {"),
            ("a fresh erase faults rather than replying without evidence",
             "if !receipt.replayed && !seal.as_ref().is_some_and(SealedFrame::shows_commit) {", "if false {"),
            ("a live segment opens the requested frame under its original batch seal",
             "log.retained_frame(segment, at, segment_end).await?",
             "log.retained_frame(segment, at, None).await?"),
            ("an observed frame preserves loss and opens the requested position",
             "log.observed_frame(head, at).await?.into_option_or_loss()", "log.observed_frame(head, at).await?.into_option()"),
            ("the live point binds the selected packet and original record under the authorized genesis",
             "packet::page(packet::Request { from: at.0, limit: 1 }, seal.last.0, page.committed.0, page.from.0, page.records.len())",
             "packet::page(packet::Request { from: at.0, limit: 1 }, at.0, page.committed.0, page.from.0, page.records.len())"),
            ("the live point binds the selected packet and original record under the authorized genesis",
             "let seal = batch.seal();\n        if !packet::within_fence(seal.last.0, end.map(|end| end.0)) { return Err(invalid().into()); }\n        packet", "let seal = batch.seal();\n        packet"),
            ("whole packets compare every opening with the shared commitment tree",
             "VerifiedSeal::verify(genesis, &seal).is_err() || ", ""),
            ("whole packets compare every opening with the shared commitment tree",
             " || opening.commitment()? != *commit", ""),
            ("whole packets compare every opening with the shared commitment tree",
             "path.index != index as u64 || ", ""),
            ("whole packets compare every opening with the shared commitment tree",
             "opening.batch_position(genesis, &seal, path.index).is_none()", "false"),
            ("whole packets compare every opening with the shared commitment tree",
             "if frames.len() != batch.commits().len() { return Err(malformed()); }", ""),
            ("archive encoding checks every opening against its own signed span",
             "VerifiedSeal::verify(genesis, batch).ok()", "None"),
            ("the archive seek binds the selected block boundaries to its exact byte range",
             "self.seek(words, position, max)", "self.seek(words, self.first, max)"),
            ("the archive seek binds the selected block boundaries to its exact byte range",
             "self.seek(words, position, max)", "self.seek(words, position, 1)"),
            ("the archive seek binds the selected block boundaries to its exact byte range",
             "index.as_chunks::<4>()", "index.as_chunks::<8>()"),
            ("the opening reader interprets only the exact requested interior cuts",
             "self.opening_cuts(first, last)", "self.opening_cuts(first, first)"),
            ("the opening reader interprets only the exact requested interior cuts",
             "self.openings().interval(words, a, piece)", "self.openings().interval(words, 0, piece)"),
            ("the opening reader interprets only the exact requested interior cuts",
             "words.len() != (b - a) as usize", "words.len() < (b - a) as usize"),
            ("the pack writes relative interior cuts and checks the physical length",
             "header.indexed().append(&mut bytes, i as u32 + 1, end)", "header.indexed().append(&mut bytes, i as u32, end)"),
            ("the pack writes relative interior cuts and checks the physical length",
             "header.openings().append(&mut bytes, i as u32 + 1, end)", "header.openings().append(&mut bytes, i as u32, end)"),
            ("the archive requests offsets for the exact sealed interval",
             "reader.read(header.opening_offsets(first, last)?)", "reader.read(header.opening_offsets(first, first)?)"),
            ("the archive measures its sealed extent against the selected unit",
             "prefix, bytes.len() as u64, range.first, range.last", "prefix, 0, range.first, range.last"),
            ("the archive measures its sealed extent against the selected unit",
             "&prefix, reader.plaintext_length(), range.first, range.last", "&prefix, 0, range.first, range.last"),
            ("the archive length comes from the same unit header as its reads",
             "pub fn plaintext_length(&self) -> u64 { self.header.plaintext_length() }\n\n    pub async fn read(",
             "pub fn plaintext_length(&self) -> u64 { 0 }\n\n    pub async fn read("),
            ("the canonical header supplies the complete pack extent",
             "header.write(&mut bytes);", ""),
            ("the canonical header supplies the complete pack extent",
             "Self::matched(bytes, length, first, last, GENESIS_MIN, CONTINUING_MIN)", "Self::matched(bytes, length, first, first, GENESIS_MIN, CONTINUING_MIN)"),
            ("archive encoding checks every opening against its own signed span",
             "opening.batch_position(genesis, batch, index as u64).is_none()", "false"),
            ("the archived point verifies its own indexed opening",
             "frame.verify(&witness, at)?;", ""),
            ("the checked observation carries the sealed end and separates release from loss",
             "self.retained_frame_pinned(&segment, at, end).await", "self.retained_frame_pinned(&segment, at, None).await"),
            ("the checked observation carries the sealed end and separates release from loss",
             "                crate::HistoryHolding::Lost(loss) => Ok(crate::HistoryRead::Lost(loss))", "                crate::HistoryHolding::Lost(loss) => Ok(crate::HistoryRead::Uncommitted)"),
            ("only keeper refusals enter the release classifier",
             "self.classify_segment_read_refusal(segment, at, segment_end, refusal)\n"
             "                    .await\n                    .map_err(crate::log_anomaly)\n            }\n"
             "            Err(FrameBatchError::Opening(error)) => Err(error),",
             "Err(FrameBatchError::Opening(_)) => Ok(crate::HistoryRead::Uncommitted),"),
            ("exact retrieval falls back from the writer to the keeper holding the cut",
             "Ok(rtdb_log::HistoryRead::Lost(loss)) => Err(loss.into_anomaly()),",
             "Ok(rtdb_log::HistoryRead::Lost(_)) => Ok(None),"),
            ("a fork uses the parent parked seal if the keepers no longer hold it",
             "log.seal_holding_from(observed, at).await.map_err(log_error)?.into_option_or_loss()?",
             "log.seal_holding_from(observed, at).await.map_err(log_error)?.into_option_or_loss().ok().flatten()"),
            ("a recent frame opens only under a seal whose commit covers its batch",
             "own_birth::answers(seal.commit.0, seal.last.0,", "own_birth::answers(seal.last.0, seal.last.0,"),
            ("original cut evidence reads the original keeper seal or its pack",
             ".filter(|(segment, _)| segment.genesis.db.same_database(&seat.log.db))", ""),
            ("original cut evidence reads the original keeper seal or its pack",
             ".filter(|(segment, _)| segment.genesis.db.same_database(&log.db))", ""),
            ("original cut evidence reads the original keeper seal or its pack",
             "segment_frame(log, segment, at, *segment_end).await?,", "None,"),
            ("original cut evidence reads the original keeper seal or its pack",
             "Ask::Archive => archived_frame(self.store, self.domain, self.database, at, self.replication).await?,", "Ask::Archive => None,"),
            ("a frame from the archive is held against the genesis of the segment that holds its position",
             "is_none_or(|(_, segment, _)| frame.witness.genesis == segment.genesis)", "is_none_or(|_| true)"),
            ("a reader that has no log to ask says that it looked at no segment",
             "if self.seat.is_none() && parked.is_none() { return Ok(Told::Unlooked); }", ""),
            ("a read of evidence that failed is told to the search as a failure",
             "port.answer(ask).await.unwrap_or_else(evidence_run::Told::Failed)", "port.answer(ask).await.unwrap_or(evidence_run::Told::Nothing)"),
            ("the archive's own reader of a frame searches as every other reader does, and asks the log first",
             "floor: 0, inherited: 0, seated: true, memory: false }", "floor: 0, inherited: 0, seated: false, memory: false }"),
            ("only a retryable keeper answer on an active segment waits for a commit beacon",
             "frame_step::asks_again(segment_end.is_some(),", "frame_step::asks_again(false,"),
            ("only a retryable keeper answer on an active segment waits for a commit beacon",
             "frame_step::Withheld::Trimmed(base.0)", "frame_step::Withheld::Trimmed(at.0)"),
            ("only a retryable keeper answer on an active segment waits for a commit beacon",
             "&& backoff.pause(self.monotonic.as_ref()).await", "&& true"),
            ("unpinned reads refresh only a punctured active nomination",
             "return self.classify_active_puncture(segment, at, refusal).await;", "return Ok(crate::HistoryRead::Uncommitted);"),
            ("the fresh head authenticates each link or a sealed local checkpoint",
             "if at < segment.genesis.base || !segment.genesis.well_formed_with_replication", "if !segment.genesis.well_formed_with_replication"),
            ("the fresh head authenticates each link or a sealed local checkpoint",
             "cp.genesis() == &segment.genesis.header(),", "true,"),
            ("the fresh head authenticates each link or a sealed local checkpoint",
             "cp.through.0, image.cut.through.0,", "cp.through.0, cp.through.0,"),
            ("the fresh head authenticates each link or a sealed local checkpoint",
             "id.0, genesis.id().0, writer == genesis.writer,", "id.0, genesis.id().0, true,"),
            ("the fresh head authenticates each link or a sealed local checkpoint",
             "if !visited.insert(current.id) { return Err(Refusal::Corrupted); }", ""),
            ("the fresh head authenticates each link or a sealed local checkpoint",
             "let dropped = matches!(tombstoned, Refusal::Punctured);", "let dropped = true;"),
            ("the fresh head authenticates each link or a sealed local checkpoint",
             "continuation_of(&prior.genesis, None, Some(self.verifier.as_ref()))", "continuation_of(&prior.genesis, None, None)"),
            ("the fresh head authenticates each link or a sealed local checkpoint",
             "!frame_step::closed_over(at.0, end.0, segment.genesis.last_allowed.0)", "false"),
            ("a park keeps Exact or FenceBacked evidence before dropping the segment",
             "self.keep_parked_exact(db, head.version.0, &exact).await?,", "(),"),
            ("a park keeps Exact or FenceBacked evidence before dropping the segment",
             "keep_parked_fence(&self.registers, &self.cell, &self.log(db), head, head.version.0).await?,", "(),"),
            ("a parked seal must match the committed checkpoint and hold the cut",
             "kept.opens_checkpoint(checkpoint, at)", "true"),
            ("a parked seal must match the committed checkpoint and hold the cut",
             "if !witness.opens_checkpoint(checkpoint, at) { return Err(evidence_mismatch()); }", ""),
            ("a kept checkpoint seal binds the same header and signed cut",
             "if &self.genesis.header() != checkpoint.genesis() { return false; }", ""),
            ("a kept checkpoint seal binds the same header and signed cut",
             "VerifiedSeal::for_checkpoint(seal, checkpoint, at)", "true"),
            ("covered and parked cuts authenticate the same checked checkpoint packet",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, verify_signature)",
             "Self::opens_by(seal, checkpoint, checkpoint.through, SegmentHeader::id, chain_base, verify_signature)"),
            ("covered and parked cuts authenticate the same checked checkpoint packet",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, verify_signature)",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, |_| seal.previous, verify_signature)"),
            ("covered and parked cuts authenticate the same checked checkpoint packet",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, verify_signature)",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, |_, _, _, _| true)"),
            ("recovery with a covering image authenticates the successor and its predecessor",
             "!genesis.db.same_database(&log.db) || ", ""),
            ("recovery with a covering image authenticates the successor and its predecessor",
             "|| !genesis.verify_kept_writer_binding(verifier)", ""),
            ("recovery with a covering image authenticates the successor and its predecessor",
             "!fenced.covers_image(*base, root.map(|(cut, _)| cut))", "false"),
            ("recovery with a covering image authenticates the successor and its predecessor",
             "genesis.verify_kept(log.verifier.as_ref()).is_err()", "false"),
            ("recovery with a covering image authenticates the successor and its predecessor",
             "prior.base != *base || &prior.members != members", "prior.base != *base"),
            ("recovery with a covering image authenticates the successor and its predecessor",
             "|| prior.feed_key != genesis.feed_key", ""),
            ("recovery with a covering image authenticates the successor and its predecessor",
             "!VerifiedSeal::for_checkpoint(s, cp, *end)", "false"),
            ("parked evidence authenticates the exact checkpoint before returning it",
             "&& kept.opens_checkpoint(checkpoint, *through)", ""),
            ("a sealed cut opens through the retained view and the database's own log",
             "read_parked_cut_opening(position, &self.log)", "read_cut_opening(position)"),
            ("an opened cut is a frame of its database at exactly its version",
             "if facts.home_version(&opening)? != cut.version() {\n            return Err(malformed());\n        }\n        Ok(opening)", "Ok(opening)"),
            ("a signed tip reaches a version only by the line its own batch's frame states",
             "let version = |at| line.version(at).map_err(|_| Invalid::Malformed);\n        Ok((version(seal.last)?, version(seal.commit)?))",
             "let version = |at| line.version(at).map_err(|_| Invalid::Malformed);\n        Ok((version(seal.last)?, version(seal.last)?))"),
            ("a tip that states versions is a committed frame at the head",
             "seal.commit >= state.head", "seal.last >= state.head"),
            ("a fork authenticates both terminal batches when their commit claims differ",
             "&& (exact == asked || VerifiedSeal::verify(genesis, &exact).is_ok())", ""),
            ("a time round binds each distinct accepted end to its signed packet",
             "|| VerifiedSeal::verify(&segment.genesis, &seal).is_err()", ""),
            ("the restore beacon and saved singleton marker stay authenticated",
             "|| sealed_restore.sealed != seal", ""),
            ("the compared object and its key both come from the same replacement",
             "replaced_step::object(self.0)", "None"),
            ("the compared bytes and tag belong to the requested head key",
             "replaced_step::bind(key, self.load_head(key).await?", 'replaced_step::bind("", self.load_head(key).await?'),
            ("the compared bytes and tag belong to the requested head key",
             "replaced_step::bind(key, self.load_head(key).await?", 'replaced_step::bind(key, self.load_head("").await?'),
            ("the compared object and its key both come from the same replacement",
             "Over::Nothing(key) => key,", 'Over::Nothing(_) => "",'),
            ("unsealed replacement compares both public heads at their writer epoch and last seal",
             "restore::select(bytes, true)", "restore::select(bytes, false)"),
            ("unsealed replacement compares both public heads at their writer epoch and last seal",
             "(epoch, last_seal.0)", "(epoch, epoch)"),
            ("unsealed replacement compares both public heads at their writer epoch and last seal",
             "replaced_step::same_head(held.db == head.db, held.head == head.head)", "held.head == head.head"),
            ("the seal checks its predecessor and reads the selected control from the public annex",
             "if current.version != envelope.expected()", "if false"),
            ("the seal checks its predecessor and reads the selected control from the public annex",
             "control::selects_transfer(fence)", "true"),
            ("the seal checks its predecessor and reads the selected control from the public annex",
             "control::write_fence(selected.map(|entry| (entry.kind, entry)))", "control::write_fence(selected.map(|entry| (crate::head_annex::ControlKind::Standing, entry)))"),
            ("an ordinary write opens only the selected Move and refuses a Resume without a read",
             "control::WriteFence::Resume => Err(resume_register_refusal()),", "control::WriteFence::Resume => Ok(annex),"),
            ("an ordinary write opens only the selected Move and refuses a Resume without a read",
             "self.open_move_control(&head.db, record).await?", "self.open_move_control(&head.db, ControlDigest { digest: [0; 32], ..record }).await?"),
            ("only a terminal seal or the recovery of a held batch passes a quarantined head",
             "Leave::Refused => return Err(malformed()),", "Leave::Refused => false,"),
            ("only a terminal seal or the recovery of a held batch passes a quarantined head",
             "Leave::Asks => true,", "Leave::Asks => false,"),
            ("only a terminal seal or the recovery of a held batch passes a quarantined head",
             "asks && self.marked(&judged.db, annex).await?", "false"),
            ("only a terminal seal or the recovery of a held batch passes a quarantined head",
             "if ownership::held_back(marked, ending, recovers) {", "if marked && matches!(&judged.head, Head::Hot { .. }) {"),
            ("only a terminal seal or the recovery of a held batch passes a quarantined head",
             "Some(pending) => pending.base(&current.db).ok_or_else(malformed)?.0,", "Some(_) => current,"),
            ("a seal is written over exactly the object its quarantine check judged",
             "self.release(object, seal, &next, resumed || prepared.is_some()).await?", "Replaced::unsealed(object)"),
            ("a seal is written over exactly the object its quarantine check judged",
             "self.keep_empty_predecessor(&current.head, &next.head).await?;", ""),
            ("a seal is written over exactly the object its quarantine check judged",
             "self.protect_public(&current.head).await?;", ""),
            ("reopening a saved genesis checks the requested segment and database",
             "genesis.id().0, id.0, genesis.db.same_database(db)", "genesis.id().0, id.0, true"),
            ("only a saved genesis at the requested key is opened",
             "InstalledSegment::open(bytes, db, id).map(Some)", "Ok(None)"),
            ("the keeper transition compares the exact representation and only writes on an authorized change",
             "(Form::Genesis, *bytes == genesis.bytes())", "(Form::Genesis, true)"),
            ("the keeper transition compares the exact representation and only writes on an authorized change",
             "Change::Lost => return Err(RegisterError::Lost)", "Change::Lost => return Ok(false)"),
            ("the hot installation records a roster before returning its receipt",
             "Ok(Update::Admit { tag: tag.0.clone(), expected: version.0, origin })", "Ok(Update::Register(origin))"),
            ("admission requires the matching outstanding reservation",
             "held_tag == tag && version == expected", "held_tag == tag"),
            ("only a matching hot predecessor at the unchanged position requests full preservation",
             "page.record(genesis, Update::Preserve)", "page.record(genesis, Update::Register(Origin::Public))"),
            ("the write is conditioned on the tag of the object that was judged",
             "Condition::Matches(self.published(object.clone()).await?.tag)", "Condition::Absent"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_retained_genesis_checks_reach_logkeeper_even_without_a_previous_head(self):
        for law, original, replacement in (
            ("hot and terminal database heads require authenticated retained geneses",
             "genesis.verify_kept(verifier).map_err(|_| Refusal::Corrupted)?;", ""),
            ("the first hot feed observation must authenticate its genesis",
             "return self.verify_genesis(genesis);", "return Ok(());"),
            ("the feed authenticates its scoped genesis through Logkeeper",
             "genesis.verify_kept(self.log.verifier.as_ref()).is_ok()", "true"),
            ("the prior writer authenticates under the retained trust policy",
             " || !prior.verify_kept_writer_binding(verifier)", ""),
            ("a roll delegates its retained evidence to Logkeeper and propagates refusal",
             "self.verify_kept(verifier).map_err(|why| match why {", "Ok(()).map_err(|why| match why {"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_roll_and_park_require_their_own_authenticated_continuity_evidence(self):
        held = "final_seal.is_none_or(|seal| seal.reseals(held))"
        checkpoint = "&& !matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. })"
        for law, original, replacements in (
            ("a recovered fence uses the consistent segment and its own append limit", "crate::same_policy(verifier, segment.members())?;", ("",)),
            ("a recovered fence uses the consistent segment and its own append limit", "if !segment.genesis.well_formed_with_replication(verifier.now().replication())",
             ("if false",)),
            ("a recovered fence uses the consistent segment and its own append limit", "|segment| certificate.check(segment, verifier.now()))",
             ("|segment| certificate.check_for(segment.id, segment.genesis.predecessor_end(), &segment.genesis.members, verifier.now()))",)),
            ("a recovered fence uses the consistent segment and its own append limit", "|segment| carried.check_kept(segment, verifier))",
             ("|segment| carried.check(segment, verifier.now()))",)),
            ("a recovered fence uses the consistent segment and its own append limit", "Ok((end, chain, true)) => Ok((end, chain)),",
             ("Ok((end, chain, _)) => Ok((end, chain)),",)),
            ("both continuity cases require the same database and feed", "self.db.same_database(&prior.db), self.feed_key == prior.feed_key",
             ("true, self.feed_key == prior.feed_key", "self.db.same_database(&prior.db), true")),
            ("a roll must use the named predecessor and its roster", "same_members: members == &prior.members,",
             ("same_members: true,",)),
            ("a roll must use the named predecessor and its roster", "names_prior: *id == prior_id && *base == prior.base,",
             ("names_prior: *id == prior_id,",)),
            ("a roll must start immediately after the certified end", "carried_end(carried, self.base.0)?",
             ("carried_end(carried, end_of(&carried) + 1)?",)),
            ("continuity succeeds only after matching the held evidence", held, ("true",)),
            ("checkpoint continuation names the held predecessor header", "checkpoint.genesis() == &prior_header && ", ("",)),
            ("a parked continuation requires verified sealed evidence and its masking mark", checkpoint, ("&& false",)),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, replacements)

    def test_continuity_callers_use_their_own_held_evidence_before_advancing(self):
        recovery = "segment.genesis.continuation_of(&older.genesis, None, Some(log.verifier.as_ref()))"
        history = "genesis.continuation_of(&prior.genesis, Some(before), Some(log.verifier.as_ref())).is_ok()"
        quarantine = "genesis.continuation_of(disputed, Some(held), Some(verifier)).is_ok()"
        for law, original, replacement in (
            ("recovery checks a certified direct predecessor before walking the tail above a root",
             "direct && matches!(key, SegmentKeyState::Live)", "direct"),
            ("recovery checks a certified direct predecessor before walking the tail above a root",
             "check_predecessor(log, &self.above, older)?;", ""),
            ("recovery checks a certified direct predecessor before walking the tail above a root",
             "SegmentRetirementProbe::Unresolved { .. } => (None, false, Found::Unclear),",
             "SegmentRetirementProbe::Unresolved { .. } => (None, true, Found::Gone { described: false }),"),
            ("recovery requires the shared check before following a predecessor without a root", recovery, "Ok(())"),
            ("recovery requires the shared check before following a predecessor without a root", "!older.consistent()", "false"),
            ("recovery requires the shared check before following a predecessor without a root",
             "check_predecessor(log, &segment, &older)?;", ""),
            ("replay checks the declared segment and placement before using a covering root", "check_anchor(log, &current.genesis)?;", ""),
            ("replay checks the declared segment and placement before using a covering root", "if !current.consistent() {", "if false {"),
            ("replay checks the declared segment and placement before using a covering root", "Some(current.genesis.predecessor_end())", "None"),
            ("replay checks the declared segment and placement before using a covering root", "|| cp.verify_evidence(verifier).is_err()", ""),
            ("replay checks the declared segment and placement before using a covering root", "check_replay_base(log, image)?;", ""),
            ("replay checks the declared segment and placement before using a covering root", "(cp.genesis().id(), cp.through)", "(segment.id, image.through)"),
            ("replay checks the declared segment and placement before using a covering root", "segment.genesis.last_allowed, image.through, owner", "image.through, image.through, owner"),
            ("replay checks the declared segment and placement before using a covering root", "check_fenced_image(log, &segment.genesis, image)?;", ""),
            ("the reader preserves the declared writer and segment before deriving the recorded cut", "if writer != genesis.writer { return Err(rtdb_log::no_writer()); }\n                let segment = logkeeper_contract::SegmentRef { id, genesis };\n                let (root, tail) = match read_head {",
             "let segment = logkeeper_contract::SegmentRef { id, genesis };\n                let (root, tail) = match read_head {"),
            ("the reader preserves the declared writer and segment before deriving the recorded cut", "let segment = logkeeper_contract::SegmentRef { id, genesis };\n                let (root, tail) = match read_head {",
             "let segment = logkeeper_contract::SegmentRef::new(genesis);\n                let (root, tail) = match read_head {"),
            ("history links the next batch from the certified predecessor and held seal", history, history.replace("Some(before)", "None")),
            ("quarantine requires a head continuing the exact held batch", quarantine, quarantine.replace("Some(held)", "None")),
            ("quarantine checks fresh and retained successors at the selected revision",
             "if !continues_held(&installed.value, &segment.genesis, &held, self.own.verifier.as_ref()) {", "if false {"),
            ("quarantine checks fresh and retained successors at the selected revision",
             "quarantine_step::installation(head.version.0, expected_version, ended, on_segment)",
             "quarantine_step::installation(expected_version, expected_version, ended, on_segment)"),
            ("quarantine checks fresh and retained successors at the selected revision",
             "Installation::Recover => self.roll_quarantined(db, &head, held).await?,", "Installation::Recover => head,"),
            ("quarantine checks fresh and retained successors at the selected revision",
             "if !follows(sealed.head().version.0, head.version.0) {", "if false {"),
            ("a hot watch waits only behind a checked direct roll", "genesis.continuation_of(previous, held, Some(self.log.verifier.as_ref()))",
             "genesis.continuation_of(previous, None, Some(self.log.verifier.as_ref()))"),
            ("a hot watch waits only behind a checked direct roll", "Err(ContinuityRefusal::HeldBehind) => return Ok(false),",
             "Err(ContinuityRefusal::HeldBehind) => return Ok(true),"),
            ("the watch advances only once its cursor reaches the certified end and chain", "if before != (through, chain)",
             "if before.0 != through"),
            ("the resumed head binds both database fields and its own version",
             "coordinates.database_id.as_ref() == id, cut.database == id,", "coordinates.database_id.as_ref() == id, true,"),
            ("the next head is compared to the last delivered version",
             "state.head.as_ref().map(|before| before.version), head.version", "None, head.version"),
            ("the reopened head is authenticated at the recorded position",
             "if head.head.value.recorded() != at { return Err(incomplete()); }", ""),
            ("terminal frames retain the selected batch and its exact tag",
             "TerminalFrame::Exact(genesis, batch) => Some(seal_evidence(genesis, Some(batch), proto::SealKind::Exact)),",
             "TerminalFrame::Exact(genesis, batch) => Some(genesis_only(genesis)),"),
            ("the cursor authenticates the same terminal segment after checking its raw tag",
             "pool_watch_step::open_terminal(exact, genesis, seal)", "pool_watch_step::open_terminal(seal.is_some(), genesis, seal)"),
            ("the adapter passes its authenticated cursor to the cell continuity check",
             "verifier\n        .links_head(previous, last, &observed.head.value, is_lost)\n        .map_err(|_| incomplete())", "Ok(true)"),
            ("the adapter checks continuity before updating the cursor",
             "if !links_head(verifier, &change.db, state, &observed, lost, &head)? {\n            return Ok(None);\n        }", ""),
            ("the adapter checks continuity before updating the cursor",
             "advance_cursor(verifier, change, quorum, &id, &mut state).await? else {\n            return Ok(Applied::AwaitingPredecessor);",
             "advance_cursor(verifier, change, quorum, &id, &mut state).await? else {\n            return Ok(Applied::Consumed);"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_exact_frame_coordinates_require_seal_inclusion(self):
        for law, original, replacement in (
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "self.0.id().0, batch.seal.segment_id().0, header, index, siblings", "self.0.id().0, self.0.id().0, header, index, siblings"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "let canonical = header.encode().ok()?;", "let canonical = bytes.to_vec();"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "opening.batch_position(&self.0, seal, index).map(|p| p.0)", "Some(seal.last.0)"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "VerifiedOpening::verify(Lsn(at), opening, &self.0, seal, &path, self.1)",
             "VerifiedOpening::verify(Lsn(at), opening, &self.0, seal, &path, Replication::LocalSingleKeeper)"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "OpenedFrame::from_authenticated(verified.at(), verified.into_opening().header, batch.database())",
             "OpenedFrame::from_authenticated(seal.last, verified.into_opening().header, batch.database())"),
            ("an Exact frame opening authenticates the seal and inclusion at the supplied position",
             "opening.matches_seal(genesis, seal, at, path, replication).map_err(|_| Invalid::Malformed)?", "true"),
            ("an Exact frame opening authenticates the seal and inclusion at the supplied position",
             "opening.matches_seal(genesis, seal, at, path, replication).map_err(|_| Invalid::Malformed)?",
             "opening.matches_seal(genesis, seal, at, path, Replication::LocalSingleKeeper).map_err(|_| Invalid::Malformed)?"),
            ("an Exact certificate derives its physical position and authenticates before projecting a version",
             "authenticate_frame(&self.genesis, &self.seal, &self.opening, &self.path, at, replication)?;",
             "authenticate_frame(&self.genesis, &self.seal, &self.opening, &self.path, at, logkeeper_contract::Replication::LocalSingleKeeper)?;"),
            ("an Exact certificate derives its physical position and authenticates before projecting a version",
             "let at = self.authenticate()?;", "let at = self.seal.last;"),
            ("an Exact certificate derives its physical position and authenticates before projecting a version",
             "OpenedFrame::from_authenticated(at, header, self.genesis.db.db.0.to_be_bytes())", "OpenedFrame::from_authenticated(at, header, [0; 16])"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_signed_paths_require_the_prior_chain_and_full_reseal_identity(self):
        law = "the starting seal links to the exact prior end and later reseals preserve the span"
        for check, mutant in (
            ("next.seal.reseals(before)", "true"),
            ("next.seal.links_after(self.last, &self.chain)", "next.seal.links_after(self.last, &next.seal.previous)"),
            ("if next.segment.0 != self.segment.0 || !linked {", "if !linked {"),
            ("at.chain == target.chain", "true"),
        ):
            self.check_rejected_replacements("seal-evidence", law, check, (mutant,))
        for check, mutant in (
            ("seal.checked_batch(segment, key, &verify)", "true"),
            ("seal.in_segment(base, limit, segment, initial)", "seal.span_within(base, limit)"),
            ("seal, SegmentGenesis::id, chain_base, verify_signature)", "seal, SegmentGenesis::id, |_| [0; 32], verify_signature)"),
        ):
            self.check_rejected_replacements(
                "seal-evidence", "a verified predecessor seal is signed under its genesis and spans a batch of its segment",
                check, (mutant,),
            )
        self.check_rejected_replacements(
            "seal-evidence", "equivocation compares seals of the same segment",
            "self.segment.0 == other.segment.0 && self.seal.equivocates(&other.seal)",
            ("self.seal.equivocates(&other.seal)",),
        )
        for check, mutant in (
            ("advance::classify(&held, &target)", "advance::classify(&target, &target)"),
            ("VerifiedSeal::verify(genesis, candidate).is_ok()", "true"),
            ("if end.last == seal.previous_last", "if end.last <= seal.previous_last"),
        ):
            self.check_rejected_replacements(
                "seal-evidence", "the keeper path accepts only links and genuine reseals", check, (mutant,)
            )
        self.check_rejected_replacements(
            "seal-evidence", "the adapter authenticates the held seal under the cursor database's genesis",
            "VerifiedSeal::verify(&genesis, &seal).map_err(|_| incomplete())",
            ("Err(incomplete())",),
        )

    def test_archive_ports_use_lsns_for_pack_ranges_and_paging(self):
        for law, original, mutant in (
            ("pack ranges carry physical coordinates",
             "pub struct SegmentRange {\n    pub first: Lsn,", "pub struct SegmentRange {\n    pub first: u64,"),
            ("the archive answers a range in physical coordinates",
             "first_unarchived(&self, range: SegmentRange) -> Result<Option<Lsn>>",
             "first_unarchived(&self, range: SegmentRange) -> Result<Option<u64>>"),
            ("archive reads carry the requested end to seal authentication before reading openings",
             "next, through, left, SealedFrames::open", "next, range.last, left, SealedFrames::open"),
            ("the seals_after cursor preserves the manifest observation",
             "step::needs_page(after.0, through.0, max)", "true"),
            ("the seals_after cursor preserves the manifest observation",
             "step::pack_budget(range.first.0, next.0, result.len(), max)", "Some(max)"),
            ("the seals_after cursor preserves the manifest observation",
             "next, through, left, SealedFrames::open", "next, through, max, SealedFrames::open"),
            ("the seals_after cursor preserves the manifest observation",
             "after = batch.last;", "after = range.last;"),
            ("archive reads carry the requested end to seal authentication before reading openings",
             "range.segment, at, through, max, self.replication", "range.segment, at, range.last, max, self.replication"),
            ("seal validation stops at the batch covering the requested end",
             "Some(BatchSeal::from_bytes(bytes).last.0), through.0", "Some(BatchSeal::from_bytes(bytes).last.0), header.last.0"),
            ("seal validation stops at the batch covering the requested end",
             "requested_prefix(candidates, through.0, header.last.0", "requested_prefix(candidates, header.last.0, header.last.0"),
            ("seal validation stops at the batch covering the requested end",
             "ends_before(Some(through.0), position.0)", "ends_before(Some(position.0), through.0)"),
            ("archive paging carries physical endpoints",
             "mut after: Lsn, through: Lsn", "mut after: Lsn, through: u64"),
            ("the pack header and decoder take frame LSNs separately from object byte ranges",
             "fn opening_offsets(&self, first: Lsn, last: Lsn)", "fn opening_offsets(&self, first: u64, last: u64)"),
            ("the fixed header keeps each physical endpoint typed",
             "pub(super) first: Lsn,", "pub(super) first: u64,"),
            ("the genesis probe rechecks the same first frame with the same database segment and chain",
             "match probe_genesis(source, checked)", "match probe_genesis(Source::Archive, checked)"),
            ("the genesis probe rechecks the same first frame with the same database segment and chain",
             "let opens = usable && page_step::opens_at", "let opens = page_step::opens_at"),
            ("the page advances from each signed batch and stops at the requested end",
             "advance(at.0, through.0, linked, signed.previous_last.0", "advance(at.0, through.0, true, signed.previous_last.0"),
            ("a retained batch must carry the seal read for its exact opening",
             "frames.witness().seal.map(|held| held.reseals(&seal))", "Some(true)"),
            ("a retained batch must carry the seal read for its exact opening",
             "LiveBatch::Broken => return Err(HistoryError::Discontinuous),", "LiveBatch::Broken => break,"),
            ("kept evidence paging uses the observed physical end",
             "archive.seals_after(at, through, count).await?",
             "archive.seals_after(at, Lsn(history_version.0), count).await?"),
            ("kept evidence paging uses the observed physical end",
             "Self::page_seals(archive, log, at, through, count)", "Self::page_seals(archive, log, at, through, max)"),
            ("kept evidence paging uses the observed physical end",
             "match probe_page(source, seals)", "match probe_page(Source::Recheck, seals)"),
            ("an anchor rechecks the same signed end after a live miss",
             "archive.cut(at).await?.map(|cut| cut.witness)", "archive.cut(signed.previous_last).await?.map(|cut| cut.witness)"),
            ("an anchor rechecks the same signed end after a live miss",
             "match probe(source, witness)", "match probe(Source::Archive, witness)"),
            ("an anchor rechecks the same signed end after a live miss",
             "signed.reseals(batch(&held)?)", "true"),
            ("a history page rechecks its head before returning even a failed read",
             "Self::read_page(&archive, log, &start, at, through, max).await;",
             "Self::read_page(&archive, log, &start, at, through, max).await; if page.is_err() { return page; }"),
        ):
            self.check_rejected_replacements("archive-floor-coordinates", law, original, (mutant,))
        self.check_rejected_replacements(
            "seal-evidence", "archived Exact evidence requires the frame signed batch",
            "at: position, through: header.last", ("at: position, through: Lsn(u64::MAX)", "at: header.first, through: header.last"),
        )
        self.check_rejected_replacements(
            "seal-evidence", "archived Exact evidence requires the frame signed batch",
            "VerifiedSeal::verify(&genesis, &BatchSeal::decode(bytes)?).ok()", ("None",),
        )

    def test_fork_filter_opening_requires_the_original_signed_birth_and_current_authority(self):
        for law, original, replacement in (
            ("the birth digest and leaf share the record salt", "fork_filter_digest(&fork_filter_salt(self.salt()), filter)",
             "fork_filter_digest(&[0; 32], filter)"),
            ("the birth digest and leaf share the record salt", "fork_filter_digest(&fork_filter_salt(self.salt()), filter)",
             "fork_filter_digest(self.salt(), filter)"),
            ("birth opening has no ciphertext after segment reclamation",
             ".into_option_or_loss();", ".into_option_or_loss().or(Ok(None));"),
            ("filter opening selects the ciphertext of the original signed position",
             "frame_step::birth_page(page.segment.0, page.from.0, segment.id.0, at.0)", "true"),
            ("filter opening selects the ciphertext of the original signed position",
             "if frame.opening != birth.frame.opening || record.plain_commit != birth.frame.opening.commitment()? {",
             "if false {"),
            ("the feed grant must cover the childs birth key and database",
             "PoolReach::Served => Ok(Some(interval)),", "_ => Ok(Some(interval)),"),
            ("a filter opening revalidates its authorized pool before delivery",
             "if !in_pool(&self.fork_filter_pool(id).await?.1, &pool) {", "if false {"),
            ("custody checks the signed birth before opening its filter digest",
             "if !opening.verifies(digest).map_err(|_| SealRefused::Malformed)? {", "if false {"),
            ("the split receipt copies the ordered child digests and explicit source",
             "database_id: wire(source.database),\n            position: Some(source.cut.position),\n            time_micros: source.cut.time_micros,",
             "database_id: wire(source.database),\n            position: Some(0),\n            time_micros: source.cut.time_micros,"),
            ("the pool feed roundtrips the ordered split digests",
             "filter_digest: Bytes::copy_from_slice(digest),", "filter_digest: Bytes::new(),"),
            ("fork filter enforces sorted disjoint non-adjacent entries and canonical bytes",
             "self.entries[next - 1] >= self.entries[next]", "self.entries[next - 1] > self.entries[next]"),
            ("cell admission bounds the entry count",
             "if filter.entries().len() > MAX_FORK_FILTER_ENTRIES {", "if false {"),
            ("an index entry goes with the row it names",
             "index.row_of(key)).is_some_and(|row| self.filter.contains(data, &row))", "index.row_of(key)).is_some()"),
            ("an index entry goes with the row it names",
             "Some((index, name)) => Kind::Entries(index, name.table_ref()),", "Some(_) => Kind::Rows,"),
            ("a filtered place entry names a selected row at every version it keeps",
             "cells.insert(ROW_CELL.to_owned(), Value::Binary(first.row.clone()));", ""),
            ("an erase by unit is refused where inherited rows lack their unit entries",
             "if !ranges.is_empty() { view.meta().require_index_rows()?; }", ""),
            ("a filtered birth records whether its index rows are whole",
             ".with_index_rows(whole)", ".with_index_rows(true)"),
            ("a filtered batch time keeps only the labels held for its batch",
             "events.iter_mut().for_each(|event| labels.restrict(event));", "let _ = labels;"),
            ("a filtered batch time keeps only the labels held for its batch",
             ".filter(|label| self.holds(at, time, label)).map(Value::Binary).collect();", ".map(Value::Binary).collect();"),
            ("hosted fork filter decode bounds the entry count before allocating",
             "require(entries.len() <= rtdb_history::fork_filter::MAX_FORK_FILTER_ENTRIES,", "require(true,"),
            ("fork preparation requires cell range admission",
             "Some(filter) => {\n                rtdb_history::fork_filter::admit_fork_filter(filter)?;\n                let time_micros = match fixed_parent",
             "Some(filter) => {\n                let time_micros = match fixed_parent"),
            ("fork admission constructs the filter before returning the decoded order",
             "let filter = filter.map(|filter| decode_fork_filter(&filter.entries)).transpose()?;", "let filter = None;"),
            ("fork request and receipt validation bind filter entries to the birth filter digest",
             "point.filter.is_some() != filtered", "false"),
            ("the fork receipt exposes the birth proof without the filter opening",
             "Done::Forked(ForkedChild { child: *child, scope: scope_proto(&scope), birth, audience_salt })",
             "Done::Forked(ForkedChild { child: *child, scope: scope_proto(&scope), birth: Default::default(), audience_salt })"),
            ("fork dispatches the decoded filter and renders only the checked public birth",
             "lifecycle::forked(&forked, child, parent, cut, filtered).map_err(post)?;", ""),
            ("fork dispatches the decoded filter and renders only the checked public birth",
             "Ok(crate::cell::lifecycle::ForkAnswer::Ended(gone)) => Outcome::EndedChild(gone),",
             "Ok(crate::cell::lifecycle::ForkAnswer::Ended(gone)) => Outcome::Refusal(Default::default()),"),
            ("fork dispatches the decoded filter and renders only the checked public birth",
             "birth: Some(forked.birth),", "birth: None,"),
            ("the forked wire event keeps the childs signed birth",
             "birth.witness.genesis.feed_key.as_bytes() == change.feed_key.as_ref(),", "true,"),
            ("the forked wire event keeps the childs signed birth",
             "Some(proto::pool_watch_lifecycle::Detail::Forked(birth))", "None"),
        ):
            self.check_rejected_replacements("fork-filter-opening", law, original, (replacement,))

    def test_certificate_producers_keep_the_incarnation_lsn_separate_from_the_cut_version(self):
        for law, original, mutant in (
            ("the incarnation projects the physical Home position of the restore marker (R79 §6)",
             "        marker_position,\n        marker_version: coordinates.version(marker_position)?,", "        marker_position: Lsn(coordinates.version(marker_position)?.0),\n        marker_version: coordinates.version(marker_position)?,"),
        ):
            self.check_rejected_replacements("cut-certificate", law, original, (mutant,))

    def test_r79_every_place_read_uses_its_own_authority(self):
        for law, original, mutants in (
            ("the live every-place read requires the current writer epoch or unrestricted Read over the database (R79 §3.6)",
             "every_row: principal.reader_scope(name) == ReaderScope::Unrestricted,", ("every_row: true,",)),
            ("the live every-place read requires the current writer epoch or unrestricted Read over the database (R79 §3.6)",
             "if every && !reads_every_place(self.writer_epoch.is_some(),", ("if every && !reads_every_place(true,", "if false && !reads_every_place(self.writer_epoch.is_some(),")),
            ("a terminal snapshot checks unrestricted scope for every place after admitting Read (R79 §3.6)",
             "if !page_step::snapshot_allowed(scope == ReaderScope::Unrestricted, every) {",
             ("if every {", "if false {", "if !page_step::snapshot_allowed(true, every) {")),
            ("a terminal snapshot checks unrestricted scope for every place after admitting Read (R79 §3.6)",
             "queries.iter().flat_map(|query| query.query.predicates()).any(|predicate| predicate.every_place())",
             ("queries.iter().any(|query| query.query.predicate.every_place())",)),
            ("a terminal feed checks unrestricted scope for every place after admitting Read (R79 §3.6)",
             "crate::protocol::change_feed::require_feed_visibility(&scope)?;",
             ("if scope == ReaderScope::Unrestricted { return Err(Reason::Unauthorized(Default::default())); }", "")),
        ):
            self.check_rejected_replacements("every-place-authority", law, original, mutants)

    def test_a_fork_uses_only_the_coordinate_authenticated_by_its_parent_evidence(self):
        for law, original, mutants in (
            ("the unplaced fork compares the batch with an LSN from the parent stream map",
             "let at = runtime.lifecycle.fork(ForkRequest::Position {", ("let at = unrelated_fork_position(ForkRequest::Position {",)),
            ("the unplaced fork compares the batch with an LSN from the parent stream map",
             "if at > *end {", ("if cut.position > end.0 {",)),
        ):
            self.check_rejected_replacements("r79-certified-fork", law, original, mutants)

    def test_r79_span_admission_precedes_ordered_grants_and_last_until_decision(self):
        for law, original, mutants in (
            ('only Write with explicit SPAN and unrestricted Read admits the epoch-free guard (R79 S4)',
             'spans: rights.contains(Right::Span),', ('spans: true,', 'spans: rights.contains(Right::Write),')),
            ('only Write with explicit SPAN and unrestricted Read admits the epoch-free guard (R79 S4)',
             'match guard(every, self.writer_epoch.is_some(),', ('match guard(every, true,', 'match guard(false, self.writer_epoch.is_some(),')),
        ):
            self.check_rejected_replacements("span-admission", law, original, mutants)

    def test_r79_cut_certificate_decodes_only_authenticated_wire_fields(self):
        for law, original, mutants in (
            ("the retired R58 cut certificate fields reserve their tags and names",
             '  reserved 2 to 4;\n  reserved "mark_w", "mark_grants", "seals";',
             ('  reserved 2 to 4;', '  reserved "mark_w", "mark_grants", "seals";')),
        ):
            self.check_rejected_replacements("cut-verifier", law, original, mutants)

    def test_the_one_cut_certificate_verifier(self):
        """R79 §3.3, §3.5, §5: the one verifier's steps, CR1–CR5, and no watermark before verification."""
        for law, original, mutants in (
            ("single-log evidence is home's frame at v and never PLACED (CR5)",
             "FrameHeader::Extension { .. } => return Err(Invalid::FrameExtensionUnsupported),",
             ("FrameHeader::Extension { .. } => (),",)),
            ("single-log evidence is home's frame at v and never PLACED (CR5)",
             "FrameHeader::Genesis { birth, .. } => self.require_birth_place(*birth)?,",
             ("FrameHeader::Genesis { .. } => {}",)),
        ):
            self.check_rejected_replacements("cut-verifier", law, original, mutants)
        self.check_rejected_replacements(
            "cut-verifier", "the wire verifier is the one verifier (R79 §3.3)",
            "core::judge(evidence, database, v, selection, kind, state, None).map_err(Invalid::anomaly)",
            ("Ok(Verdict::Embedded)",))
        self.check_rejected_replacements(
            "cut-verifier", "the embedded database's read names its absent frame, judged by the one verifier (R79 §3.3, N = 1)",
            "Ok(MemoryRead { cut, order_time: self.order_time(), result, witnesses, recorded_answers, fuse_records, custody_edep: report.evidence().cover, evidence: CutEvidence::Embedded })",
            ("Ok(MemoryRead { cut, order_time: self.order_time(), result, witnesses, recorded_answers, fuse_records, custody_edep: report.evidence().cover, evidence: CutEvidence::SingleLog(Box::new(todo!())) })",))
        self.check_rejected_replacements(
            "cut-verifier", "the embedded database's read names its absent frame, judged by the one verifier (R79 §3.3, N = 1)",
            "custody_edep: report.evidence().cover, evidence: CutEvidence::Embedded,",
            ("custody_edep: report.evidence().cover, evidence: CutEvidence::SingleLog(Box::new(todo!())),",))

    def test_live_feed_observes_an_inherited_mask_while_idle(self):
        shell = "change-feed"
        for law, original, mutants in (
            ("a fork or loss successor captures a feed baseline even when placed",
             "if own_log_tells_every_erase(meta.ancestors(), meta.succeeds_loss()) {",
             ("if !head.shard_placement().is_absent() || own_log_tells_every_erase(meta.ancestors(), meta.succeeds_loss()) {",)),
            ("a feed page without a mask check rests on a history that began here",
             "ancestors.is_empty() && succeeds_loss.is_none()", ("ancestors.is_empty()",)),
            ("a feed page clears only while no ancestor erase has passed its baseline",
             "if self.adapter_feed_family_advanced(basis).await? { return Ok(None); }", ("",)),
            ("a feed page clears only while no ancestor erase has passed its baseline",
             "if !own_log_tells_every_erase(meta.ancestors(), meta.succeeds_loss()) {", ("if false {",)),
            ("a feed page clears only while no ancestor erase has passed its baseline",
             "let region = self.handle.require_region()?;",
             ("let region = rtdb_log::DatabaseLog::require_region(None)?;",)),
            ("the live family probe shares read admission and checks again without a local apply",
             "let masks = self.handle.observe_family_mask().await?;",
             ("let masks = LineageErasures::none();",)),
            ("the live family probe shares read admission and checks again without a local apply",
             "if let Some(basis) = family && self.adapter_feed_family_advanced(basis).await? {",
             ("if false {",)),
            ("the live family probe shares read admission and checks again without a local apply",
             "applied.changed(self.runtime_now() + Duration::from_secs(30)).await?;",
             ("applied.local_changed().await?;",)),
            ("a family advance invalidates live change delivery and the idle wait under the original baseline",
             "FeedAdvance::FamilyMaskAdvanced => Err(Reason::ReadOvertaken(proto::Empty {})),",
             ("FeedAdvance::FamilyMaskAdvanced => Ok(()),",)),
            ("a family advance invalidates live change delivery and the idle wait under the original baseline",
             "self.family_basis.get_or_try_init(|| attachment.adapter_feed_family_basis()).await",
             ("attachment.adapter_feed_family_basis().await",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_feed_rejects_a_page_from_another_head(self):
        read = "change_page(self.change_source_with(&head, storage, floor), request, scope).await"
        self.check_rejected_replacements(
            "change-feed", "the Multi feed reads each page on its selected head",
            read, (read.replace("&head", "&other_head"),),
        )

    def test_embedded_feed_keeps_bounded_event_slots_through_purge(self):
        law = "the embedded feed bounds each event and resumes at its original ordinal"
        for original, replacement in (
            ("entry.feed.iter().enumerate().skip(skip)", "entry.feed.iter().skip(skip).enumerate()"),
            ("NativeBudget::new(limits)", "NativeBudget::new(ChangeLimits::default())"),
            ("!budget.reserve(groups.len() + usize::from(new_group), charge)", "!budget.reserve(groups.len(), charge)"),
            ("!budget.reserve(groups.len() + usize::from(new_group), charge)", "!budget.reserve(groups.len() + usize::from(new_group), 0)"),
            ("bytes.saturating_add(change_bytes(&held.change))", "bytes"),
            ("NonZeroU64::new(ordinal).expect(\"one-based event ordinal\")", "NonZeroU64::MIN"),
            ("stored, scope, starts_empty) {\n                return ended();", "stored, scope, starts_empty) {\n                continue;"),
            ("self.expired_feed(cursor, scope, WhyEnded::Erased)", "self.expired_feed(cursor, scope, WhyEnded::Unread { readable: self.head })"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))
        self.check_rejected_replacements(
            "change-feed", "embedded purge masks each event slot in place",
            "feed.purge(units, &series, &cut);", ("entry.feed.clear();",),
        )

    def test_covered_cursor_progress_needs_no_control_cut(self):
        self.check_rejected_replacements(
            "change-feed", "the register covers equal and earlier acknowledged commits",
            "Some(current) => requested.0 <= current", ("Some(current) => requested.0 < current", "Some(current) => requested.0 >= current"),
        )
        law = "embedded covered progress precedes control ordering and forward progress uses the durable fold"
        self.check_rejected_replacements(
            "change-feed", law, "held.covers_acknowledgement(cursor.version())", ("false",),
        )
        self.check_rejected_replacements(
            "change-feed", law, "self.cursor_pin_cut(cursor)?;\n                self.retention.stand(&pin.name, cursor);\n                pin.cursor = cursor;",
            ("pin.cursor = cursor;", "self.cursor_pin_cut(cursor)?;"),
        )

    def test_embedded_cursor_acknowledgement_keeps_its_deadline(self):
        law = "embedded cursor acknowledgements move the existing pin without renewing it"
        for original, replacement in (
            ("if !cursor.covers(pin.cursor)", "if false"),
            ("after: Some(cursor.version().0), ..held", "after: Some(cursor.version().0), expires: time, ..held"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))
        self.check_rejected_replacements(
            "change-feed", "the embedded held feed warns from witnessed time",
            "self.retention.witnessed_time() >= pin.window.warn_at", ("self.cut().system_time >= pin.window.warn_at",),
        )

    def test_delivery_order_and_invalidation_preserve_the_registered_coordinates(self):
        self.check_rejected_replacements(
            "change-feed", "assembly orders the same writer key and interest as certificate admission",
            "self.event_key.cmp(&next.event_key), self.interest, next.interest",
            ("next.event_key.cmp(&self.event_key), self.interest, next.interest",
             "self.event_key.cmp(&next.event_key), next.interest, self.interest"),
        )
        for original, mutant in (
            ("registered_since, &notice.observed, notice.drains_rows", "Some(0), &notice.observed, notice.drains_rows"),
            ("registered_since, &notice.observed, notice.drains_rows", "registered_since, &notice.observed, Some(false)"),
            ("told_through(cursor, partial, at)", "told_through(cursor, false, at)"),
            ("named.database.as_slice() == database", "true"),
            ("named.time_micros.is_some(), since, at, drains, covered,", "true, since, at, drains, covered,"),
            ("named.time_micros.is_some(), since, at, drains, covered,", "named.time_micros.is_some(), since, at, drains, true,"),
        ):
            self.check_rejected_replacements(
                "change-feed", "an invalidation checks the live registration and the entire observed commit", original, (mutant,),
            )

    def test_change_receipts_name_the_page_database_and_event_commit(self):
        for original, mutant in (
            ("let mut writer_time = None;", "let mut writer_time = cut.time_micros;"),
            ("previous.replace(event)", "previous.take()"),
            ("prior.interest == event.interest", "false"),
            ("writer.event_key == receipt.event_key", "false"),
            ("prior.table == event.table", "true"),
            ("prior.place == event.place", "true"),
            ("prior.id == event.id", "true"),
            ("writer_time, commit.time_micros, at, through, cut.time_micros,", "None, commit.time_micros, at, through, cut.time_micros,"),
            ("writer_time, commit.time_micros, at, through, cut.time_micros,", "writer_time, commit.time_micros, at, through, commit.time_micros,"),
        ):
            self.check_rejected_replacements(
                "change-feed", "a hosted change receipt agrees with its page database and event commit", original, (mutant,),
            )
        self.check_rejected_replacements(
            "change-feed", "a hosted change receipt agrees with its page database and event commit",
            "commit.database_id == cut.database_id, commit.position, at, interest,",
            ("true, commit.position, at, interest,", "commit.database_id == cut.database_id, Some(at), at, interest,",
             "commit.database_id == cut.database_id, commit.position, at, 0,"),
        )
        self.check_rejected_replacements(
            "change-feed", "a hosted change receipt agrees with its page database and event commit",
            "page.after_event.as_ref() != after_event", ("false",),
        )
        self.check_rejected_replacements(
            "change-feed", "a hosted event is disclosed only under its live table and selection grant",
            "of_table, transition, event.writer_receipt.is_some(), event.event.is_some(), event_images(event, ids_only),",
            ("true, transition, event.writer_receipt.is_some(), event.event.is_some(), event_images(event, ids_only),",
             "of_table, None, event.writer_receipt.is_some(), event.event.is_some(), event_images(event, ids_only),",
             "of_table, transition, true, event.event.is_some(), event_images(event, ids_only),"),
        )

    def test_ordered_cursor_acknowledgement_is_bounded_and_can_settle_without_a_write(self):
        self.check_rejected_replacements(
            "change-feed",
            "the writer refuses cursor acknowledgements above the admitted head before opening history",
            "if original_at.is_some() && after.0 > newest {",
            ("if original_at.is_some() && after.0 >= newest {", "if false {"),
        )
        law = "an eligible acknowledgement at or below the ordered pin position settles without appending"
        for original, mutant in (
            ("held.at == Some(enrollment.0)", "held.at.is_some()"),
            ("held.cursor_started == pin.cursor_started.map(Timestamp)", "held.cursor_started.is_some()"),
            ("held.expires == Timestamp(pin.expires)", "true"),
            ("held.covers_acknowledgement(requested)", "true"),
            ("return Ok(enrollment);", "let _ = enrollment;"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_a_live_cursor_pin_settles_an_acknowledgement_before_the_floor_lookup(self):
        law = "a live cursor pin settles an already covered acknowledgement before opening the retired cut"
        self.check_rejected_replacements(
            "change-feed", law, "pin.covers_acknowledgement(after)", ("pin.after.is_some()",),
        )
        self.check_rejected_replacements(
            "change-feed", law, "if !pin.holds(pending) {", ("if false {",),
        )

    def test_hosted_change_pages_check_fragment_limits_and_same_commit_progress(self):
        bound = "a partial hosted page bounds event count and encoded row groups"
        for original, replacement in (
            ("events.chunk_by(same_delivery).take(remaining)", "events.chunk_by(same_delivery)"),
            ("pages_step::take_delivery(end, remaining, delivery.len(), events.len())",
             "pages_step::take_delivery(end, remaining, 1, events.len())"),
            ("(end, remaining) = pages_step::take_delivery", "(end, _) = pages_step::take_delivery"),
            ("delivery_position(left) == delivery_position(right)", "delivery_position(left).0 == delivery_position(right).0"),
            ("limit = next;", "limit = count;"),
            ("delivery_budget(count, bytes, limits.byte_limit(), transport_bytes)", "DeliveryBudget::Fits"),
            ("limits.byte_limit(), transport_bytes)", "limits.byte_limit(), limits.byte_limit())"),
            ("let event = prefix.first()", "let event = prefix.last()"),
            ("delivery_position(events.last()?)", "delivery_position(events.first()?)"),
            ("shown: events.len(), held: held.len()", "shown: events.len(), held: events.len()"),
            ("delivery: key.map(|key| (key, interest))", "delivery: key.map(|key| (key, 0))"),
            ("pages_step::prefix_end(count, total, through, tail)", "pages_step::prefix_end(count, count, through, tail)"),
        ):
            self.check_rejected_replacements("change-feed", bound, original, (replacement,))
        self.check_rejected_replacements(
            "change-feed", "the exposed positioned page counts one delivery per ordered receipt and interest",
            "delivery::charge(deliveries, most, last == Some(key))", ("delivery::charge(deliveries, most, false)",),
        )
        self.check_rejected_replacements(
            "change-feed", "the exposed positioned page counts one delivery per ordered receipt and interest",
            "resume.map(|start| key > start)", ("resume.map(|start| key >= start)",),
        )
        self.check_rejected_replacements(
            "change-feed", "a live page uses the requested window and limits before selecting evidence and checking disclosure",
            "admit_page(page, window, after_event, open.event_limits)",
            ("admit_page(page, window, None, open.event_limits)", "admit_page(page, window, after_event, None)"),
        )
        self.check_rejected_replacements(
            "change-feed", "a live page uses the requested window and limits before selecting evidence and checking disclosure",
            "page.inherited.is_some(), admitted.advances,", ("page.inherited.is_some(), true,",),
        )
        self.check_rejected_replacements(
            "change-feed", "a live page uses the requested window and limits before selecting evidence and checking disclosure",
            "change_groups(page, interests, through)", ("Ok(())",),
        )
        self.check_rejected_replacements(
            "change-feed", "the exposed positioned page enforces its delivery and full encoded field budgets",
            "encoded_fields_len(&page.groups, &page.rows)",
            ("encoded_fields_len(&page.groups, &[])",),
        )
        self.check_rejected_replacements(
            "change-feed", "the row change size includes full protobuf envelopes of groups and shared images",
            "+ rows.iter().map(|table| message::encoded_len(16, table)).sum::<usize>()",
            ("+ 0",),
        )
        self.check_rejected_replacements(
            "change-feed", "a partial hosted page resumes exclusively within the same commit",
            "(key.as_slice(), interest) > (after.event_key.as_ref(), after.interest)",
            ("(key.as_slice(), interest) >= (after.event_key.as_ref(), after.interest)",),
        )
        self.check_rejected_replacements(
            "change-feed", "the live stream emits cursor progress at the same commit",
            "let progressed = matches!(progress, Progress::Advances);",
            ("let progressed = through > position;",),
        )

    def test_positioned_reply_charges_the_exact_sealed_envelope(self):
        self.check_rejected_replacements(
            "change-feed", "a positioned page sizes the sealed reply and retries a shorter prepared prefix",
            "let bytes = changes_reply_bytes(&page, database);", ("let bytes = 0;",),
        )
        self.check_rejected_replacements(
            "change-feed", "a positioned page sizes the sealed reply and retries a shorter prepared prefix",
            "positioned.events = u32::try_from(next)", ("positioned.events = u32::try_from(count)",),
        )

    def test_erased_change_addresses_keep_receipts_and_reject_row_material(self):
        for law, original, replacement in (
            ("a receipt-bound erased address carries no row key",
             "step::Shown::ErasedAddress(event.place.len(), event.id.len())", "step::Shown::ErasedAddress(event.place.len(), 0)"),
            ("a receipt-bound erased address carries no row key",
             "step::Shown::ErasedAddress(event.place.len(), event.id.len())", "step::Shown::ErasedAddress(0, event.id.len())"),
            ("a receipt-bound erased address carries no row key",
             "step::images_asked(shown, !event.before.is_empty(), ids_only)", "step::images_asked(shown, false, ids_only)"),
            ("the erased address wire shape requires its receipt and carries only its table",
             "event.writer_receipt.is_none() || !event.place.is_empty()", "!event.place.is_empty()"),
            ("the erased address wire shape requires its receipt and carries only its table",
             "|| !event.id.is_empty() || !event.before.is_empty()", "|| !event.id.is_empty()"),
            ("the erased address wire shape requires its receipt and carries only its table",
             "if event.rows_named_later { HostedChange::ErasedUnnamed { table } }", "if !event.rows_named_later { HostedChange::ErasedUnnamed { table } }"),
            ("only an erase that names its rows later is told as one",
             "AdapterChange::ErasedSample => HostedChange::ErasedAddress", "AdapterChange::ErasedSample => HostedChange::ErasedUnnamed"),
            ("positioned erased images reuse their receipt after interest and visibility admission",
             "touch.visible.then(|| (change.clone(), Replaced::NotStated))",
             "Some((change.clone(), Replaced::NotStated))"),
            ("positioned erased images reuse their receipt after interest and visibility admission",
             "writer_receipt(touch.at, touch.event_key, admission)?", "writer_receipt(touch.at, [0; 32], admission)?"),
            ("positioned erased images reuse their receipt after interest and visibility admission",
             ".chain(ordinary).chain(every)", ".chain(ordinary)"),
            ("retained markers use the signed position under their own interest on every page",
             "writer_receipt(at, key, None)?", "writer_receipt(at, [0; 32], None)?"),
            ("retained markers use the signed position under their own interest on every page",
             "read_as != scope || !owes(at, &key, interest)", "read_as != scope || !owes_event(at)"),
            ("a local slot requires its original table visibility and an absent image",
             "cells.is_none() && admits_local_marker(head, commit, request)",
             "admits_local_marker(head, commit, request)"),
            ("a local slot requires its original table visibility and an absent image",
             "!definition.dropped && admits_reader(&request.scope, &Access { governed: definition.visibility.is_some() })", "true"),
            ("a local slot requires its original table visibility and an absent image",
             "Basis::new(head.cut().basis.database_id(), commit.version().0)", "Basis::new(commit.database(), commit.version().0)"),
            ("a local slot requires its original table visibility and an absent image",
             "|| touches.binary_search_by_key(&(at.0, slot.writer_receipt), |touch| (touch.at, touch.event_key)).is_ok()", ""),
            ("the signed address supplies a missing event only for its owner table and admitted reader",
             "|| cells.is_some_and(|cells| !cells.contains(row.cell))",
             "|| cells.is_some_and(|cells| cells.contains(row.cell))"),
            ("the signed address supplies a missing event only for its owner table and admitted reader",
             "row.owner != rtdb_writer::cut_evidence::HOME_OWNER || ", ""),
            ("the signed address supplies a missing event only for its owner table and admitted reader",
             "|| !admits_reader(&request.scope, &Access { governed: row.governed })", ""),
            ("the signed address supplies a missing event only for its owner table and admitted reader",
             "|| touches.binary_search_by_key(&(at.0, key), |touch| (touch.at, touch.event_key)).is_ok()", ""),
            ("a row range is never matched from a routing cell alone",
             "if !request.ranges.is_empty() || first > through", "if first > through"),
            ("a table-only marker requires a whole table interest with no row filter",
             "takes_every_row(selection.every_place(), selection.filter.is_some()).then_some((id, &self.held_admission(registered).scope))",
             "Some((id, &self.held_admission(registered).scope))"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))

    def test_writer_cursor_pin_uses_the_retained_cut_on_every_database(self):
        law = "the single-owner writer admits cursor pins at a retained cut against fresh keeper time"
        for original, replacement in (
            ("after.0 < floor.position || after.0 > newest", "after.0 > newest"),
            ("let window = CursorPinWindow::starting_for(started, witnessed.witnessed_upper(), time, witnessed.clock_bounds())?;", "let window = CursorPinWindow::starting_for(started, WitnessedUpper::from_widened(witnessed.lower()), time, witnessed.clock_bounds())?;"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))

    def test_hosted_cursor_pin_requires_write_and_warns_during_idle_delivery(self):
        for law, original, replacement in (
            ("a call to the writer is admitted by its right and by whether it needs the whole database",
             "needs.whole, self.ingress()", "false, self.ingress()"),
            ("a capability that hides rows is refused what needs the whole database, as an account is",
             "let every_row = principal.reader_scope(name) == ReaderScope::Unrestricted;",
             "let every_row = capability.is_some() || principal.reader_scope(name) == ReaderScope::Unrestricted;"),
            ("only an open projects its cursor pin into the relay claim",
             "Some(Command::Open(open)) => open.cursor_pin_id,", "Some(Command::Open(open)) => open.pin_id,"),
            ("a cursor pin open requires the same write right as a named hold",
             "pin_needs_write(open.owner_scope.is_some(), open.cursor_pin_id)", "pin_needs_write(true, open.cursor_pin_id)"),
            ("a cursor pin open requires the same write right as a named hold",
             "self.admit_needs(&admitted, &open.database, needs(WriterVerb::PinFeed))?;", "self.admit_needs(&admitted, &open.database, read_needs(false))?;"),
            ("a cursor pin open requires the same write right as a named hold",
             "let open = DecodedChangesOpen::try_from(open)?;",
             "let open = DecodedChangesOpen::try_from(&proto::ChangesOpen::default())?;"),
            ("a hosted cursor pin advances only on a valid acknowledgement through delivered coverage",
             "acknowledges(&cursor, &acknowledged, &delivered,", "acknowledges(&cursor, &acknowledged, &cursor,"),
            ("a hosted cursor pin advances only on a valid acknowledgement through delivered coverage",
             "acknowledges(&cursor, &acknowledged, &delivered,", "acknowledges(&cursor, &cursor, &delivered,"),
            ("a hosted feed races the fixed keeper warning against its delivery work even while idle",
             "grant.window.warn_at.0.saturating_sub(grant.witnessed_upper.0)", "grant.window.expires.0.saturating_sub(grant.witnessed_upper.0)"),
            ("a hosted feed races the fixed keeper warning against its delivery work even while idle",
             "() = monotonic.sleep_until(*deadline) => Delivery::Warning,", ""),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))

    def test_hosted_history_resume_keeps_the_receipt_at_the_interest_boundary(self):
        self.check_rejected_replacements(
            "change-feed", "a hosted history resume keeps the boundary receipt for other interests",
            "page_span::due(self.stands_at(), Version(at), &receipt)", ("at > self.after",),
        )
        self.check_rejected_replacements(
            "change-feed", "hosted redacted events keep the receipt of the writer event without reading its images",
            "if !request.retains_event(at, receipt) { continue; }\n        if !within_frontier(at, receipt) { continue; }",
            ("if false { continue; }\n        if !within_frontier(at, receipt) { continue; }",),
        )

    def test_hosted_erased_images_keep_ordered_writer_receipts(self):
        order = "hosted event keys sort repairs after the range erase and retain writer order"
        self.check_rejected_replacements(
            "change-feed", order, "ChangeEventOrder::RangeImage => (3, 0, 9),", ("ChangeEventOrder::RangeImage => (0, 0, 9),",),
        )
        self.check_rejected_replacements(
            "change-feed", order, "key[1..9].copy_from_slice(&ordinal.to_be_bytes());",
            ("key[1..9].copy_from_slice(&ordinal.to_le_bytes());",),
        )
        self.check_rejected_replacements(
            "change-feed", "the writer receipt binds the positioned event ordinal and IID",
            "ChangeEventOrder::Writer(header.ordinal()), &[&header.iid.0]",
            ("ChangeEventOrder::Writer(0), &[&header.iid.0]", "ChangeEventOrder::Writer(header.ordinal()), &[]"),
        )
        self.check_rejected_replacements(
            "change-feed", "hosted redacted events keep the receipt of the writer event without reading its images",
            "admits_reader(scope, &Access { governed })",
            ("true",),
        )

    def test_hosted_positioned_change_pages_stop_at_the_admitted_owner_frontier(self):
        for law, original, mutant in (
            ("an owner page that stops early bounds the positioned feed before image materialization",
             "let frontier = nomination.frontier.into_iter().chain(routed).min();", "let frontier = nomination.frontier;"),
            ("hosted redacted events keep the receipt of the writer event without reading its images",
             "if !request.retains_event(at, receipt) { continue; }\n        if !within_frontier(at, receipt) { continue; }",
             "if !request.retains_event(at, receipt) { continue; }"),
            ("a routed marker requires a whole table read and scope and has no competing row image",
             "Some(scan) if request.ranges.is_empty() =>", "Some(scan) =>"),
            ("a routed marker requires a whole table read and scope and has no competing row image",
             "|| event.table != request.table || !admits_reader(&request.scope, &access)", "|| event.table != request.table"),
            ("a positioned page merges only through the earliest table or scope frontier",
             "frontier = frontier.min(", "frontier = frontier.max("),
            ("a private owner scan frontier is never the public cursor",
             "event_key: receipt.event_key.clone(), interest: event.interest", "event_key: [0; 32].to_vec().into(), interest: event.interest"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_change_feed_delivery_cannot_switch_plaintext_contexts(self):
        used = "let (page, delivery) = context.materialize(async move {"
        self.check_rejected_replacements(
            "change-feed", "feed reading and delivery share the same plaintext context",
            used, (used.replace("context.materialize", "other_context.materialize"),),
        )

    def test_materialized_change_delivery_cannot_hold_the_source_or_lose_its_cancellation(self):
        law = "materialized delivery releases the source capture and keeps the guard and the cancellations of the read"
        self.check_rejected_replacements(
            "change-feed", law,
            "    owner_cancellation: CancellationToken,\n}\n\nimpl MaterializedDelivery {",
            ("    owner_cancellation: CancellationToken,\n    source: Arc<QueryContext>,\n}\n\nimpl MaterializedDelivery {",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "            owner_cancellation: self.owner_cancellation.clone(),\n        };\n        drop(self);",
            ("            owner_cancellation: CancellationToken::new(),\n        };\n        drop(self);",
             "            owner_cancellation: self.owner_cancellation.clone(),\n        };",),
        )

    def test_change_feed_cannot_drop_post_read_authority_and_attachment_check(self):
        law = "the change feed re-checks the reader's authority and attachment after the ordered read, before delivery"
        self.check_rejected_replacements(
            "change-feed", law,
            "self.check_delivery_after_read(snapshot).await?;",
            ("",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "ports.principal.revalidate(ports.node.now()).await?;",
            ("",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "ports.principal.revalidate(ports.node.now()).await?;\n        self.check_still_attached()",
            ("ports.principal.revalidate(ports.node.now()).await?;\n        Ok(())",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "capability.check(WallTime::from_micros(node.now().0))?;",
            ("",),
        )

    def test_rtdb_v1_change_feed_cannot_drop_post_read_attachment_and_delivery_check(self):
        law = "rtdb.v1 re-checks attachment and delivery before emitting change-feed frames"
        self.check_rejected_replacements(
            "change-feed", law,
            "let (page, delivery) = admitted.changes(change, call.memory()).await.map_err(rtdb_wire::grpc::anomaly)?;\n            self.check_attachment(&call, &database)?;",
            ("let (page, delivery) = admitted.changes(change, call.memory()).await.map_err(rtdb_wire::grpc::anomaly)?;",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "service.renew_caller(&call).await?;\n                let release = service.check_query_delivery(&call, &database)?;",
            ("service.renew_caller(&call).await?;", "let release = service.check_query_delivery(&call, &database)?;"),
        )
        for indent, frame in (
            (12, "schema_frame"), (16, "restored_frame(through.database_id(), mark)"),
            (24, "frame"), (12, "proto::ChangesFrame {"),
        ):
            self.check_rejected_replacements(
                "change-feed", law, f"handoff().await?;\n{' ' * indent}yield {frame}", (f"yield {frame}",),
            )

    def test_adapter_change_feed_cannot_drop_post_snapshot_authority_check(self):
        law = "the adapter change feed re-checks scope and reader authority after the snapshot, before delivery"
        self.check_rejected_replacements(
            "change-feed", law,
            "self.bound_scope_after_snapshot(snapshot).await",
            ("Ok(())",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "let release = match request.interests.authorities_released(|call| call.interest_release_after_snapshot(snapshot)).await {\n"
            "            Ok(Some(release)) => release,\n"
            "            Ok(None) => return Err(Reason::Unauthorized(Default::default())),\n"
            "            Err(lapsed) => return Ok(FeedPage::AuthorityLapsed(lapsed)),\n"
            "        };",
            ("let release = AnswerRelease::for_configured_read();",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "Ok(None) => return Err(Reason::Unauthorized(Default::default())),",
            ("Ok(None) => AnswerRelease::for_configured_read(),",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "self.interest_scope_after_snapshot(snapshot).await?;\n        self.answer_release().await",
            ("self.answer_release().await", "self.interest_scope_after_snapshot(snapshot).await?;\n        Ok(AnswerRelease::for_configured_read())"),
        )
        self.check_rejected_replacements(
            "change-feed", "failed authority checks are collected by handle",
            "lapsed.push((handle, reason));",
            ("",),
        )

    def test_adapter_feed_bound_scope_cannot_skip_authority_checks(self):
        law = "the feed's bound authority checks its writer lease and revalidates credentials after the snapshot"
        self.check_rejected_replacements(
            "change-feed", law,
            "self.scope_at(self.writer_epoch).await",
            ("self.scope_at(None).await",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "permit.advance(capability, pool, attachment.database_id(), birth_key, self.wall.now())\n                .map_err(|error| refusal_of(&error))?;",
            ("",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "self.principal\n            .revalidate(rtdb_value::timestamp::Timestamp(now.as_micros()))\n            .await\n            .map_err(|error| refusal_of(&error))?;",
            ("",),
        )

    def test_change_feed_snapshot_masks_erased_events_before_range_filtering(self):
        snap_law = "the change-feed snapshot applies erase masking before range filtering"
        self.check_rejected_replacements(
            "change-feed", snap_law,
            "rtdb_fold_persisted::read::check_erasure_pending(head.fold(), cut.basis, &table_list).await?;",
            ("",),
        )
        self.check_rejected_replacements(
            "change-feed", snap_law,
            "    let erased_from = SeenRangeErase::of(events);\n    events.iter()",
            (
                "    let erased_from = SeenRangeErase::default();\n    events.iter()",
                "    let erased_from = SeenRangeErase::of(events);\n    events.iter().filter(|event| event.system_from <= at)",
            ),
        )
        self.check_rejected_replacements(
            "change-feed", snap_law,
            "let counts = |events: &[StoredEvent]| self.visible(table, events).is_some();",
            ("let counts = |_: &[StoredEvent]| true;",),
        )

    def test_submit_permit_visibility_mutants(self):
        for law, original, mutant in (
            ("a sealed read-only permit cannot produce the database write projection",
             "target.needed.contains(Right::Write) || target.needed.contains(Right::Erase),", "true,"),
            ("a sealed read-only permit cannot produce the database write projection",
             "Some(TenantMember::CapabilityKey { key_digest, .. }) => target.member_key == Some(key_digest),",
             "Some(TenantMember::CapabilityKey { .. }) => true,"),
            ("a sealed read-only permit cannot produce the database write projection",
             "            None => false,\n        };", "            None => true,\n        };"),
            ("a sealed read-only permit cannot produce the database write projection",
             "visibility: labels.decision_visibility(rights),", "visibility: DecisionVisibility::unrestricted(),"),
            ("typed Submit consumes the exact capability projection for the effects that can be selected",
             "let (visibility, provenance) = permit.into_write_admission(actor).map_err(|error| refusal_of(&error))?;",
             "let (_, provenance) = permit.into_write_admission(actor).map_err(|error| refusal_of(&error))?;\n                let visibility = self.principal.decision_visibility(self.database.name());"),
            ("typed Submit consumes the exact capability projection for the effects that can be selected",
             "match attributed(provenance, client_tag) {", "match attributed(provenance, None) {"),
            ("typed Submit consumes the exact capability projection for the effects that can be selected",
             "        self.authorize(rights)\n", "        self.authorize(RightSet::only(Right::Write))\n"),
        ):
            self.check_rejected_replacements("submit-reader-scope", law, original, (mutant,))

    def test_p11_preserves_row_visibility_and_refuses_retired_scope_assertions(self):
        for law, original, mutants in (
            ('bound disposition authority comes from the effective database write grant (P11)',
             'let write = rights.contains(Right::Write);', ('let write = true;',)),
            ('only the Read right lets a decision answer about stored rows',
             'if rights.contains(Right::Read) { RowAnswers::Given }', ('if true { RowAnswers::Given }',)),
            ('a state-bearing request checks retired fields before deserialization (P11)',
             'let walked = check_request_fields::<M>(&frame).map_err(refused_frame)?;\n    let _charged = charge_walked(walked, memory)?;\n    M::decode(frame)',
             ('M::decode(frame)', 'let _ = check_request_fields::<M>(&frame).map_err(refused_frame)?;\n    M::decode(frame)')),
            ('retired state-bearing fields are refused throughout the typed request (P11)',
             'self.check(body, &self.messages[index], admits, remaining)?;', ('let _ = body;',)),
            ("Publish uses the authenticated principal's current decision visibility (P11)",
             'let (visibility, write_admission) = self.submit_admission(part_rights(terminal.as_ref()), tag).map_err(publish_refusal)?;',
             ('let (_, write_admission) = self.submit_admission(part_rights(terminal.as_ref()), tag).map_err(publish_refusal)?;\n        let visibility = rtdb_value::labels::DecisionVisibility::unrestricted();',)),
            ('the embedded writer passes the admitted visibility into the serial judge',
             'GuardedWrite::adapter_admitted(principal, submit, visibility)',
             ('GuardedWrite::adapter(principal, submit)',)),
        ):
            self.check_rejected_replacements("submit-reader-scope", law, original, mutants)
        for verb, tag in (("Submit", 16), ("Stage", 6), ("Publish", 5)):
            self.check_rejected_replacements(
                "submit-reader-scope", f"{verb} reserves the retired assertion number and name (P11)",
                f'reserved {tag};\n  reserved "reader_scope_token";', ('',),
            )

    def test_read_refusals_keep_admitted_work_but_no_returned_rows(self):
        for law, original in (
            ("read refusals carry the same logical work projection as pages",
             "refusal.work = work.refused().iter().map(crate::protocol::pages::query_work).collect();"),
            ("a refused read carries no returned row count", "report.rows_returned = 0;"),
        ):
            self.check_rejected_replacements("read-consistency", law, original, ("",))

    def test_row_image_scope_mutants(self):
        for law, original, replacement in (
            ("the point column lookup uses the admitted version only when no builtin governs",
             "definition_at_version(table, basis.version())", "definition_at_version(table, head.cut().basis.version())"),
            ("the projected floor and hold bind the reply to its captured raw read",
             "refuse_before_floor(basis, at.floor)?", "refuse_before_floor(raw.basis, at.floor)?"),
            ("the projected floor and hold bind the reply to its captured raw read",
             "id, now, raw, basis).await?", "id, now, raw, raw.basis).await?"),
            ("publication and hold judgement share the hold identity and projected cut",
             "now, basis, publication.as_ref()", "now, raw.basis, publication.as_ref()"),
            ("a projected image uses its put, declared column and read set",
             "labels.read.contains(label)", "labels.write.contains(label)"),
            ("a projected image uses its put, declared column and read set",
             "image::permits_image(membership)", "membership.is_some()"),
            ("the image declaration uses the version at the admitted head",
             "(definition.dropped, definition.visibility.as_ref())", "(false, definition.visibility.as_ref())"),
            ("only put cells and the declared column reach the image check",
             "visibility_step::image_candidate(rule, put) else { return false }",
             "visibility_step::image_candidate(rule, put) else { return true }"),
            ("only put cells and the declared column reach the image check",
             "readable_cells(cells, scope, visibility)", "readable_cells(cells, scope, None)"),
            ("a scoped image requires a column and the reader must admit its label",
             "visibility_step::hides_unlabelled(visibility.is_some(),", "visibility_step::hides_unlabelled(true,"),
            ("a scoped image requires a column and the reader must admit its label",
             "scope.for_table(visibility.is_some()).admits(visibility.and_then(|column| column.label(cells)))", "true"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_capability_proof_cutoff_mutants(self):
        for law, original, replacement in (
            ("capability proof lifetime advances from the retained monotonic wall sample",
             "WallTime::from_micros(judged.at)", "wall"),
            ("a window held since both clocks were read ends by its ticks and the suspend on top of them",
             "window.saturating_sub(suspended)", "window"),
            ("a window held since both clocks were read ends by its ticks and the suspend on top of them",
             "(now < until).then_some(until)", "(now <= until).then_some(until)"),
            ("capability proof lifetime advances from the retained monotonic wall sample",
             "chain.verify_member(&roots, proved_key, Timestamp(upper.as_micros()))?;",
             "chain.verify_member(&roots, proved_key, Timestamp(now.as_micros()))?;"),
            ("one fresh snapshot supplies both root register positions and validates the leaf root",
             "let fresh_until = fresh_until.min(self.proof_until);", "let fresh_until = fresh_until;"),
            ("one fresh snapshot supplies both root register positions and validates the leaf root",
             "if sample >= fresh_until {", "if sample > fresh_until {"),
            ("one fresh snapshot supplies both root register positions and validates the leaf root",
             "let judged = HeldSince::now(&self.roots.monotonic);", ""),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))
        self.check_rejected_replacements(
            "authz-copy-publication", "Control uses its retained proof clock for a newly opened Copy source",
            "let current = Arc::new(TrustRootFreshness::with_proof_clock(Arc::clone(proof_clock)));",
            ("let current = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));",),
        )

    def test_pending_dues_accept_encoder_sized_resume_fields(self):
        bounds = "pending dues size both envelopes with the maximum escaped fired key (R83)"
        admission = "the pending dues request admits both encoder-sized resume fields (R83)"
        for law, original, mutants in (
            (bounds, "row_key: vec![0; MAX_ROW_DEADLINE_KEY_BYTES],",
             ("row_key: vec![1; MAX_ROW_DEADLINE_KEY_BYTES],", "row_key: vec![0; 128],")),
            (bounds, "let overhead = rtdb_database::read_tokens::PENDING_DUES_TOKEN_OVERHEAD + 1;",
             ("let overhead = 0;",)),
            (admission, "request.continuation.as_ref(), cursor_bytes,", ("request.continuation.as_ref(), 256,", "request.continuation.as_ref(), cursor_bytes - 1,")),
            (admission, "request.watermark.as_ref(), watermark_bytes,", ("request.watermark.as_ref(), 256,", "request.watermark.as_ref(), watermark_bytes - 1,")),
        ):
            self.check_rejected_replacements("resumable-tokens", law, original, mutants)

    def test_register_and_watch_resume_bounds_match_their_encodings(self):
        register = "route and deadline continuations include register key bytes and protobuf framing (R83)"
        for expression in ("ROUTE_SNAPSHOT_CURSOR_BYTES", "ARMED_DEADLINES_CURSOR_BYTES", "FIRED_DEADLINES_CURSOR_BYTES"):
            self.check_rejected_replacements("resumable-tokens", register, f"request.continuation.as_ref(), *{expression},", ("request.continuation.as_ref(), 1024,",))
        ceiling = "the database watch cursor ceiling includes the full frame and credentials (R83)"
        self.check_rejected_replacements("resumable-tokens", ceiling, "subscribe.encoded_len(), key_len(3), delimiter,",
                                         ("0, key_len(3), delimiter,", "subscribe.encoded_len(), key_len(3), 1,"))
        self.check_rejected_replacements("resumable-tokens", ceiling, "time_micros: Some(i64::MIN)", ("time_micros: None",))
        admission = "database watch admission derives its cursor ceiling from the full frame and credentials (R83)"
        self.check_rejected_replacements("resumable-tokens", admission, "request.resume_cursor.len(), watch_resume_bytes())",
                                         ("request.resume_cursor.len(), 64 << 10)",))
        emission = "a database watch emits only positions admitted by the same resume bound (R83)"
        self.check_rejected_replacements("resumable-tokens", emission, "last.resume_cursor = self.resume.encode_for_session()?;",
                                         ("last.resume_cursor = self.resume.encode_to_vec().into();",))

    def test_family_credit_excludes_other_cursors_and_charges_both_delimiter_deltas(self):
        chosen = "only a single live family without a section receives family credit"
        measured = "family credit measures the bounded field and both delimiter deltas"
        for law, original, mutant in (
            (chosen, "self.queries.len(), has_section, family.is_some()", "1, has_section, family.is_some()"),
            (chosen, "first.is_some_and(|query| query.section_after.is_some())", "false"),
            (chosen, "return family_resume_bytes(query, scan);",
             "return family_resume_bytes(query, scan) + section_resume_bytes(&self.queries);"),
            (measured, "scan.after.len(), MAX_FAMILY_SUBJECT_CURSOR_BYTES", "1, MAX_FAMILY_SUBJECT_CURSOR_BYTES"),
            (measured, "length_delimiter_len(scan_bytes - field_bytes)", "length_delimiter_len(scan_bytes)"),
            (measured, "length_delimiter_len(query_bytes - scan_extra)", "length_delimiter_len(query_bytes)"),
        ):
            self.check_rejected_replacements("resumable-tokens", law, original, (mutant,))

    def test_typed_section_cursor_allowance_preserves_the_query_budget(self):
        law = "section cursors fit alongside a full query budget and only their recognized bytes receive credit (R83)"
        for original, mutants in (
            ("let limit = READ_ENVELOPE_BYTES + resume_budget;", ("let limit = READ_ENVELOPE_BYTES;",)),
            ("require_read_request_budget(data_step::payload_bytes(bytes, resume_bytes))",
             ("require_read_request_budget(0)", "require_read_request_budget(data_step::payload_bytes(self.encoded_len(), resume_bytes))")),
            ("require_read_frame_budget(READ_ENVELOPE_BYTES + resume_bytes, Self::resume_budget())?;", ("",)),
            ("cursor.cut.as_ref().map(|cut| cut.database_id.len())", ("Some(16)",)),
            ("cursor.token.len(), SectionCursorToken::MAX_SEALED_BYTES,", ("1, SectionCursorToken::MAX_SEALED_BYTES,",)),
            ("prost::length_delimiter_len(query_bytes - field_bytes)", ("prost::length_delimiter_len(query_bytes)",)),
            ("let token_bytes = SectionCursorToken::MAX_SEALED_BYTES;", ("let token_bytes = READ_ENVELOPE_BYTES;",)),
            ("valid_size.then(|| section_resume_wire_bytes(query, cursor))", ("Some(query.encoded_len())",)),
        ):
            self.check_rejected_replacements("resumable-tokens", law, original, mutants)

    def test_read_request_uses_one_byte_budget(self):
        shell = "read-consistency"
        for law, original, replacements in (
            ("predicate validation has no place or family count cap",
             "self.check_filter(def, self.filter.as_ref())",
             ("if self.places.len() + self.families.len() > 64 { return Err(String::new()); }\n        self.check_filter(def, self.filter.as_ref())",)),
            ("predicate guards draw from the whole append and sealed guards retain the operation cap",
             "// Predicate guards draw from the whole append envelope, including when staged.\n    Ok(())",
             ("budget.operation(guard)",)),
            ("predicate guards draw from the whole append and sealed guards retain the operation cap",
             "Some(Guard::Witnessed(_) | Guard::Answer(_)) => return budget.operation(guard),",
             ("Some(Guard::Witnessed(_) | Guard::Answer(_)) => return Ok(()),",)),
            ("Changes checks the encoded selection registration before charging feed memory",
             "let bytes = registration.encoded_len();", ("let bytes = interest.encoded_len();",)),
            ("Changes checks the encoded selection registration before charging feed memory",
             "&& bytes > rtdb_index::read_token::READ_ENVELOPE_BYTES",
             ("&& bytes > CHANGE_FEED_BYTES",)),
            ("shared gRPC construction uses the selected codec and applies each configured limit",
             "grpc = grpc.max_decoding_message_size(limit);", ("let _ = limit;",)),
            ("shared gRPC construction uses the selected codec and applies each configured limit",
             "grpc = grpc.max_encoding_message_size(limit);", ("let _ = limit;",)),
            ("shared streaming dispatch forwards the bound method and request through the selected gRPC shape",
             "Ok(grpc.$shape(method, request).await)", ("Ok(grpc.unary(method, request).await)",)),
            ("shared streaming dispatch forwards the bound method and request through the selected gRPC shape",
             "$crate::dispatch::Charging::charging($codec, $crate::dispatch::memory::$shape(request.extensions()))", ("$codec",)),
            ("shared unary dispatch supplies both standard limits and uses the selected codec",
             "unary, $request, move |request: tonic::Request<$req>|", ("server_streaming, $request, move |request: tonic::Request<$req>|",)),
            ("SealedChanges uses the same byte-budgeted wire codec as Read",
             "proto::SealedChangesReply, ReadCodec::default()", ("proto::SealedChangesReply, ProstCodec::default()",)),
            ("read ingress checks the whole request byte budget before charging memory",
             "body.check_bytes(body.encoded_len())?;", ("body.check_bytes(body.queries.len())?;",)),
            ("read ingress checks the whole request byte budget before charging memory",
             "read_reservation(read_request_bytes(&mut body), resume_bytes)?",
             ("read_request_bytes(&mut body)", "read_reservation(read_request_bytes(&mut body), 0)?")),
            ("read byte overflow carries the typed limit and the maximum",
             "require_at_most(bytes, READ_ENVELOPE_BYTES, proto::refusal::LimitKind::ReadRequestBytes,",
             ("require_at_most(0, READ_ENVELOPE_BYTES, proto::refusal::LimitKind::ReadRequestBytes,",
              "require_at_most(bytes, READ_ENVELOPE_BYTES, proto::refusal::LimitKind::BatchSize,")),
            ("both read RPCs use the byte-budgeted wire codec",
             "server_streaming, request, move |request: Request<proto::ReadRequest>| async move { service.read(request).await },\n                ReadCodec::default()",
             ("server_streaming, request, move |request: Request<proto::ReadRequest>| async move { service.read(request).await },\n                ProstCodec::default()",)),
            ("both read RPCs use the byte-budgeted wire codec",
             "proto::SealedReadReply, ReadCodec::default()", ("proto::SealedReadReply, ProstCodec::default()",)),
            ("a read frame checks its length before decoding protobuf",
             "M::check_frame_budget(bytes)?;", ("", "M::check_frame_budget(0)?;",)),
            ("a read frame checks its length before decoding protobuf",
             "request.check_bytes(bytes)?;", ("request.check_bytes(request.encoded_len())?;",)),
            ("sealed read admits bytes before query decoding",
             "request.check_bytes(request.encoded_len()).map_err(Malformed)?;",
             ("", "request.check_bytes(request.queries.len()).map_err(Malformed)?;")),
            ("one four MiB read envelope also bounds the sealed recipe including its framing",
             "const MAX_BYTES: usize = READ_ENVELOPE_BYTES - TOKEN_OVERHEAD;",
             ("const MAX_BYTES: usize = 8 * 1024 * 1024;", "const MAX_BYTES: usize = READ_ENVELOPE_BYTES;")),
            ("Submit admits total answer recipes from both guard arms under the read envelope and charges the rest to append",
             "if !append_step::operation_fits(recipe_bytes, READ_ENVELOPE_BYTES) {",
             ("if !append_step::operation_fits(recipe_bytes, SUBMIT_ENVELOPE.max_bytes_per_operation as usize) {", "if false {")),
            ("Submit admits total answer recipes from both guard arms under the read envelope and charges the rest to append",
             "append_step::submission_bytes(wire_bytes, request.encoded_len(), recipe_bytes)",
             ("append_step::submission_bytes(0, request.encoded_len(), recipe_bytes)", "wire_bytes")),
            ("Submit admits total answer recipes from both guard arms under the read envelope and charges the rest to append",
             "        .chain(condition_guards)\n        .chain(arm_observations(request))",
             ("        .chain(arm_observations(request))", "        .chain(condition_guards)")),
            ("Submit admits total answer recipes from both guard arms under the read envelope and charges the rest to append",
             "        .chain(on_false)\n        .filter_map", ("        .filter_map",)),
            ("only a Submit answer guard deducts its recipe contents from the operation charge",
             "guard\n                    .encoded_len()\n                    .saturating_sub(answer_recipe_bytes(guard))",
             ("guard.encoded_len()", "0")),
            ("row lowering still charges every named row to the admitted append bytes",
             "let (rows, _) = append::decode_rows_columnar(request, append_bytes, memory)?;",
             ("let rows = typed_wire::submit_rows(&request.rows)?;",)),
            ("the shared row decoder charges each put in both arms against the admitted append and operation caps",
             "let mut charged = append_bytes;", ("let mut charged = 0;",)),
            ("the shared row decoder charges each put in both arms against the admitted append and operation caps",
             ".flat_map(|alternative| alternative.on_false.iter()),", (".flat_map(|_| std::iter::empty()),",)),
            ("the shared row decoder charges each put in both arms against the admitted append and operation caps",
             "Some(Op::PutBound(bound)) => bound.carrier.as_ref(),", ("Some(Op::PutBound(_)) => None,",)),
            ("the shared row decoder charges each put in both arms against the admitted append and operation caps",
             "charged, mutation.encoded_len(), row_bytes, envelope.max_bytes_per_operation, envelope.max_bytes,",
             ("charged, 0, row_bytes, envelope.max_bytes_per_operation, envelope.max_bytes,",
              "charged, mutation.encoded_len(), row_bytes, envelope.max_bytes, envelope.max_bytes,",
              "append_bytes, mutation.encoded_len(), row_bytes, envelope.max_bytes_per_operation, envelope.max_bytes,")),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_literal_unions_preserve_exact_selection(self):
        shell = "read-consistency"
        law = "a literal union narrows a predicate to its distinct exact destinations and keeps the residual"
        for original, replacement in (
            ("Some(place.clone()),", "Some(family_of(place).to_vec()),"),
            ("filter: residual.as_deref().cloned()", "filter: None"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_rejected_replacements(shell,
            "ordered Submit and Publish lower a literal union before seeking or judging the guard",
            "submit.resolve_literal_unions();", ("",))

    def test_query_work_distinguishes_bounded_output_from_bounded_input(self):
        bounds = "plan receipts report the bounded prefix and reject oversized input before allocation"
        absent = "executor and fallback allow only the named unspecified tag to stand for absence"
        for law, original, mutant in (
            (bounds, "reported(&receipt.rejected, MAX_REJECTED_ALTERNATIVES)", "reported(&receipt.rejected, usize::MAX)"),
            (bounds, "alternatives_fit(wire.rejected.len(),", "alternatives_fit(0,"),
            (bounds, "if !receipt.is_well_formed()", "if false"),
            (absent, 'map_err(|_| invalid("unknown query work executor"))?', 'unwrap_or(Wire::Unspecified)'),
            (absent, 'map_err(|_| invalid("unknown query work exact fallback"))?', 'unwrap_or(Wire::Unspecified)'),
        ):
            self.check_rejected_replacements("read-consistency", law, original, (mutant,))

    def test_query_work_reports_the_distinct_admitted_place_set_roots(self):
        shell = "read-consistency"
        count = "query work counts distinct admitted place set roots before matching data"
        wire = "the per-query wire report carries the admitted member root count"
        for law, original, replacements in (
            (count, "report.member_roots = members.len() as u64;", ("report.member_roots = report.rows_examined;",)),
            (count, "let visible = read.with_admitted_versions(admitted.as_ref());", ("let visible = read.with_admitted_versions(None);",)),
            (count, "members.extend(places);", ("members.clear();",)),
            (count, "let selection = if query.predicate.has_membership() {", ("let selection = if true {",)),
            (count, "!= RowAccess::Hidden\n                {\n                    report.member_roots",
             ("== RowAccess::Hidden\n                {\n                    report.member_roots",)),
            (wire, "member_roots: work.member_roots,", ("member_roots: work.rows_returned,",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_direct_indexed_interest_uses_the_retained_membership_path(self):
        shell = "read-consistency"
        for law, original, replacement in (
            ("indexed Changes captures registry dependencies and the distinct row selection separately",
             "DerivedFootprint::place_selection(), DerivedFootprint::with_membership",
             "DerivedFootprint::rows(places.clone(), None), DerivedFootprint::with_membership"),
            ("indexed Changes captures registry dependencies and the distinct row selection separately",
             "if positioned { predicate.at(places)", "if true { predicate.at(places)"),
            ("indexed Changes admits the registration scope and charges retained evidence before installation",
             "adapter_indexed_interest(selection, basis, positioned, now, &admission.scope,",
             "adapter_indexed_interest(selection, basis, positioned, now, &ReaderScope::Unrestricted,"),
            ("indexed Changes admits the registration scope and charges retained evidence before installation",
             "charge.extend(captured.saturating_mul(4))", "Ok(())"),
            ("indexed Changes captures from the preceding complete cut of a partial cursor",
             "let basis = after.position.saturating_sub(u64::from(after.event.is_some()));", "let basis = after.position;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_replica_serves_only_a_bounded_read_and_the_writer_every_linearizable_one(self):
        shell = "read-consistency"
        for law, original, replacements in (
            ("a read bound to a writer epoch or naming no cut is linearizable; only a min cut or an exact position bounds it",
             "        if writer_epoch.is_some() {\n            return Self::Linearizable;\n        }\n",
             ("",)),
            ("a read bound to a writer epoch or naming no cut is linearizable; only a min cut or an exact position bounds it",
             "(None, None) => Self::Linearizable,",
             ("(None, None) => Self::Bounded(ReplicaRead(ReplicaCut::AtLeast(0))),",)),
            ("a followed replica refuses a head read, which only the writer confirms",
             ("pub async fn confirm_head_read_captured(&self) -> Result<UnopenedHead> {\n"
              "        if !self.is_seat() {"),
             (("pub async fn confirm_head_read_captured(&self) -> Result<UnopenedHead> {\n"
               "        if false {"),)),
            ("a followed replica refuses a head read, which only the writer confirms",
             "        self.linearizable_head().await.map(super::confirmed_head::ConfirmedHead::into_head)\n    }\n\n    /// Whether this handle follows",
             ("        self.applied_head().await\n    }\n\n    /// Whether this handle follows",)),
            ("a read takes its head before its masks: the confirmed one, or one that holds its cut, and a cut below the floor is refused before the wait",
             "let head = self.handle.confirm_head_read_captured().await?;\n                (self",
             ("let head = self.handle.applied_head().await?;\n                (self",)),
            ("a read takes its head before its masks: the confirmed one, or one that holds its cut, and a cut below the floor is refused before the wait",
             "        Ok((self.handle.admit_head(floor, &head).await?, head))\n",
             ("        Ok((self.handle.admit_head(floor, &head).await?, self.handle.applied_head().await?))\n",)),
            ("a read takes its head before its masks: the confirmed one, or one that holds its cut, and a cut below the floor is refused before the wait",
             "TypedCut::AtLeast(position, until) | TypedCut::ExactApplied(position, until) | TypedCut::CertifiedApplied(position, until) => {",
             ("TypedCut::AtLeast(position, until) | TypedCut::ExactApplied(position, until) => {",)),
            ("a read takes its head before its masks: the confirmed one, or one that holds its cut, and a cut below the floor is refused before the wait",
             "let floor = self.handle.read_floor(Some(position)).await?;", ("let floor = self.handle.read_floor(None).await?;",)),
            ("a read takes its head before its masks: the confirmed one, or one that holds its cut, and a cut below the floor is refused before the wait",
             "(floor, self.handle.admitted_head(position, until).await?)", ("(floor, self.handle.applied_head().await?)",)),
            ("an exact cut is selected as named and a min cut only on a head that holds it",
             "        Ok(self.exact())\n", ("        Ok(None)\n",)),
            ("an exact cut is selected as named and a min cut only on a head that holds it",
             "MinCut { position, until }.admits(head)?;", ("",)),
            ("a replica read answers at its own bound, never at the replica's head",
             "        let at = self.replica_cut(read, until)?;\n        self.typed_read_with_epochs(",
             ("        let at = TypedCut::Head;\n        self.typed_read_with_epochs(",)),
            ("a replica read keeps its own bound and a certified one names this database",
             "Ok(TypedCut::of_replica(read, until))",
             ("Ok(TypedCut::Head)", "Ok(TypedCut::AtLeast(read.applied_through(), until))")),
            ("a replica read keeps its own bound and a certified one names this database",
             "            rtdb_fold_persisted::history::require_database(self.database_id(), basis)?;\n", ("",)),
            ("a replica read keeps its own bound and a certified one names this database",
             "            self.handle.push_certified(basis.position())?;\n", ("",)),
            ("the catalog path for writer-scoped reads continues to route to the writer",
             "        let ReadConsistency::Bounded(read) = ReadConsistency::of(writer_epoch, exact, at_least) else {\n            return self.at_writer(admitted, name, writer_epoch).await;\n",
             ("        let ReadConsistency::Bounded(read) = ReadConsistency::of(writer_epoch, exact, at_least) else {\n            return self.reader_anywhere(admitted, name, writer_epoch).await;\n",)),
            ("the catalog path for writer-scoped reads continues to route to the writer",
             "ReadConsistency::of(writer_epoch, exact, at_least) else {",
             ("ReadConsistency::of(None, exact, at_least) else {",)),
            ("a replica-bound call answers only the bounded read it was bound to",
             ("attachment.adapter_read_replica_bounded(\n"
              "                    queries, *read, until, read_evidence, &scope, &self.cancellation,"),
             (("attachment.adapter_read(\n"
               "                    queries, request.at, read_evidence, &scope, &self.cancellation,"),)),
            ("a followed handle is handed out only for a bounded read",
             "pub async fn reader(&self, db_id: DatabaseId, _read: &ReplicaRead) -> Result<Arc<DatabaseHandle>> {",
             ("pub async fn reader(&self, db_id: DatabaseId) -> Result<Arc<DatabaseHandle>> {",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_read_index_certifies_the_exact_target_with_one_probe_per_batch(self):
        shell = "certified-read-index"
        for law, original, replacements in (
            ("a read index submits the result of its shared fresh probe",
             "        let cut = self.fresh_cut().await?;\n        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::CertifyReadIndex",
             ("        let _ = self.fresh_cut().await?;\n        let cut = self.fresh_cut().await?;\n        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::CertifyReadIndex",)),
            ("the writer certifies the round target under the confirmed seat",
             "        let read = self.confirm_cut(cut).await?;\n        self.read_index_at(held, read)",
             ("        let read = self.last_read();\n        self.read_index_at(held, read)",)),
            ("the writer certifies the round target under the confirmed seat",
             "        self.database.require_authority(held)?;\n",
             ("",)),
            ("the writer certifies the round target under the confirmed seat",
             "let version = self.confirmed_prefix(&read)?.stream.version(Lsn(read.through()))?;",
             ("let version = self.database.require_prefix()?.stream.version(self.database.require_prefix()?.head)?;",
              "let version = self.database.require_prefix()?.stream.version(Lsn(read.through()))?;")),
            ("the writer certifies the round target under the confirmed seat",
             "admission.require_scope(db, held.epoch.0, scope.epoch.0)?;",
             ("",)),
            ("every joiner of an open batch shares its one probe",
             "            return next;",
             ("            let _ = next;",)),
            ("every joiner of an open batch shares its one probe",
             "let joined = join(next.is_some(), after.is_some());",
             ("let joined = join(next.is_some() || after.is_some(), false);",)),
            ("a planned head that the published prefix does not answer is confirmed at the round it asked for",
             "let observed = self.confirmed_prefix(cut).await?;", ("let observed = self.confirmed_prefix(self.last_cut()).await?;",)),
            ("a recorded receipt is confirmed at a round sent for it",
             "let read = self.confirm_cut(cut).await?;\n        self.database.require_prefix()?;",
             ("let read = self.confirm_cut(earlier).await?;\n        self.database.require_prefix()?;",)),
            ("every joiner of an open batch shares its one probe",
             "let after = rounds.sent.as_ref().and_then(|sent| sent.read.upgrade());",
             ("let after = None;", "return rounds.sent.as_ref().unwrap().read.upgrade().unwrap();")),
            ("every joiner of an open batch shares its one probe",
             "            inner.log.head_reads().fresh(&inner.log.db).await\n",
             ("            let _ = inner.log.head_reads().fresh(&inner.log.db).await;\n"
              "            inner.log.head_reads().fresh(&inner.log.db).await\n",)),
            ("every joiner of an open batch shares its one probe",
             "            let _landing = landing;",
             ("",)),
            ("a landing clears only its own sent or queued round",
             "if rounds.sent.as_ref().is_some_and(|sent| Arc::ptr_eq(&sent.id, &self.id)) {",
             ("if rounds.sent.is_some() {",)),
            ("a landing clears only its own sent or queued round",
             "            rounds.next = None;",
             ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_leased_read_confirms_only_under_the_actors_own_head_lease(self):
        shell = "certified-read-index"
        for law, original, replacements in (
            ("the seat retains the issuing clock and reads its live policy before sampling elapsed time",
             "move || policy.policy_floor().max_rate_ppm",
             ("move || policy.configured_clock_bounds().max_rate_ppm",)),
            ("the seat retains the issuing clock and reads its live policy before sampling elapsed time",
             "judge.clock.holds(&lease, stand.segment.db(), judge.quiet, holder_rate_ppm)",
             ("true",)),
            ("a leased confirmation answers the applied head only while the actor itself holds the head lease",
             "confirm_step::leased(head, self.database_id(), applied)",
             ("self.last_read",)),
            ("a leased confirmation answers the applied head only while the actor itself holds the head lease",
             "and_then(|seat| seat.leased_head())",
             ("and_then(|seat| seat.last_head())",)),
            ("a leased confirmation answers the applied head only while the actor itself holds the head lease",
             "        if self.database.authority().is_err() { return Ok(None) }\n",
             ("",)),
            ("a leased confirmation answers the applied head only while the actor itself holds the head lease",
             "        self.settle_confirmed_read().await?;\n        Ok(Some(read))",
             ("        Ok(Some(read))",)),
            ("a leased confirmation answers the applied head only while the actor itself holds the head lease",
             "let Some(read) = self.confirm_leased().await? else { return Ok(None) };",
             ("let read = self.last_read();",)),
            ("a linearizable read is offered to the head lease while the published seat holds it and otherwise takes the shared fresh round",
             "        let cut = self.fresh_cut().await?;\n        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::ConfirmRead { cut, reply }))).await",
             ("        Err(super::fresh::unprobed())",)),
            ("a linearizable read is offered to the head lease while the published seat holds it and otherwise takes the shared fresh round",
             "snapshot.seat.has_head_lease()",
             ("!snapshot.seat.has_head_lease()",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_certified_replica_read_applies_admission_and_answers_at_its_exact_cut(self):
        law = "a certified replica read admits the live floor and family closure and must apply and select its exact cut"
        for original, replacements in (
            (("} else { None };\n"
              "            let (admission, captured_head) = self.admit_cut(at).await?;"),
             (("} else { None };\n"
               "            let (admission, captured_head) = unchecked;"),)),
            ("                let exact = at.selected(&head)?;\n                let cut =",
             ("                let exact = None;\n                let cut =",)),
        ):
            self.check_rejected_replacements("certified-read-index", law, original, replacements)

    def test_typed_delivery_cannot_capture_an_unmasked_head(self):
        shell = "read-consistency"
        for law, original, replacements in (
            ("typed delivery requires and applies the read admission before it holds the capture",
             "let head = Arc::new(admission.mask(&head));", ("let head = Arc::new(head);",)),
            ("typed delivery requires and applies the read admission before it holds the capture",
             "answer.0.track_release_check_until([0; 32], release, cutoff)?;", ("",)),
            ("typed delivery requires and applies the read admission before it holds the capture",
             "basis: InflightBasis::of(&*head)\n                }),", ("basis: unchecked }),",)),
            ("a speculative generation is checked at capture and again alongside the family at delivery",
             "let _ = release.require_current().await?;\n                    Arc::new(release)", ("Arc::new(release)",)),
            ("a speculative generation is checked at capture and again alongside the family at delivery",
             "answer.0.track_release_check_until([0; 32], release, cutoff)?;", ("",)),
            ("a speculative read admits its position and family closure and passes the generation to delivery",
             "self.handle.admit_speculative_read(generation, position, epoch, pool).await?;",
             ("self.handle.admit_replica_read(&head, None).await?;", "self.handle.admit_speculative_read(generation, 0, epoch, pool).await?;")),
            ("a speculative read admits its position and family closure and passes the generation to delivery",
             "self.handle.protected_answer(Arc::clone(&self.memory), &admission, UnopenedHead::from(head), Some(release), None,",
             ("self.handle.protected_answer(Arc::clone(&self.memory), &admission, UnopenedHead::from(head), None, None,",)),
            ("a speculative read admits its position and family closure and passes the generation to delivery",
             "read_typed_at(&head, &storage, queries, cut, register, scope, options, None, work)",
             ("read_typed_at(&head, &storage, queries, cut, register, &ReaderScope::Unrestricted, options, None, work)",)),
            ("speculative release re-admits the same position and compares the masks the answer held",
             "admit_speculative_read(self.generation, self.position, self.epoch, self.pool.as_deref())",
             ("admit_speculative_read(self.generation, 0, self.epoch, self.pool.as_deref())",)),
            ("speculative release re-admits the same position and compares the masks the answer held",
             "if current.family_closure().read_fingerprint() != self.mask {", ("if false {",)),
            ("speculative admission rejects a position below the live floor",
             "admission.require_cut(position)?;\n        Ok((admission, region))", ("Ok((admission, region))",)),
            ("speculative selection uses the grant republished after the head observation",
             "scope_step::pool_allowed(pool.map(|name| name == seat.log.db.pool.name.as_str()))", ("true",)),
            ("speculative selection uses the grant republished after the head observation",
             "owns_head.then(|| seat.stand().fence_seen())", ("Some(false)",)),
            ("speculative selection uses the grant republished after the head observation",
             "scope_step::snapshot_epoch(epoch, current)", ("current",)),
            ("speculative selection uses the grant republished after the head observation",
             "latest.admission.require_scope(&seat.log.db, current,", ("snapshot.admission.require_scope(&seat.log.db, current,",)),
            ("speculative admission reads the live seat floor and fresh complete masking chain without joining the writer queue",
             "let floor = super::flush::history_floor_in_force(&snapshot.seat.log).await?;", ("let floor = 0;",)),
            ("speculative admission reads the live seat floor and fresh complete masking chain without joining the writer queue",
             "snapshot.decision.mark.generation == generation && snapshot.decision.is_live()",
             ("snapshot.decision.is_live()",)),
            ("speculative admission reads the live seat floor and fresh complete masking chain without joining the writer queue",
             "snapshot.erasures.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh)",
             ("snapshot.erasures.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased)",)),
            ("speculative admission reads the live seat floor and fresh complete masking chain without joining the writer queue",
             ("self.check_snapshot_scope(&snapshot, epoch, pool).await?;\n"
              "        let region = self.require_region()?;\n"
              "        Ok((floor, masks, region))"),
             ("let region = self.require_region()?;\n        Ok((floor, masks, region))",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_relay_refuses_a_page_without_installing_its_deadline(self):
        law = "each relay fences pages at the origin's carried keeper witness"
        for original in (
            "            Some(answer.admit(egress).ok_or_else(relay_read_deadline)?)",
            "                    Err(relay_read_deadline())?;",
            "service_step::relay_witness_forwards(routed, wire_witness.is_some())",
        ):
            self.check_rejected_replacements("certified-read-index", law, original, ("",))

    def test_an_operators_drop_names_the_quarantine_that_stands(self):
        for law, original, replacements in (
            ("an operator's drop is judged against the quarantine that stands",
             "DropScope::ordered(db, &view, holds_read_after_quarantine)?,", ("DropScope::Ordinary,",)),
            ("only the digest of the quarantine that stands opens a quarantined head to a drop",
             "(true, holds_read_after == Some(evidence_digest))", ("(true, holds_read_after.is_some())",)),
        ):
            self.check_rejected_replacements("drop-deadline", law, original, replacements)

    def test_the_parked_head_answers_only_an_admitted_head_read_under_a_suspension(self):
        for law, original, replacements in (
            ("only a head read without a writer epoch that a suspension refused is answered from the parked head",
             "route.seat == ReadSeat::Certified, route.writer_epoch.is_some());", ("route.seat == ReadSeat::Certified, false);",)),
            ("only a head read without a writer epoch that a suspension refused is answered from the parked head",
             "reads_parked(names_suspension(&refused), head, certified, at_epoch)", ("reads_parked(true, head, certified, at_epoch)",)),
            ("the reader of a suspended database admits its caller and reads the confirmed head",
             "let (handle, head) = reads.suspended_read(db_id).await?;",
             ("let (handle, head) = reads.follow(db_id).await?;",)),
            ("a head without a serving scope is read only under a suspension",
             "None => scope.suspended_head().await?,", ("None => scope.log.head().await?,",)),
            ("the head of a suspended database is refused under a quarantine and once the suspension is lifted",
             "if !standing.is_suspended() {", ("if false {",)),
        ):
            self.check_rejected_replacements("certified-read-index", law, original, replacements)

    def test_a_pool_head_read_obtains_a_peer_certificate_and_stays_within_its_placement(self):
        for law, original, replacements in (
            ("a hosted head read certifies before using a placed follower",
             "let (index, fanout) = self.obtain_read_index(admitted, ask, metadata, routing).await?;",
             ("let (index, fanout) = cached_head();",)),
            ("a hosted head read certifies before using a placed follower",
             "index_step::follower_index(exact, index.basis.position(), (index, fanout))",
             ("index_step::follower_index(None, index.basis.position(), (index, fanout))",
              "index_step::follower_index(exact, u64::MAX, (index, fanout))")),
            ("a hosted head read certifies before using a placed follower",
             "return self.relay_read(admitted, &egress, peer, request_metadata, body, request.at.into(), index, report.clone(), deadline).await,",
             ("return self.relay_read(admitted, &egress, peer, request_metadata, body, request.at.into(), Option::<CertifiedCut>::None, report.clone(), deadline).await,",)),
            ("a caller cannot supply a read index over a direct connection",
             "match carried(relayed, certificates, covers, takes, asks_cover) {",
             ("match carried(true, certificates, covers, takes, asks_cover) {",)),
            ("only a follower-eligible head can carry a peer read index",
             "carried_index(relayed, metadata, !request.describes, request.signed_cut.is_some())?",
             ("carried_index(relayed, metadata, true, request.signed_cut.is_some())?",)),
            ("only a follower-eligible head can carry a peer read index",
             "match serve(asked, named, request.writer_epoch.is_some(), basis.position()) {",
             ("match serve(asked, named, true, basis.position()) {",
              "match serve(asked, named, request.writer_epoch.is_some(), u64::MAX) {")),
            ("only a follower-eligible head can carry a peer read index",
             "ReadAt::AtLeast(_) | ReadAt::Speculative => Asked::Uncertified,",
             ("ReadAt::AtLeast(_) | ReadAt::Speculative => Asked::Head,",)),
            ("only a follower-eligible head can carry a peer read index",
             "request.database.map(|id| u128::from_be_bytes(id.0)), u128::from_be_bytes(basis.database_id()),",
             ("None, u128::from_be_bytes(basis.database_id()),",)),
            ("a relay checks the cut of a peer's plan and pages against the read and its certificate",
             "observe_refusal_edep_and_owners(&report, refusal)?;", ("",)),
            ("a relay checks the cut of a peer's plan and pages against the read and its certificate",
             "check_relayed_page(asked, certified.as_ref(), page.cut.as_ref(), verbs::data::page_cut(page)?)?;", ("",)),
            ("the follower relay carries the certified basis separately from the query",
             "request.metadata_mut().insert_bin(READ_INDEX_HEADER, tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes()));",
             ("",)),
            ("the follower relay carries the certified basis separately from the query",
             ("request.metadata_mut().insert_bin(READ_INDEX_SIGNED_CUT_HEADER, crate::protocol::decode::data::with_scratch(|bytes| {\n"
              "                    signed.encode_raw(bytes);\n"
              "                    tonic::metadata::MetadataValue::from_bytes(bytes)\n"
              "                }));"),
             ("",)),
            ("a read-index RPC requires a peer and the local writer",
             "if !admitted.origin().relayed {",
             ("if false {",)),
            ("a read-index RPC requires a peer and the local writer",
             "let request = DecodedReadIndex::try_from(body)?;",
             ("let request = DecodedReadIndex::try_from(proto::ReadIndexRequest::default())?;",)),
            ("certified reads count once after writer and attachment validation",
             "request.require_database(database).map_err(read_index_refusal)?;",
             ("",)),
            ("certified reads count once after writer and attachment validation",
             "if index.database_id() != database.0 {",
             ("if false {",)),
            ("the relayed read index binds its returned cut to the admitted database",
             "request.require_database(DatabaseId(cut.database_id())).map_err(read_index_refusal)?;",
             ("",)),
            ("the certified read is bound to the peer basis before it is opened",
             ("\"The certified follower did not admit the read\", RefusalEffect::NotApplied));\n"
              "        };\n"
              "        crate::protocol::database::admit(DatabaseId(attachment.database_id()), &basis.database_id()).map_err(read_index_refusal)?;"),
             (("\"The certified follower did not admit the read\", RefusalEffect::NotApplied));\n"
               "        };\n"
               "        "),)),
            ("certified reads count once after writer and attachment validation",
             "        let fanout = routing.count_certified(database, self.0.monotonic.now());",
             ("        routing.count_certified(database, self.0.monotonic.now());\n"
              "        let fanout = routing.count_certified(database, self.0.monotonic.now());",)),
            ("certified delivery checks live database access before handing off pages",
             ("        self.check_replica_delivery(admitted, call.database()).await?;\n"
              "        let authority = read_release(admitted, call).await?;"),
             ("        let authority = read_release(admitted, call).await?;",)),
            ("the certifying call checks the caller and passes managed scope into its one round",
             "    pub(crate) async fn certify_read_index(&self) -> Outcome<rtdb_value::coord::Cut> {\n"
             "        self.check_reader_authority().await?;",
             ("    pub(crate) async fn certify_read_index(&self) -> Outcome<rtdb_value::coord::Cut> {\n"
              "        self.bound_scope().await?;",
              "    pub(crate) async fn certify_read_index(&self) -> Outcome<rtdb_value::coord::Cut> {")),
            ("the certifying call checks the caller and passes managed scope into its one round",
             "self.attachment().adapter_read_index(scope).await",
             ("self.attachment().adapter_read_index(None).await",
              "self.attachment().adapter_read_index(scope, None).await")),
            ("the relay rotates only inside the demand-sized follower prefix",
             "view.followers(key, now, None).into_iter().take(width)",
             ("view.followers(key, now, None).into_iter()",)),
            ("the hosted node has a read-index route and refuses certified replica execution",
             ("fn read_indexes(&self) -> Option<&dyn rtdb_adapter_server::data::adapter::ReadIndexRouting> {\n"
              "        Some(self)"),
             (("fn read_indexes(&self) -> Option<&dyn rtdb_adapter_server::data::adapter::ReadIndexRouting> {\n"
               "        None"),)),
        ):
            self.check_rejected_replacements("certified-read-index", law, original, replacements)

    def test_r103_registry_discovery_rejects_refusal_without_edep(self):
        self.check_rejected_replacements(
            "registry-discovery-edep", "R103 a refused live witness carries the report of its own discovery",
            "                    Err(error) => invalid.push((id, changes_read_refusal(refusal_of(&error), &report))),\n                }",
            ("                    Err(error) => invalid.push((id, changes_read_refusal(refusal_of(&error), &ReadReport::default()))),\n                }",),
        )

    def test_r103_read_reply_edep_mutants(self):
        for law, original, mutant in (
            ("R103 both live refusal exits carry examined evidence",
             "yield reply(Outcome::Refusal(read_refusal_with_work(Verb::Read, reason, &work)));\n                    break;",
             "yield reply(Outcome::Refusal(proto::Refusal::for_verb(Verb::Read, reason, true)));\n                    break;"),
            ("R103 sealed and live refusals encode the same report maximum",
             "attach_read_evidence(&mut refusal, work.evidence())", "Ok(())"),
            ("R103 both live refusal exits carry examined evidence",
             "yield reply(Outcome::Refusal(read_refusal_with_work(Verb::Read, reason, &work)));\n                return;",
             "yield reply(Outcome::Refusal(proto::Refusal::for_verb(Verb::Read, reason, true)));\n                return;"),
        ):
            self.check_rejected_replacements("read-reply-edep", law, original, (mutant,))

    def test_r91_typed_place_hints(self):
        shell = "typed-place-hint"
        for law, original, mutants in (
            ("the place hint rechecks the caller around the catalog capture (R87 R91)",
             "self.bound_scope().await?;\n        Ok(cell)", ("Ok(cell)",)),
            ("the Place call checks the database binding before returning a hint (R87 R91)",
             "crate::protocol::database::admit(call.database_id(), requested).map_err(refused)?;", ("let _ = requested;",)),
            ("a database mismatch redirects to the exact binding",
             "route_identifier(requested, bound.0)", ("route_identifier(&bound.0, bound.0)",)),
            ("a rebound names only the bound database",
             "database_id: Some(to_wire(bound)),", ("database_id: None,",)),
            ("an ended database gives no new scope",
             "cause: cause.into(),\n        rescope: None,", ("cause: cause.into(),\n        rescope: Some(Rescope::default()),",)),
            ("a database serializes its complete identifier",
             "identifier_bytes(&database.0)", ("identifier_bytes(&[0; 16])",)),
            ("Home and cell zero are distinct in the Place response (R87 R91)",
             "optional fixed64 cell = 1;", ("fixed64 cell = 1;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_cross_pool_family_relay(self):
        for law, original, mutant in (
            ("a scan takes its root for the top of the family only where the records are sure of it",
             "lineage::recorded_parent(store, parent.uuid(), parent != roster.root).await?.map",
             "lineage::lineage(store, parent.uuid()).await?.parent().map"),
            ("FX3 the routed root is named in the authorized pool and reachable by a witnessed lineage path",
             "lineage::recorded_parent(store, current, current != member.uuid()).await?",
             "lineage::lineage(store, current).await?.parent()"),
            ("a relayed session carries one call", "is_some_and(|session| !session.takes())", "is_some_and(|_| false)"),
            ("each session that a pool member relays is opened for one call", "extensions.insert(RelayedCall::new());", ""),
            ("FX1 choose the member's route before constructing a same-pool delegation",
             "if route == PoolRoute::Relay {", "if false {"),
            ("FX1 choose the member's route before constructing a same-pool delegation",
             "member_step::pool_route(capability.leaf().pool_ceiling.admits(&pool), &pool == capability.pool())",
             "member_step::pool_route(true, &pool == capability.pool())"),
            ("FX1 the scan and each member use the same opening, credentials and call",
             "open_family_scan(metadata.clone(), body.clone())", "open_family_scan(MetadataMap::new(), body.clone())"),
            ("FX1 the scan and each member use the same opening, credentials and call",
             "member, metadata.clone(), body.clone(), call.clone()", "member, metadata.clone(), Default::default(), call.clone()"),
            ("FX1 the member step forwards its call and sends exactly its returned page and witness",
             "call.client, call.hint, call.remote, call.home", "call.client, call.hint, None, call.home"),
            ("FX1 the member step forwards its call and sends exactly its returned page and witness",
             "command: Some(Command::Member(result))", "command: Some(Command::Member(Default::default()))"),
            ("FX1 an ingress family step carries the original query and credentials without any pool delegation",
             "body.delegation.is_some(), authorized", "false, authorized"),
            ("FX1 an ingress family step carries the original query and credentials without any pool delegation",
             "body.query = Some(opening);", "let _ = opening;"),
            ("FX1 an ingress family step carries the original query and credentials without any pool delegation",
             "let target = admit_route(&mut route, &client, now, remote)?;", "let _ = client;"),
            ("FX1 an ingress family step carries the original query and credentials without any pool delegation",
             "*route.headers_mut() = metadata.into_headers();", ""),
            ("FX1 an ingress family step carries the original query and credentials without any pool delegation",
             "target_family_member(&mut call, &target, &home);", "target_family_member(&mut call, &home, &target);"),
            ("FX1 an ingress family step carries the original query and credentials without any pool delegation",
             "Arc::clone(&self).channel(target, hint, false).await?;\n        let mut peer",
             "Arc::clone(&self).channel(home.clone(), hint, false).await?;\n        let mut peer"),
            ("FX1 an explicit member exchange refuses a pool delegation before forwarding",
             "ingress_step::client_member(delegation.is_some(), routed.is_some())", "ingress_step::client_member(false, routed.is_some())"),
            ("FX2 the target admits only the original routed client's cell-root grant",
             "of_operator: matches!(capability.root(), rtdb_trust::capability::RootRef::Operator(_)),", "of_operator: true,"),
            ("FX2 the target admits only the original routed client's cell-root grant",
             "proves_key: origin.proof.key() == Some(capability.subject_key()),", "proves_key: true,"),
            ("FX2 the receiving listener re-admits the chain against the routed proof",
             "chains, raw, origin.proof, inner.wall.now(),",
             "chains, raw, ConnectionProof::Keyed([0; 32]), inner.wall.now(),"),
            ("FX2 the shared login passes the connection proof through to chain admission",
             "chains.admit_login(raw, proof, outcome, now)",
             "chains.admit_login(raw, ConnectionProof::Keyed([0; 32]), outcome, now)"),
            ("FX3 the routed root is named in the authorized pool and reachable by a witnessed lineage path",
             "if route.value.pool != *home || *home == self.pool || root == member", "if root == member"),
            ("FX3 the routed root is named in the authorized pool and reachable by a witnessed lineage path",
             "|| !reaches(coverage, root, &rtdb_log::feed_key::at_birth(&binding.birth.feed_key, db.0))", ""),
            ("FX3 the routed root is named in the authorized pool and reachable by a witnessed lineage path",
             "let listed = lineage::has_child(store, parent, current).await?\n                    || ", "let listed = true || "),
            ("FX4 a remote reply agrees with the fixed member and ceiling and carries the origin's keeper witness",
             "DeliveryCutoff::relayed(&witness, &anchor,", "DeliveryCutoff::relayed(&witness, &RelayAnchor::sample(&self.monotonic),"),
            ("FX4 a remote reply agrees with the fixed member and ceiling and carries the origin's keeper witness",
             "let reply = result.page.ok_or_else(incomplete)?;\n                selection.check_member_reply(&reply, member, ceiling, rows_scanned, position.as_ref())?;",
             "let reply = result.page.ok_or_else(incomplete)?;\n                selection.check_member_reply(&reply, member, None, rows_scanned, None)?;"),
            ("FX4 a remote reply agrees with the fixed member and ceiling and carries the origin's keeper witness",
             "let reply = result.page.ok_or_else(incomplete)?;\n                selection.check_member_reply(&reply, member, ceiling, rows_scanned, position.as_ref())?;",
             "let reply = result.page.ok_or_else(incomplete)?;\n                selection.check_member_reply(&reply, member, ceiling, u32::MAX, position.as_ref())?;"),
            ("FX5 the addressed target must advertise family relay support before processing the remote page",
             ".any(|name| name == FAMILY_RELAY_FEATURE)", ".any(|_| true)"),
            ("FX6 the path table permits exactly the family member exchanges and private capability probe",
             'data_paths::DESCENDANT_BINDING_PROBE.as_bytes()',
             'data_paths::READ.as_bytes()'),
            ("FX6 only the family scan and its capability probe are private to cell ingress",
             'classify(path.as_bytes(), FEEDS, PRIVATE, EXCHANGES)',
             'classify(path.as_bytes(), FEEDS, EXCHANGES, PRIVATE)'),
            ("FX6 the ingress family Read uses the standard byte-budgeted Read codec",
             "crate::dispatch::grpc(ReadCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES))",
             "crate::dispatch::grpc(CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES))"),
            ("FX6 only a cell ingress connection can drive a scan or its capability probe",
             "&& ingress.is_none()", "&& false"),
        ):
            self.check_rejected_replacements("family-pool-relay", law, original, (mutant,))

    def test_r112_sub_readers_stop_at_the_certified_upper_cut(self):
        for law, original, mutants in (
            ("SR1 cap the read at through", "request.open.through",
             ("cap", "cap.into_iter().chain(request.open.through).max()")),
            ("SR1 validate the limit and its precise evidence", "end: open.through,", ("end: None,",)),
            ("SR1 close after delivering the completed cut", "progress, end: open.through, through, whole_commit: after_event.is_none(),",
             ("progress, end: open.through, through, whole_commit: true,",)),
        ):
            self.check_rejected_replacements("sub-reader-common-to", law, original, mutants)

    def test_rx1_routed_owner_feed_mutants(self):
        for law, original, mutant in (
            ("an empty or unscoped opening cannot cross pools and owner reads use the authorized route",
             "require_owner_scope(origin.authorized_pool.is_some(), false)?;", ""),
            ("an empty or unscoped opening cannot cross pools and owner reads use the authorized route",
             "if !enters_scoped(cross_pool, scoped) {", "if false {"),
            ("an empty or unscoped opening cannot cross pools and owner reads use the authorized route",
             "OwnerFeedPort::open(Arc::clone(&routes.heads), owner, authorized_pool,",
             "OwnerFeedPort::open(Arc::clone(&routes.heads), owner, routes.ingress.pool(),"),
            ("RX1 the authorized pool must equal the logical route",
             "!in_pool(&self.binding.pool, authorized_pool)", "false"),
            ("RX1 the keeper witness and the pin come from the installed owner head",
             "self.head.named_feed_hold(name, after, witnessed, bound)", "forwarded_pin"),
            ("RX1 a named owner pin binds regardless of the owner stream id",
             "if let Some(id) = open.pin_id {", "if let Some(id) = open.pin_id.filter(|_| snapshot.seat.database == open.database.uuid()) {"),
            ("RX1 coverage names the logical database and its birth key",
             "authorize_database(owner_pool, self.database().0, &birth_key,\n            &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Read), now)",
             "authorize_database(owner_pool, stream.database, &birth_key,\n            &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Read), now)"),
            ("RX1 each interest chain is readmitted against the routed proof",
             "chains.subscription(chain, origin.proof, opener, now)",
             "chains.subscription(chain, ConnectionProof::Keyed(chain_subject), opener, now)"),
            ("RX1 the release declares the owner relay feature",
             '"changes.owner-relay",', '"changes.future-owner-relay",'),
            ("RX1 a target has the watch and archive reader for both owner feeds",
             "self.pool_watch.as_ref().is_some() && self.sealed_changes_reader.as_ref().is_some()",
             "self.pool_watch.as_ref().is_some()"),
            ("RX1 negotiation and advertisement use the target owner's installed feed routes",
             "require_features(metadata, self.supports_owner_feeds(), self.family_member_routing().is_some(), self.supports_owner_counters())",
             "require_features(metadata, self.supports_owner_counters(), self.family_member_routing().is_some(), self.supports_owner_counters())"),
            ("RX1 negotiation and advertisement use the target owner's installed feed routes",
             "advertised_capabilities(self.supports_owner_feeds(), self.family_member_routing().is_some(), self.supports_owner_counters())",
             "advertised_capabilities(true, self.family_member_routing().is_some(), self.supports_owner_counters())"),
        ):
            self.check_rejected_replacements("owner-feed-routed", law, original, (mutant,))

    def test_r112_sub_readers_require_the_same_live_pin(self):
        for law, original, mutants in (
            ("R112 resolve the named enrollment against keeper expiry and the pinned cursor",
             "let live = pin.filter(|pin| pin.holds(Some(witnessed)));", ("let live = pin;",)),
            ("R112 bind the opener and recheck the same pin around each live page",
             "self.require_history_pin(request.after).await?;\n        page.transpose().map", ("page.transpose().map",)),
            ("R112 bind the opener and recheck the same pin around each live page",
             "live_feed_hold(&expected.name, after, Some(expected))", ("live_feed_hold(&expected.name, after, None)",)),
            ("R112 check the same pin on a freshly opened Home before releasing an owner archive page",
             "self.archive_pin(request, pool, current.home(), pin.as_ref()).await?", ("self.archive_pin(request, pool, home, pin.as_ref()).await?",)),
        ):
            self.check_rejected_replacements("sub-reader-pin-bound", law, original, mutants)

    def test_owner_single_log_refuse_never_placed(self):
        shell = "owner-single-log"
        law = "SHARD-v2 §9 owner reads do not refuse never-placed databases"
        for original, refusal in (
            ("let floor = archive.floor();\n        if after < floor.position {",
             "if archive.home().placed_from().is_none() { return Err(invalid_owner_feed()); }"),
            ("home.check_not_undone(request.after).map_err(|error| refusal(&error))?;",
             "if home.shard_placement().mark_fold_state().placed_from() == 0 { return Err(Reason::InvalidRequest(Default::default())); }"),
            ("let limit = through.min(home.cut().basis.version());",
             "if home.meta.placed_from().is_none() { return Err(missing()); }"),
        ):
            self.check_forbidden_replacements(shell, law, original, (f"{refusal}\n        {original}",))

    def test_owner_single_log_evidence_mutants(self):
        for law, original, mutant in (
            ("SHARD-v2 §9 Home completeness is capped at the captured durable head and opens its Exact frame",
             "let limit = through.min(home.cut().basis.version());", "let limit = through;"),
            ("SHARD-v2 §9 a partial cursor finishes the same commit before advancing",
             "if partial && after <= limit { Some(after) }", "if partial && after <= limit { Some(limit) }"),
            ("SHARD-v2 §9 Home completeness is capped at the captured durable head and opens its Exact frame",
             "first.filter(|(version, _)| *version == cut)", "first.filter(|(version, _)| *version >= cut)"),
            ("SHARD-v2 §9 the verified Home tiling derives from an authenticated single-log frame",
             "Ok(Verified { version: v, window: *window, owner_page })", "Ok(Verified { version: v, window: CellRange::ALL, owner_page })"),
            ("SHARD-v2 §9 the single-log frame witnesses its own signed time",
             "(Some(time), Some(SingleLogTimeWitness::Judge)) => Ok(Some(time)),", "(Some(_), Some(SingleLogTimeWitness::Judge)) => Ok(Some(Timestamp(0))),"),
            ("SHARD-v2 §9 a pass with a single-log opening verifies the existing read frame",
             "core::verify_single_log_owner_cut(&frame, database, at.position, selection, &kind, &mut state.history, state.keepers.as_deref())",
             "trust_owner_tiling(&frame, database, at.position, selection, &kind, state)"),
        ):
            self.check_rejected_replacements("owner-single-log", law, original, (mutant,))

    def test_pool_selection_preserves_both_names_until_consumption(self):
        for law, original, mutant in (
            ("direct, owner and family selectors preserve both pool roles",
             "Selector::Through { destination: owner, home }", "Selector::Direct(owner)"),
            ("direct, owner and family selectors preserve both pool roles",
             "Selector::Through { destination: member_pool, home: root_pool }",
             "Selector::Through { destination: root_pool, home: member_pool }"),
            ("a selector replaces the target header with its exact encoded fields",
             "request.metadata_mut().insert_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(&target.encode_to_vec()));\n}",
             "request.metadata_mut().append_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(&target.encode_to_vec()));\n}"),
            ("only the sole target reaches both protobuf decode paths",
             "pool_rule::check_sole_header(values.next(), values.next())", "pool_rule::check_sole_header(values.next(), None)"),
            ("only the sole target reaches both protobuf decode paths",
             "PoolTarget::decode(bytes::Buf::chain(first, rest))", "PoolTarget::decode(bytes::Buf::chain(rest, first))"),
            ("the ingress consumes metadata only after both names survive admission",
             "pool_rule::read_selector(pool, authorized)", "pool_rule::read_selector(pool, None)"),
            ("the ingress consumes metadata only after both names survive admission",
             "metadata.remove_bin(POOL_TARGET_HEADER);", ""),
        ):
            self.check_rejected_replacements("cell-ingress", law, original, (mutant,))

    def test_cell_ingress_pool_authority_is_bound_to_the_certificate(self):
        self.check_rejected_replacements(
            "cell-ingress", "a request is authorized only for a live certificate's granted pool",
            "if !peer_step::may_ask_pool(WallTime::from_system_time(now).as_micros(), cutoff.as_micros(), self.pools.contains(target)) {",
            ("if !peer_step::may_ask_pool(WallTime::from_system_time(now).as_micros(), cutoff.as_micros(), true) {",
             "if now >= self.not_after || !self.pools.contains(target) {", "if !self.pools.contains(target) {"),
        )

    def test_cell_ingress_peer_requires_the_ingress_certificate_and_bound_request_origin(self):
        shell = "cell-ingress"
        self.check_rejected_replacements(shell, "only the same cell's ingress can assert a client origin",
            "may_open(pool_of(own), pool_of(&peer.scope), own.cell == peer.scope.cell, peer.scope.same_pool(own), holder, opens)",
            ("may_open(pool_of(own), pool_of(&peer.scope), true, peer.scope.same_pool(own), holder, opens)",
             "true"))
        self.check_rejected_replacements(shell, "the relay refuses a request naming a different pool",
            "if client.pool != connection.0.as_str() {", ("if false {",))
        self.check_rejected_replacements(shell, "client issuer trust belongs to the ingress identity's cell",
            "if !scope.is_ingress() || &scope.cell != clients.cell() {", ("if !scope.is_ingress() {",))

    def test_cell_ingress_cross_pool_origin_restricts_target_dispatch(self):
        for law, original, mutant in (
            ("the relay decodes the certified home when it differs from the target",
             "Some(PoolName::try_from(client.authorized_pool).map_err(|_| routed_origin_refused())?)", "None"),
            ("the relay decodes the certified home when it differs from the target",
             "listener: ListenerAuth::Tls, remote", "listener: ListenerAuth::Plain, remote"),
            ("a cross-pool origin reaches only an allowlisted path",
             "origin.authorized_pool.is_some() && authorized_pool_feature(request.uri().path()).is_none()", "false"),
            ("a cross-pool origin requires a scoped handler",
             "!matches!(route, Route::OwnerChanges | Route::OwnerSealedChanges | Route::FamilyMember | Route::FamilyRelayCapabilities)", "false"),
        ):
            self.check_rejected_replacements("cell-ingress", law, original, (mutant,))

    def test_cell_ingress_checks_the_exact_pool_before_dispatch_and_fences_the_answer(self):
        for law, original, mutant in (
            ("ingress strips the caller marker and asks the selected pool for its own witness",
             "if ask_pool {", "if !ask_pool {"),
            ("ingress strips the caller marker and asks the selected pool for its own witness",
             "if !report_deadline {", "if report_deadline {"),
            ("deadline and disconnect preserve the claim of each handed-off call",
             "loss(passed_deadline(&error), pin, error)", "loss(passed_deadline(&error), FeedPin::Unasked, error)"),
            ("deadline and disconnect preserve the claim of each handed-off call",
             "loss(passed_deadline(error), effect, ())", "loss(passed_deadline(error), RefusalEffect::NotApplied, ())"),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "let pool = admit_route(&mut request, &client, now, remote)?;", "let pool = sni_pool;"),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "Forward::Direct => Arc::clone(&self).channel(pool, hint, watch).await?",
             "Forward::Direct => Arc::clone(&self).channel(sni_pool, hint, watch).await?"),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "forward_family(request, client, hint, remote, pool,", "forward_family(request, client, hint, remote, sni_pool,"),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "sent.store(true, Ordering::SeqCst);", ""),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "let after_handoff = forwarded_effect(request.uri().path());",
             "let after_handoff = RefusalEffect::NotApplied;"),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "set_routed_client(request.headers_mut(), &target.pool, authorized_pool, key, remote);",
             "set_routed_client(request.headers_mut(), &target.pool, &target.pool, key, remote);"),
            ("each forwarded call's stream inherits the pool answer cutoff before returning the reply",
             "self.admit_answer(&mut response, bounded, &channel.peer, &fence, &anchor, after_handoff)?;", "let _ = fence;"),
            ("each forwarded call's stream inherits the pool answer cutoff before returning the reply",
             "Ok(rtdb_grpc::egress::fenced(response, fence, connection, clock))", "Ok(rtdb_grpc::egress::fenced(response, Arc::default(), connection, clock))"),
            ("each forwarded call's stream inherits the pool answer cutoff before returning the reply",
             "ingress.forward(request, client, hint, remote, Arc::clone(&fence), Arc::clone(&sent)).await;",
             "ingress.forward(request, client, hint, remote, Arc::default(), Arc::clone(&sent)).await;"),
            ("the edge splices only a sole postgresql offer and terminates only a sole h2 offer",
             "offers.next().is_none().then_some(first)", "Some(first)"),
            ("the edge splices only a sole postgresql offer and terminates only a sole h2 offer",
             "Some(PGWIRE_ALPN) => {", "Some(_) => {"),
            ("the edge splices only a sole postgresql offer and terminates only a sole h2 offer",
             "pending.terminate(tls).await?", "pending.into_splice().0"),
            ("the one edge listener sends only terminated sessions to the RPC router",
             "splice.splice(client, pool, first).await", "http2(client).await"),
        ):
            self.check_rejected_replacements("cell-ingress", law, original, (mutant,))

    def test_cell_ingress_owner_relay_rejects_an_unauthorized_home_verb_and_cell(self):
        for law, original, mutants in (
            ("only allowlisted RPCs may select a home and every selected pool must be in the live certificate",
             "ingress_only_path(request.uri().path()), feature.is_some(), &target.pool,", ("ingress_only_path(request.uri().path()), true, &target.pool,", "false, feature.is_some(), &target.pool,")),
            ("only allowlisted RPCs may select a home and every selected pool must be in the live certificate",
             "let key = client.authorize(authorized_pool, now).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;",
             ("let key = [0; 32];", "let key = client.authorize(&target.pool, now).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;")),
            ("the owner relay allowlist names exactly Changes and SealedChanges",
             'data_paths::SEALED_CHANGES.as_bytes()',
             ('data_paths::READ.as_bytes()',)),
            ("the ingress dispatch channel is authenticated through the cell peer dialer",
             "dialer.open_ingress_http2(&pool, &member).await",
             ("dialer.open_unchecked(&member).await",)),
            ("the ingress dispatch channel is authenticated through the cell peer dialer",
             "Self::connect(dialer, expected, member)",
             ("Self::connect(dialer, home, member)",)),
            ("the ingress dials an authenticated member of the exact pool in its own cell",
             "if peer.scope.pool() != pool.as_str() || !peer.scope.is_data() || peer.role != PoolRole::Member",
             ("if peer.scope.pool() != pool.as_str() || peer.role != PoolRole::Member",)),
            ("cross-pool calls require target support for interpreting the routed home",
             "ingress_step::relay_requirement(authorized_pool != &target.pool, feature)",
             ("ingress_step::relay_requirement(false, feature)",)),
            ("cross-pool calls require target support for interpreting the routed home",
             'request.headers_mut().append("x-rtdb-require", http::HeaderValue::from_static(feature));',
             ("",)),
            ("a Cell call that names an unknown feature is refused before its path is read",
             "if let Err(status) = require_known_features(request.headers()) {",
             ("if false {",)),
            ("feature matching uses the complete release manifest",
             "known_feature(crate::verbs::data_features(), name)", ("true",)),
            ("every requirement is parsed and judged in header order up to the first error",
             "headers.get_all(REQUIRE_HEADER)", ("headers.get(REQUIRE_HEADER)",)),
            ("only a met feature or served revision admits a call",
             "accepted: accepted.accepts(served)", ("accepted: true",)),
            ("Data requires the listener offer and non-Data has no offer",
             "|name| Some(offered(name))", ("|_| Some(true)",)),
            ("only a feature of the release passes outside the Data service",
             "Asked::Feature { known: has_feature(name), offered: offered(name) },",
             ("Asked::Feature { known: true, offered: offered(name) },",)),
        ):
            self.check_rejected_replacements("cell-ingress", law, original, mutants)

    def test_typed_busy_mutants(self):
        connection_overload = "Reason::Overloaded(Overloaded { dimension: OverloadDimension::Connections.into() })"
        for law, original, mutants in (
            ("hosted Busy names its producer and only a dimensioned overload uses Overloaded",
             "Reason::Busy(Busy { code: code.to_owned() })",
             (connection_overload, 'Reason::Busy(Busy { code: "busy".into() })')),
            ("the hosted adapter projects every Busy through the typed renderer",
             "return Some(busy_refusal(kind, error.diagnostic_code()));",
             (f"return Some({connection_overload});",)),
            ("adapter status details project every Busy through the typed renderer",
             "Fallback::Busy(kind) => return busy_refusal(kind, error.diagnostic_code()),",
             (f"Fallback::Busy(_) => return {connection_overload},",)),
            ("the route wins before the leaf and a specialized limit needs its own diagnostic",
             "has_code(error, rtdb_index::errors::VECTOR_WORK.name)", ("true", "false")),
            ("an unread evidence refusal preserves transport metadata and leaves the effect open",
             "Refusal::new(reason, RefusalEffect::MayHaveApplied)", ("Refusal::new(reason, RefusalEffect::NotApplied)",)),
            ("adapter local anomaly status uses the shared typed renderer",
             "effect: RefusalEffect) -> Status {\n    let reason = reason_for_anomaly(&error);",
             (f"effect: RefusalEffect) -> Status {{\n    let reason = {connection_overload};",)),
            ("adapter local anomaly status uses the shared typed renderer",
             "after_handoff: bool) -> Status {\n    let reason = reason_for_anomaly(&error);",
             (f"after_handoff: bool) -> Status {{\n    let reason = {connection_overload};",)),
            ("adapter relay anomaly status uses the shared typed renderer",
             "let reason = anomaly.as_ref().map(reason_for_anomaly).unwrap_or_else(|| reason_for_code(error.code()));",
             ("let reason = reason_for_code(error.code());",)),
            ("a bare resource exhaustion status does not invent an overload dimension",
             "Code::ResourceExhausted => busy_refusal(BusyKind::ResourceExhausted, Kind::Busy(BusyKind::ResourceExhausted).name()),",
             (f"Code::ResourceExhausted => {connection_overload},",)),
            ("a status replaces any prior detail with the supplied encoded error",
             "status.metadata_mut().insert_bin(", ("status.metadata_mut().append_bin(",)),
            ("the relay reads the same binary header through the canonical error decoder",
             "error_codec::decode_error_bytes(&bytes).ok()", ("error_codec::decode_error_bytes(&[]).ok()",)),
            ("the error writes the actual effect including doubt from a prior attempt",
             "effect: table::effect_number(native.effect()),", ("effect: table::effect_number(native.kind.effect()),",)),
            ("missing and unknown effects reach the prior-use decision unchanged",
             "wire.diagnostics.as_ref().map(|diagnostics| diagnostics.effect)",
             ("Some(1)", "wire.diagnostics.as_ref().map(|diagnostics| diagnostics.effect).or(Some(1))")),
            ("native gRPC errors carry the producer's Busy code",
             "busy_code: native.busy_code().map(str::to_owned),", ("busy_code: None,",)),
            ("relayed gRPC errors retain the producer's Busy code",
             "anomaly = anomaly.with_busy_code(code.clone());", ("let _ = code;",)),
            ("pgwire emits the Busy code independently of the detail format",
             "fields.push((ANOMALY_CODE_FIELD, code));", ("let _ = code;",)),
            ("only an absent database is refused Gone",
             "        NotFoundKind::Database | NotFoundKind::NoHead => true,",
             ("        NotFoundKind::Database | NotFoundKind::NoHead | NotFoundKind::MissingObject => true,",)),
            ("only an absent database is refused Gone",
             "        Fallback::NotFound(missing) => absent_reason(missing),",
             ("        Fallback::NotFound(_) => Reason::Gone(Gone::default()),",)),
            ("only the reader of the head register says that a database has no head",
             "        Refusal::NotFound => crate::log_error(error),", ("        Refusal::NotFound => no_head(),",)),
            ("a segment the keepers do not hold is a missing part of the history",
             "SegmentLogError::NotFound | SegmentLogError::RootAbsent => crate::errors::REFUSED_NOT_FOUND,",
             ("SegmentLogError::NotFound => crate::errors::UNKNOWN_DATABASE,\n        SegmentLogError::RootAbsent => crate::errors::REFUSED_NOT_FOUND,",)),
            ("a missing object or gap is not read as a position below the feed floor",
             "rtdb_value::error::Kind::NotFound(NotFoundKind::NotRetained | NotFoundKind::CutRetired)",
             ("rtdb_value::error::Kind::NotFound(_)",)),
        ):
            self.check_rejected_replacements("typed-busy", law, original, mutants)
        self.check_forbidden_replacements(
            "typed-busy", "an upstream resource refusal becoming watch admission overload",
            "Err(reason) => WatchFrame::Refusal(proto::Refusal::for_verb(Verb::WatchSession, reason, true)),",
            ("Err(reason) => {\n"
             "    let reason = match reason {\n"
             "        proto::refusal::Reason::Busy(ref busy) if busy.code == "
             "rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted).name() => watch_bytes_refusal(),\n"
             "        reason => reason,\n"
             "    };\n"
             "    WatchFrame::Refusal(proto::Refusal::for_verb(Verb::WatchSession, reason, true))\n"
             "}",),
        )

    def test_whole_stream_mutants(self):
        for law, original, mutant in (
            ("every client of the services reads whole answers",
             "                Self { inner: Grpc::new(WholeAnswers::of(inner)) }", "                Self { inner: Grpc::new(inner) }"),
            ("the native client reads whole answers",
             "Self { inner: Grpc::new(WholeAnswers::of(inner)) }", "Self { inner: Grpc::new(inner) }"),
            ("every answer of a listener ends in order only after its status",
             "whole_answer(response).map(|body| {", "response.map(|body| {"),
            ("the listener takes a request for whole only where its client ended it",
             "arrived(whole_request(request), clock.as_ref())", "arrived(request, clock.as_ref())"),
            ("the cell ingress hands on only whole requests and answers",
             "whole_request(request.map(Body::new))", "request.map(Body::new)"),
            ("the cell ingress hands on only whole requests and answers",
             "Ok(rtdb_grpc::egress::fenced(response, fence, connection, clock))", "Ok(response)"),
            ("only the verified hint can delegate to the body",
             "answer_end_hint(self.read)", "None"),
            ("the bodies decide by the verified steps",
             "answer_step(this.read, part)", "(this.read, Given::Part)"),
        ):
            self.check_rejected_replacements("whole-stream", law, original, (mutant,))
        for law, original, mutant in (
            ("no gRPC client reads an answer without the check of its end",
             "tonic::client::Grpc::new(WholeAnswers::of(channel(stream.into_stream()).await.map_err(refused)?))",
             "tonic::client::Grpc::new(channel(stream.into_stream()).await.map_err(refused)?)"),
            ("no other place serves gRPC without the check of the end of its answers",
             ".add_service(WholeAnswers::of(self.clone()))", ".add_service(self.clone())"),
        ):
            self.check_forbidden_replacements("whole-stream", law, original, (mutant,))

    def test_one_listener_mutants(self):
        for law, original, mutant in (
            ("default listener limits use milliseconds",
             "Duration::from_millis(limits.handshake_ms)", "Duration::from_secs(limits.handshake_ms)"),
            ("default listener limits use milliseconds",
             "Duration::from_millis(limits.initial_ms)", "Duration::from_millis(limits.maximum_ms)"),
            ("the listener samples free permits from each pool",
             "self.permits.available_permits() as u64", "refusals.available_permits() as u64"),
            ("the listener samples free permits from each pool",
             "refusals.available_permits() as u64", "self.permits.available_permits() as u64"),
            ("each failed accept sleeps for the next configured pause before retrying",
             "next_pause(paused, config.backoff_initial, config.backoff_max)", "next_pause(None, config.backoff_initial, config.backoff_max)"),
            ("each failed accept sleeps for the next configured pause before retrying",
             "paused = Some(backoff);", "paused = None;"),
            ("each failed accept sleeps for the next configured pause before retrying",
             "monotonic.sleep(backoff).await;", ""),
            ("service capacity comes from the configured limit",
             "listen_step::capacity(config.max_connections)", "config.max_connections"),
            ("refusals use the same configured limit",
             "listen_step::capacity(self.config.max_connections)", "self.config.max_connections"),
            ("the alarm deducts elapsed time",
             "Duration::from_nanos(spent)", "Duration::from_nanos(0)"),
            ("the alarm deducts elapsed time",
             "monotonic.sleep(left).await", "monotonic.sleep(Duration::MAX).await"),
            ("TLS admission checks the negotiated protocol before serving",
             "listen_step::permits_alpn(alpn_protocols, stream.alpn_protocol())", "listen_step::permits_alpn(&[], stream.alpn_protocol())"),
            ("the listener gives a place as its step says",
             "Arrival::Refuse | Arrival::Close => None,", "Arrival::Refuse | Arrival::Close => self.permits.clone().try_acquire_owned().ok(),"),
            ("the listener gives a place as its step says",
             "matches!(arrival, Arrival::Refuse)", "matches!(arrival, Arrival::Close)"),
            ("the listener gives a place as its step says",
             "let _permit = refusal_permit;", "drop(refusal_permit);"),
            ("only the first-byte wait starts at connection acceptance",
             "first: Wait::new(config.handshake_timeout, Some(0))", "first: Wait::new(config.handshake_timeout, None)"),
            ("only the first-byte wait starts at connection acceptance",
             "taken: Wait::new(config.unread, None)", "taken: Wait::new(config.unread, Some(0))"),
            ("the listener uses the saturated clock",
             "listen_step::clock_nanos(span.as_nanos())", "span.as_nanos() as u64"),
            ("every accepted stream has its limits before it is served",
             "stream.permit = Some(permit);", "drop(permit);"),
            ("every accepted stream has its limits before it is served",
             "            stream.inner = Box::new(Patient::new(stream.inner, &self.config, self.metrics.clone(), self.monotonic.clone()));\n", ""),
            ("a wait is counted and ended by the step",
             "Alarm::Expire => return true,", "Alarm::Expire => return false,"),
            ("a wait is counted and ended by the step",
             "listen_step::after_poll(self.since, waits, now, nanos(self.limit))", "listen_step::after_poll(None, waits, now, nanos(self.limit))"),
            ("a wait is counted and ended by the step",
             "self.since = since;", "self.since = waits.then_some(now);"),
            ("a wait is counted and ended by the step",
             "self.alarm = None;", ""),
            ("first-byte expiry observes the actual read poll",
             "if this.first.since.is_some() {", "if true {"),
            ("first-byte expiry observes the actual read poll",
             "this.first.overdue(polled.is_pending(), now,", "this.first.overdue(false, now,"),
            ("unread expiry observes the actual write poll",
             "this.taken.overdue(polled.is_pending(), now,", "this.taken.overdue(polled.is_pending(), 0,"),
            ("unread expiry observes the actual write poll",
             "this.taken.overdue(polled.is_pending(), now,", "this.first.overdue(polled.is_pending(), now,"),
        ):
            self.check_rejected_replacements("one-listener", law, original, (mutant,))
        self.check_forbidden_replacements(
            "one-listener", "a connection accepted outside the one listener",
            "    accept.run(move |stream| {\n        let (admission, admitted)",
            ("    let stream = listener.accept().await?;\n    accept.run(move |stream| {\n        let (admission, admitted)",
             "    axum::serve(listener, router).await?;\n    accept.run(move |stream| {\n        let (admission, admitted)"),
        )
