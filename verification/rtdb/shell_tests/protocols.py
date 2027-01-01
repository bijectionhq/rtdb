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
             "step::unread_detail(error.as_ref().is_some_and(key_is_closed))", "step::unread_detail(false)"),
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
             "decides_fork: reason.as_ref().is_some_and(reports_fork_state)", "decides_fork: true"),
            ("the metadata view uses the metadata fork and effect",
             "metadata_only: error.feature.is_some()", "metadata_only: false"),
            ("missing diagnostics supply an unspecified effect",
             "map_or(error_wire::OutcomeEffect::Unspecified as i32, |diagnostics| diagnostics.effect)",
             "map_or(error_wire::OutcomeEffect::NotApplied as i32, |diagnostics| diagnostics.effect)"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_erasure_chain_binds_the_position_and_the_signed_issuer(self):
        for law, original, mutant in (
            ("An erase follows the entire verified chain from the requested database to the issuer",
             "ancestry::leads_to(self.database, &births, child, position.0)",
             "ancestry::leads_to(self.database, &births, child, 0)"),
            ("An erase follows the entire verified chain from the requested database to the issuer",
             "answer::verify_erasure(certificate, &self.database, &child, self.origin(pool), slot)?;",
             "answer::verify_erasure(certificate, &self.database, &self.database, self.origin(pool), slot)?;"),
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

    def test_typed_query_wire_bindings(self):
        filters = "Typed predicates preserve keyset, logical structure and membership residuals"
        shape = "Typed queries check the continuation, bind both total coordinates and keep predicates local to fusion components"
        total = "A present total frame uses the checked pair without defaults"
        join = "A ranked join validates the left limit before encoding the selected page"
        standalone = "Standalone rankings forward the selected page through the same encoder"
        page = "Ranked pages preserve index, projection, limit, cursor and search operands"
        for law, original, mutant in (
            (filters, "wire_keyset_step(keyset_to_wire(key), side)", "wire_keyset_step(keyset_to_wire(key), KeysetSide::After)"),
            ("Join and series encoders use the original typed selection and direction",
             "encode_step::join_selection_step(shape_step::join_source_step(shape),",
             "encode_step::join_selection_step(shape_step::join_source_step(&Shape::Count),"),
            (join, "rank.join_left_limit().map_err(Status::invalid_argument)?;", ""),
            (join, "shape_step::rank_page_step(rank)", "shape_step::rank_page_step(&Shape::Count)"),
            (join, "left: Some(join_selection_to_wire(left)?),", "left: None,"),
            (standalone, "shape_step::rank_page_step(shape)", "shape_step::rank_page_step(&Shape::Count)"),
            (standalone, "Left::Vector(vector) => q::Shape::Vector(vector),", "Left::Vector(_) => return Ok(None),"),
            (page, "let index = page.index.clone();", "let index = String::new();"),
            (page, "let project = Some(projection_to_wire(page.project));", "let project = None;"),
            (page, "let limit = page.limit;", "let limit = 0;"),
            (page, "let after = page.after.as_ref().map(ranked_cursor_to_wire);", "let after = None;"),
            (page, "query: query.clone(), project, limit, after", "query: String::new(), project, limit, after"),
            (page, "probe.iter().map(|value| value.0).collect()", "probe.iter().rev().map(|value| value.0).collect()"),
            (page, "nearness: near.map(nearness_to_wire), within:", "nearness: None, within:"),
            (page, "within: within.map(|distance| distance.0),", "within: None,"),
            (page, "area: Some(area_to_wire(area)?), project, limit, after", "area: None, project, limit, after"),
            ("Join and series encoders use the original typed selection and direction",
             "shape_step::series_direction_step(direction)", "shape_step::series_direction_step(&rtdb_read::query::SeriesDirection::Ascending)"),
            (filters, "Wire::Or(filters(terms))", "Wire::And(filters(terms))"),
            (filters, "residual: residual.as_deref().map(|operand| filter_to_wire(operand).into()),", "residual: None,"),
            (shape, "let section_after = check_continuation(query, section_after)?;", "check_continuation(query, section_after)?;"),
            (shape, "sealed.cut().position()), sealed", "0), sealed"),
            (shape, "continuation_step(requested, authenticated,", "continuation_step(None, authenticated,"),
            (shape, "total_frame::fields(frame.live_at.0, frame.moving_valid_time)", "total_frame::fields(0, false)"),
            (shape, "shape_step::predicate_step(&query.shape,", "shape_step::predicate_step(&Shape::Count,"),
            (total, "total_frame::read(frame.live_at_micros, frame.moving_valid_time)", "total_frame::read(frame.live_at_micros, Some(false))"),
        ):
            self.check_rejected_replacements("queries-filter", law, original, (mutant,))

    def test_submit_refusal_unit_and_gap(self):
        pair = "An erased mutation reports its own ordinal and the erased unit"
        gap = "Each resolution gap uses the checked report and forwards the original refusal"
        for law, original, mutant in (
            (pair, "mutation_index: index(*mutation), unit: Bytes::copy_from_slice(unit)", "mutation_index: None, unit: Bytes::copy_from_slice(unit)"),
            (pair, "unit: Bytes::copy_from_slice(unit)", "unit: Bytes::new()"),
            (gap, "unresolved(Gap::DeferredReservation)", "unresolved(Gap::MissingEvidence)"),
            (gap, "UniqueUnread => Unique", "UniqueUnread => DeferredReservation"),
            (gap, "submit_refusal(database, refusal)", "submit_refusal(database, &tx::Refusal::InvalidKey)"),
        ):
            self.check_rejected_replacements("binding-cross-owner", law, original, (mutant,))

    def test_typed_answer_evidence_and_time_columns(self):
        evidence = "Typed answers check their local evidence before interpreting a description, section or ranked page"
        times = "A typed row answer checks system time cardinality before pairing rows and keeps a present empty column"
        for law, original, mutant in (
            (evidence, "step::local_evidence(summary.is_some(), wire.witness.is_some())",
             "step::local_evidence(summary.is_some(), false)"),
            (evidence, "step::local_evidence(summary.is_some(), rows.resume.is_some())",
             "step::local_evidence(false, rows.resume.is_some())"),
            (evidence, "step::section_footprint(section_footprint, footprint)", "section_footprint"),
            (times, "step::system_column(rows.len(), system_from)", "step::system_column(0, system_from)"),
            (times, "if system_from.is_some() {", "if !extras.is_empty() {"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (mutant,))

    def test_typed_answer_component_columns(self):
        forms = "Direct answer payloads keep their variant and pass the fusion header check before decoding components"
        fusion = "Fused pages check every component column before encoding hits or pairing component evidence"
        summary = "Only summary answers forward their section footprint in the summary field"
        for law, original, mutant in (
            (forms, "$to::$name $payload", "$to::Count(0)"),
            (forms, "fused_answer(fused, summary)?", "fused_answer(fused, None)?"),
            (forms, "step::fused_header(summary.is_some(), fused.components.len()", "step::fused_header(false, fused.components.len()"),
            (fusion, "step::fused_columns(footprints, served, truncated, rtdb_read::query::MAX_FUSE_COMPONENTS)",
             "step::fused_columns(footprints, served, truncated, usize::MAX)"),
            (fusion, ".zip(columns.truncated)", ".zip(columns.truncated.iter().rev())"),
            (fusion, "truncated: Some(*truncated)", "truncated: Some(false)"),
            (summary, "Answer::Total { .. } => section_footprint.map(&footprint)", "Answer::Total { .. } => None"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (mutant,))

    def test_erasure_certificate_binds_subject_and_content(self):
        law = "An erasure binds the requested database and issuer to the entire certificate except its proof"
        for original, mutant in (
            ("proof: Bytes::new(), ..certificate.clone()", "proof: certificate.proof.clone(), ..certificate.clone()"),
            ("kind: Kind::Erasure,", "kind: Kind::PoolWatch,"),
            ("subject: digest([database, issuer])", "subject: digest([issuer, database])"),
            ("Sha256::digest(unsigned.encode_to_vec())", "Sha256::digest(certificate.erasure_id.as_ref())"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_fork_birth_identity_and_writer(self):
        child = "A fork birth opens the given frame and names the requested child"
        form = "A birth uses the seal and opening of its own variant"
        proof = "A birth requires an exact whole seal, its certified writer and matching birth form"
        for law, original, mutant in (
            (child, "birth.child().0 != child", "false"),
            (child, "frame.forked_birth(facts)?", "frame.birth(facts)?"),
            (form, "(&forked.sealed, &forked.frame, false)", "(&forked.sealed, &forked.frame, true)"),
            (form, "(&created.sealed, &created.frame, true)", "(&created.sealed, &created.frame, false)"),
            (proof, "step::seal_is_whole(sealed.kind() == proto::SealKind::Exact, genesis.len(), seal.len())", "true"),
            (proof, "id, genesis, seal, &frame.payload, frame.batch_index, &frame.tags,",
             "id, genesis, seal, &[], frame.batch_index, &frame.tags,"),
            (proof, "self.admit_writer(&frame)?;\n        let birth = frame.birth(&AlignedFacts)?;",
             "let birth = frame.birth(&AlignedFacts)?;"),
            (proof, "step::birth_form_matches(birth.created().is_some(), created)", "true"),
        ):
            self.check_rejected_replacements("fork-discard-fence", law, original, (mutant,))

    def test_strict_scan_cursor_and_signed_history_handoff(self):
        handoff = "Strict scans authenticate the exact query, selected certificate and writer before handing paired cursor tokens to held history"
        shape = "Strict scan successors come only from the single continuing section without another cursor"
        for law, original, mutant in (
            (handoff, "step::scan_item(queries.len(), strict)", "step::scan_item(1, strict)"),
            (handoff, "let frame = decode_single_log_frame(opening)?;\n        self.admit_writer(&frame)?;",
             "let frame = decode_single_log_frame(opening)?;"),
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
            (values, "Part::List(values) => encode_list(encoder, values, encode_typed_value)", "Part::List(_) => encoder.begin_list(0)"),
            (typed, "Scope::Member, name, value, value.is_null()", "Scope::Member, name, value, false"),
            (typed, "encoder.begin_struct(non_null.len())", "encoder.begin_struct(fields.len())"),
            (arrow, "Scope::Member, field.name().as_str(), col", "Scope::Column(Some(95)), field.name().as_str(), col"),
            (arrow, "entries.sort_unstable_by(|left, right| left.0.cmp(right.0));", ""),
            (rows, "named_field(scope, name, value, value.is_null())", "named_field(audit_step::Scope::Member, name, value, value.is_null())"),
            (rows, "named_field(scope, name, col, col.is_null(row))", "named_field(scope, name, col, col.is_null(0))"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_answer_claim_framing(self):
        write = "An answer seal writes activation, scope, subject and content in order"
        read = "The answer reader checks arity, reads three fixed digests and rejects trailing bytes"
        for law, original, mutant in (
            (write, ".u64(self.activation)", ".u64(0)"),
            (write, ".bytes(&self.scope).bytes(&self.subject)", ".bytes(&self.subject).bytes(&self.scope)"),
            (read, "answer_step::is_claim(decoder.array()?)", "answer_step::is_claim(4)"),
            (read, "decoder.finished().then_some", "true.then_some"),
            (read, "let (scope, subject, content)", "let (subject, scope, content)"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_signed_batch_identity_and_standing(self):
        segment = "The signed batch supplies the segment name and genesis to the certified decoder"
        standing = "The cut standing comes from the signed tip of the scoped segment"
        for law, original, mutant in (
            (segment, "CertifiedSegment::decode(id, genesis, self.writers)", "CertifiedSegment::decode(genesis, id, self.writers)"),
            (standing, "signed_tip(signed, &segment, seal)?", "signed_tip(signed, &segment, &[])?"),
            (standing, "reaches(tip, segment.opened_after(), cut.position)", "reaches(tip, segment.opened_after(), 0)"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_commit_hold_and_clock_wire_projections(self):
        write = "A commit proof travels with its own kind and all its bytes"
        identity = "A delete carries the exact database and compared revision"
        ruling = "The proof belongs to the requested database"
        read = "Keeper votes count only as an append proof of the frame's own segment that holds the frame's batch"
        project = "The adapter preserves the optional proof kind and bytes through decoding and verification at the signed cut"
        for law, original, mutant in (
            (write, "kind: proof.kind as u32, bytes: proof.bytes.clone()", "kind: 1, bytes: proof.bytes.clone()"),
            (write, "kind: proof.kind as u32, bytes: proof.bytes.clone()", "kind: proof.kind as u32, bytes: Default::default()"),
            (read, "if !commit_proof_step::is_append(self.kind) { return Err(Invalid::Malformed); }", ""),
            (read, "genesis.bytes() == segment.bytes()", "true"),
            (identity, "order.database_id.0.to_vec()", "Vec::new()"),
            (identity, "Some(order.expected_version)", "None"),
            (ruling, "&told.database_id, &order.database_id.0", "&told.database_id, &told.database_id"),
            (read, "voted == *seal", "true"),
            (read, "&[], std::slice::from_ref(&voted)", "&[], &[]"),
            (read, "votes.check(&SegmentRef::new(segment.clone()), seal, between, trust)",
             "votes.check(&SegmentRef::new(segment.clone()), &voted, &[], trust)"),
            (project, "CommitProof::from_wire(wire.kind, wire.bytes.clone()).ok_or(Invalid::Malformed)).transpose()",
             "CommitProof::from_wire(wire.kind, wire.bytes.clone())).flatten().map(Ok).transpose()"),
            (project, "kind: wire.kind, bytes: &wire.bytes", "kind: wire.kind, bytes: &[]"),
            (project, "commit::verify_at(verifier, envelope(wire),", "commit::verify_at(verifier, None,"),
            (project, "Cut::new(database, version), header_digest", "Cut::new(database, 0), header_digest"),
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
            (access, "Total => Total = 11,", "Total => OrderedIndexSeek = 3,"),
            (access, "VectorExact => VectorExact = 7,", "VectorExact => VectorApproximate = 8,"),
            (strategy, "RankSpatialRegion => RankSpatialRegion = 27,", "RankSpatialRegion => RankSpatialDistance = 28,"),
            (strategy, "RankFused => RankFused = 30,", "WindowMaterializedSort => GroupIndexOnly = 20,"),
            (strategy, "plan.is_well_formed(), strategy, Some(work)", "true, strategy, Some(work)"),
            (strategy, "path, executor: executor.map(requirement),", "path, executor: None,"),
            (strategy, "exact, fallback: exact_fallback.is_some(), join: has_join", "exact, fallback: false, join: true"),
            (requirement, "Executor::IndexOnlyCount => Method::IndexOnlyCount", "Executor::IndexOnlyCount => Method::IndexOnlyRows"),
            (requirement, "Executor::StrictScan => Method::StrictScan", "Executor::StrictScan => Method::TypedPages"),
            (tags, "read_tags(work.submit.is_some(),", "read_tags(false,"),
            (tags, "fallback_tag_step(tag, executor.map(requirement), work.exact_fallback)", "fallback_tag_step(tag, None, work.exact_fallback)"),
            (tags, "exact_fallback_from_wire(fallback)?", "exact_fallback_from_wire(0)?"),
            (counts, "access: work.access, executor: work.executor,", "access: work.access, executor: 1,"),
            (counts, "right: join.right_rows_examined", "right: join.left_rows_examined"),
            (counts, "total: work.rows_examined", "total: work.rows_returned"),
            (counts, "probes: join.right_probes", "probes: 1"),
            (counts, "completed_receipt_step(work.exact, exact_fallback.is_some(), join,", "completed_receipt_step(work.exact, false, None,"),
            (counts, "join, expect_plan, work.plan.as_ref()", "join, false, None"),
            (plan, 'ReceiptFault::Missing => "completed read query work is missing its plan receipt"',
             'ReceiptFault::Missing => "Describe query work must not carry a plan receipt"'),
            (plan, "exact_fallback, work.join.is_some())", "exact_fallback, true)"),
            (plan, "decode_plan(wire_plan, Some(stated))", "decode_plan(wire_plan, None)"),
            (plan, "decode_plan(wire_plan, Some(stated))", "decode_plan(&Default::default(), Some(stated))"),
            (plan, "plan_work(access, executor, work.exact,", "plan_work(access, None, true,"),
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
            (scope, "&mut oids, certificate.scan_window.is_some(), queries.len()", "&mut oids, false, 1"),
            (binding, "exact, scan_window, query_count,", "exact, exact.is_some(), 1,"),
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

    def test_cut_time_keeps_its_presence(self):
        for law, original, mutant in (
            ("Cut encoding keeps the position and delegates timestamp presence to the same cut",
             "frame_step::write_cut_time(position, cut.system_time.0)", "Some(cut.system_time.0)"),
        ):
            self.check_rejected_replacements("adapter-evidence", law, original, (mutant,))

    def test_version_observations_cannot_be_truncated_or_relabelled(self):
        self.check_rejected_replacements(
            "adapter-evidence", "Both directions zip the full admitted frame",
            "frame_step::exact_frame(expected.tables(), &observed.tables)?",
            ("(expected.tables(), &observed.tables)",))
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
            "The catalog name the node attached this database under.",
            ("Each node fixture explicitly opens its unprovisioned test attachments.",),
        )

    def test_embedded_work_class_mutants(self):
        for law, original, mutant in (
            ('the embedded catalog lookup admits only the name of its own region',
             'if name == self.name { Ok(self.database.catalog()) }', 'if true { Ok(self.database.catalog()) }'),
            ('a session of a database that is not attached is refused as one that was not granted',
             'assert_eq!(refusal.code, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED);', ""),
        ):
            self.check_rejected_replacements("authz-embedded-work-classes", law, original, (mutant,))

    def test_ffi_retained_release_mutants(self):
        for law, original, mutant in (
            ("the cursor schema ABI passes the caller handle and output to CursorSchema",
             "cursor_schema: handle_slot::<RtdbAbi, slots::CursorSchema, _>", "cursor_schema: unchecked_schema"),
            ("the cursor schema ABI passes the caller handle and output to CursorSchema",
             "A::invoke(handles, handle, argument)", "A::invoke(handles, 1, argument)"),
            ("the cursor schema ABI passes the caller handle and output to CursorSchema",
             "#[forbid(unsafe_code)]\n            {\n                Call { args: (handle, argument), error }",
             "#[allow(unsafe_code)]\n            {\n                Call { args: (handle, argument), error }"),
            ("CursorSchema checks output ownership before resolving the supplied cursor",
             "let out = out.output()?.empty_schema()?;", "let out = out.output()?;"),
            ("CursorSchema checks output ownership before resolving the supplied cursor",
             "handles.any_cursor(cursor)?, out", "handles.any_cursor(1)?, out"),
            ("the output address comes from the borrowed slot",
             "self.0.as_ptr() }", "std::ptr::null() }"),
            ("the output reads only the initialized Arrow callback",
             "callback.is_some()", "callback.is_none()"),
            ("the output reads only the initialized Arrow callback",
             "slot.as_ptr().wrapping_byte_add(H::RELEASE_OFFSET)", "slot.as_ptr()"),
            ("the boundary borrows exactly one checked release field",
             "std::ptr::slice_from_raw_parts(pointer, 1)", "std::ptr::slice_from_raw_parts(pointer, 2)"),
            ("the boundary borrows exactly one checked release field",
             "check_extent(pointer, 1, overflow)?;", ""),
            ("the Arrow Schema output selects its own release field",
             "unsafe impl ExportHeader for SchemaHeader {\n    const RELEASE_OFFSET: usize = std::mem::offset_of!(Self, release);",
             "unsafe impl ExportHeader for SchemaHeader {\n    const RELEASE_OFFSET: usize = std::mem::offset_of!(Self, private_data);"),
            ("the Arrow Array output selects its own release field",
             "output_owned::<ArrayHeader>(self)", "Ok(false)"),
            ("a live Arrow schema release callback prevents reuse of the output",
             "if self.is_owned()? {", "if false {"),
            ("batch slots require every requested Arrow header to be released",
             "self.is_owned()? || matches!(schema.as_ref()", "self.is_owned()? && matches!(schema.as_ref()"),
            ("the selected SQL cursor retains its delivery path",
             "fn any_cursor(&self, id: u64) -> Answer<AnyCursor> {\n        match self.get(id)?",
             "fn any_cursor(&self, id: u64) -> Answer<AnyCursor> {\n        match self.get(1)?"),
            ("C row and schema publication claim retained delivery after preparing the output",
             'if self.token.is_cancelled() { return Err(self.ended()); }\n'
             '        let mut state = self.state.lock();\n'
             '        Ok(accept(', 'let mut state = self.state.lock();\n        Ok(accept('),
            ("cursor schema cannot write Arrow output outside the cursor claim",
             "Ok(cursor.deliver_schema(|schema| arrow::export_schema(schema, cursor.region.memory()), |schema| { out.write(schema); })?)",
             "out.write(arrow::export_schema(cursor.schema(), cursor.region.memory())?); Ok(())"),
            ("retained delivery re-admits the original statement before checking its guard",
             "self.state.service.admit_retained_statement(read, cancellation).await?;", ""),
        ):
            self.check_rejected_replacements("authz-embedded-work-classes", law, original, (mutant,))

    def test_client_admission_ingress_mutants(self):
        self.check_forbidden_replacements(
            "authz-client-admission-ingress", "Native takes authority from a retired client admission tag",
            "principal: Arc::clone(admitted.principal()),", ("principal: client_admission_tag.principal(),",),
        )
        for law, original, mutant in (
            ("Native derives write authority from the admitted caller and checks erasure before database resolution",
             "call.caller.principal.require_erasure(&call.database).map_err(unasked)?;", ""),
            ("Data decodes a Submit and admits each of its rights before it asks for the writer",
             "let first_decoded = DecodedSubmit::decode(&first, first_wire_bytes, admitted.memory())?;", ""),
            ("Data decodes a Submit and admits each of its rights before it asks for the writer",
             "        for right in rights.iter() {\n            self.admit(&admitted, &name, right)?;\n        }\n", ""),
            ("only the original body replays a committed Submit after restore",
             'send(&mut client, submit_row(b"b")).await;', "send(&mut client, request.clone()).await;"),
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
             'let paged = matches!(shape, Some(Shape::Rows(_) | Shape::StrictScan(_) | Shape::Count(_)',
             'let paged = matches!(shape, Some(Shape::Rows(_) | Shape::Count(_)'),
            ('R105 a strict scan continuation routes to the sealed cut',
             'step::cursor_source(ranked_after(shape), joined_after(shape), query.section_after.as_ref(), paged)',
             'step::cursor_source(ranked_after(shape), joined_after(shape), None, paged)'),
            ('R105 a strict scan continuation routes to the sealed cut',
             'CursorSource::Section(after) => CursorCut::Section(SealedSectionCursor::from_wire(after)?.cut()),',
             'CursorSource::Section(_) => continue,'),
            ('R105 the resume remembers the pool-signed certificate',
             '*predecessor = Some(rtdb_adapter_api::evidence::certificate::scan_predecessor(certificate, opening));',
             '*predecessor = None;'),
        ):
            self.check_rejected_replacements('strict-scan-producer', law, original, (mutant,))

    def test_database_placement_authority_mutants(self):
        for law, original, mutant in (
            ("The admitted Admin Create goes to the Control placement port",
             "actor: actor.clone(), statement,\n        };", "actor: default_actor, statement,\n        };"),
            ("The receiving Control requires a live node and selects the pool from its certified identity",
             "self.plane.require_live_node(&peer, &pool).await?;\n        let now = rtdb_cell_registers::timing::wall_millis(self.plane.wall.as_ref());\n        request.admit",
             "let now = rtdb_cell_registers::timing::wall_millis(self.plane.wall.as_ref());\n        request.admit"),
            ("The receiving Control binds founder access and settlement to the same current receipt actor",
             "|| order.principal != principal {", "{"),
            ("The receiving Control binds founder access and settlement to the same current receipt actor",
             'DatabaseAudience::provision(self.actor.clone(), None)?', 'DatabaseAudience::provision(unrelated.clone(), None)?'),
            ("The receiving Control binds founder access and settlement to the same current receipt actor",
             "records.require_current_actor(cell, &self.actor).await.map_err(Anomaly::with_prior_use_unknown)?;", ""),
            ("Create never participates in same-pool writer forwarding",
             "Self::RetirePool { .. } | Self::Create { .. } | Self::ClearQuarantine", "Self::RetirePool { .. } | Self::ClearQuarantine"),
        ):
            self.check_rejected_replacements("founder-database-create", law, original, (mutant,))

    def test_admin_work_classes_mutants(self):
        for law, original, mutant in (
            ("Admin checks the exact proved actor and erasure before dispatch",
             "authority.authorize(&actor, action).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;", ""),
            ("Admin checks the exact proved actor and erasure before dispatch",
             'admin_step::configured_account(principal.role_session(), principal.proved_account()).ok_or_else(deny)?;',
             'if principal.role_session().is_some() { return Err(deny()); }'),
            ("Admin checks the exact proved actor and erasure before dispatch",
             'admin_step::configured_account(principal.role_session(), principal.proved_account()).ok_or_else(deny)?;',
             'if principal.role_session().is_some() { return Err(deny()); }'),
            ("Admin checks the exact proved actor and erasure before dispatch",
             'admitted.principal().require_erasure(name.as_str())', 'admitted.principal().authorize_whole(name.as_str(), Right::Write)'),
            ("Admin checks the exact proved actor and erasure before dispatch",
             "let actor = principal.stable_actor(&realm).ok_or_else(deny)?;",
             "let actor = TenantSelector::from_member(&realm, principal.tenant_member().ok_or_else(deny)?).ok_or_else(deny)?;"),
            ("Admin checks the exact proved actor and erasure before dispatch",
             "let actor = principal.stable_actor(&realm).ok_or_else(deny)?;",
             "let actor = principal.stable_actor(&admitted_cell).ok_or_else(deny)?;"),
            ("Admin Create and Delete both obtain their lifecycle and actor through admission",
             'self.admit(&admitted, DatabaseAdminAction::Delete { database }).map_err(before)?',
             "(self.0.lifecycle.clone().unwrap(), fallback_actor)"),
            ("both lifecycle verbs settle under the same current exact actor",
             "self.api.require_current_administrator(actor).await?;\n        response\n    }\n\n    async fn delete_name",
             "response\n    }\n\n    async fn delete_name"),
            ("both lifecycle verbs settle under the same current exact actor",
             "self.api.require_current_administrator(actor).await?;\n        response\n    }\n\n    async fn fork_database",
             "response\n    }\n\n    async fn fork_database"),
            ("database authority compares typed actors and keeps the creator verb separate",
             "matches!(action, rtdb_adapter_services::admin::database::DatabaseAdminAction::Create { .. }) && self.creators.contains(actor)",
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
             "if !covers(&route.value.pool, &rtdb_domain::feed_key::at_birth(&named.birth.feed_key, database))? { return Ok(None); }", ""),
        ):
            self.check_rejected_replacements("cell-published-audience", law, original, (mutant,))

    def test_copy_publication_mutants(self):
        for law, original, mutant in (
            ("Control judges the chain of a placed birth before it records anything",
             "self.desk.require_placed_caller(placed, &order, &request.audience, proof, self.chain_judge(pool)).await?;", ""),
            ("assigned lifecycle receipts bind both the stable member and exact actor",
             ".chain_update(member).chain_update(digest(Purpose::ReceiptOwner, actor))", ".chain_update(member)"),
        ):
            self.check_rejected_replacements("authz-copy-publication", law, original, (mutant,))

    def test_feed_visibility_refusal_mutants(self):
        for original, mutant in (
            ('ScopeFilter::Denied => {', "ScopeFilter::Denied => return Ok(()),\n        _ => {"),
            ('        ScopeFilter::Database => Ok(()),', '        ScopeFilter::Database | ScopeFilter::Denied => Ok(()),'),
            ('Err(proto::Reason::Unsupported(proto::Unsupported { feature: rtdb_trust::principal::ROW_VISIBILITY.into() }))',
             "Ok(())"),
        ):
            self.check_rejected_replacements(
                "scoped-feed-frontier",
                "a typed feed is refused to a reader who is not granted every row",
                original, (mutant,))

    def test_raw_change_feed_scope_mutants(self):
        for law, original, mutant in (
            ("native feed refuses before reading a cut",
             "if *admitted.reader_scope() != rtdb_domain::scope::ScopeFilter::Database {", "if false {"),
            ("named Data feeds refuse restricted readers before routing or opening history",
             "require_every_row(&admitted.principal().reader_scope(&open.database))", "Ok::<(), Reason>(())"),
            ("change interests check their own scope before opening authority",
             "require_every_row(&principal.reader_scope(opened.database.name()))?;", ""),
            ("owner feeds constrain both configured and capability readers",
             "        crate::protocol::change_feed::require_every_row(&scope)?;\n        Ok(scope)", "        Ok(scope)"),
            ("sealed feed refuses before archive open",
             "crate::protocol::change_feed::require_every_row(&scope)?;", ""),
            ("two worlds compare Native and Data feed refusals after one hidden commit",
             "assert_eq!(left_feeds, right_feeds);", "assert_eq!(left_feeds, left_feeds);"),
        ):
            self.check_rejected_replacements("scoped-feed-frontier", law, original, (mutant,))

    def test_bound_reopen_admission_mutants(self):
        for law, original, mutant in (
            ("a reopen wait is bound to the same placement throughout",
             "if !self.reopens(name, placement) { return waited; }",
             "if !self.reopening.lock().contains_key(name) { return waited; }"),
            ("a reopen wait is bound to the same placement throughout",
             "_ = clock.sleep_until(deadline) => return false,",
             "_ = clock.sleep_until(deadline) => return true,"),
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
             "self.catalog.reopen_settled(&self.name, token, self.monotonic.as_ref(), deadline).await",
             "self.catalog.reopen_settled(&self.name, token, self.monotonic.as_ref(), self.monotonic.now()).await"),
            ("held egress waits only for its producing placement",
             "current.attachment_generation().continues(token)",
             "current.attachment_generation().continues(current.attachment_generation())"),
        ):
            self.check_rejected_replacements("invisible-name", law, original, (mutant,))

    def test_a_delete_answers_gone_only_without_a_birth_record(self):
        self.check_rejected_replacements("disposal-tombstone",
            "an admin delete binds the installed database and the expected revision",
            "if self.installed(&name, db).await.map_err(before)? != db {", ("if false {",))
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
             'actor: operator_actor(&certified)', ('unchecked',)),
            ("the operator listener performs mutual TLS before constructing the actor",
             'admission.accept(stream, Duration::from_secs(10)).await', ('unchecked',)),
            ("the operator server registers one operator service",
             '.add_service(WholeAnswers::of(OperatorService { cell }))', ('unchecked',)),
            ("an account edit asks for the permit again and goes to the desk",
             "self.require_operator(operator).await?;\n        Ok(match self.desk.set_cell_account", ("Ok(match self.desk.set_cell_account",)),
            ("List dispatches through the same lifecycle desk as Set",
             "self.desk.list_cell_accounts(self.home_account()?, after.as_ref(), limit).await",
             ("self.desk.list_cell_accounts(self.home_account()?, None, limit).await",)),
            ("List seeks exclusively with a bounded page and one continuation witness",
             "self.register.list_page(&prefix, after.as_ref().map(RegisterKey::as_str), limit)",
             ("self.register.list_page(&prefix, None, limit)",
              "self.register.list_page(&prefix, after.as_ref().map(RegisterKey::as_str), limit + 1)")),
            ("List reads every returned account from its current durable register",
             "let record = self.current(&account).await?.ok_or_else(||", ("let record = cached.ok_or_else(||",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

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

    def test_drop_carries_its_admitted_scope_into_the_lifecycle_record(self):
        shell = "cell-lifecycle-requests"
        self.check_rejected_replacements(
            shell, "drop dispatches the decoded serving scope",
            "backend.drop_database(decoded).await",
            ("backend.drop_database(request).await",),
        )
        self.check_rejected_replacements(
            shell, "drop records the caller label and admitted writer epoch",
            'req.scope.writer_epoch, req.caller_label.to_vec(), req.expected_version,',
            ('0, req.caller_label.to_vec(), req.expected_version,', 'req.scope.writer_epoch, Vec::new(), req.expected_version,'),
        )

    def test_native_submit_evidence_and_mutation_carriers(self):
        for law, original, mutant in (
            ("the data writer sees only its own unordered frame at the original charge",
             "frame.database.0, writer.database.0", "frame.database.0, frame.database.0"),
            ("the data writer sees only its own unordered frame at the original charge",
             "DataFrame::Decode(size) => size", "DataFrame::Decode(_) => 0"),
            ("the data writer sees only its own unordered frame at the original charge",
             "if incarnation.is_some() {", "if false {"),
            ("a validation binds the receipt database and the exact head log before returning the validated cut",
             "receipt.basis.database_id(), receipt.adapter.as_ref()", "database.0, receipt.adapter.as_ref()"),
            ("a validation binds the receipt database and the exact head log before returning the validated cut",
             "native_step::validates(db_log.bytes(), head.cut.log.bytes())", "native_step::validates(db_log.bytes(), db_log.bytes())"),
            ("a validation binds the receipt database and the exact head log before returning the validated cut",
             "cut: Some(submit_cut_to_wire(database, *head))", "cut: None"),
            ("definitions preserve their uncovered fields",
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

    def test_read_and_drop_bind_the_answer_to_the_database(self):
        for law, original in (
            ("the read basis includes the complete route identifier",
             "identifies(&cut.database_id, &bound.0)"),
            ("drop rejects a receipt for a different database after handoff",
             "identifies(&dropped.database_id, database.as_bytes())"),
        ):
            self.check_rejected_replacements("adapter-controls", law, original, ("true",))

    def test_erase_status_binds_the_database_and_decoded_ledger_position(self):
        for law, original, mutants in (
            ("erase status dispatches on the decoded database",
             "match admit(bound, &request.database.0) {\n        Ok(()) => status(request).await,",
             ("match admit(bound, &bound.0) {\n        Ok(()) => status(request).await,",)),
            ("a port gets only a request that names the bound database",
             "Ok(()) => status(request).await,\n        Err(reason) => Err(reason),",
             ("Ok(()) | Err(_) => status(request).await,",)),
            ("a writing port gets only a request that names the bound database",
             "Ok(()) => raise(request.floor).await,\n        Err(reason) => Err(WriteRefused::settled(reason)),",
             ("Ok(()) | Err(_) => raise(request.floor).await,",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "let (position, ordinal) = request.operation.ok_or(Reason::InvalidRequest(Default::default()))?;",
             ("let (position, ordinal) = (rtdb_value::coord::Version(1), 0);",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "rtdb_submit::submit::erasure_id(position, ordinal)",
             ("rtdb_submit::submit::erasure_id(position, 0)",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "adapter_step::erasure_status(position.0, erased.basis.position(), attested, Status::Destroyed, Status::Pending)",
             ("adapter_step::erasure_status(position.0, position.0, attested, Status::Destroyed, Status::Pending)",
              "adapter_step::erasure_status(position.0, erased.basis.position(), true, Status::Destroyed, Status::Pending)")),
            ("erase status checks writer scope and reads the decoded erasure position",
             "if error.code == rtdb_database::errors::UNKNOWN_ERASURE {",
             ("if error.category() == rtdb_value::error::AnomalyCategory::NotFound {",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "births.iter().map(birth_cut_evidence)", ("births.iter().take(0).map(birth_cut_evidence)",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "issuer_database_id: issuer.map(to_wire),",
             ("issuer_database_id: None,",)),
            ("erase status checks writer scope and reads the decoded erasure position",
             "&mut certificate, &request.database.0, &erased.basis.database_id(), origin, &signer,",
             ("&mut certificate, &request.database.0, &request.database.0, origin, &signer,",)),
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
            "submitted, relay_effect(Verb::Transact)).await;", ("submitted, RefusalEffect::MayHaveApplied).await;",))
        self.check_forbidden_replacements(
            "adapter-controls", "a door of a write that sets by hand whether the write stands",
            "self.restore_cut_proof(receipt, cut).await?",
            ("self.restore_cut_proof(receipt, cut).await.map_err(Anomaly::with_prior_use_unknown)?",))
        self.check_rejected_replacements(
            "adapter-controls", "subscription rejection routes the named reason through the redaction filter",
            "super::anomaly_refusal(error), Reason::InvalidRequest(Default::default()),",
            ("super::anomaly_refusal(error), Reason::Unavailable(Empty {}),",))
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
            "reason, effect: RefusalEffect::MayHaveApplied, evidence: None, appended_nothing,", ("reason, effect: RefusalEffect::NotApplied, evidence: None, appended_nothing,",))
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
             "match admit(bound, &request.database.0) {\n        Ok(()) => raise(request.floor).await,",
             ("match admit(bound, &bound.0) {\n        Ok(()) => raise(request.floor).await,",
              "match admit(bound, &request.database.0) {\n        Ok(()) => raise(Version(0)).await,")),
            ("raise floor reply binds its requested cut, bounds and database",
             "floors::admit_raise(&request.database.0, request.floor.0, raised)",
             ("floors::admit_raise(&[0; 16], request.floor.0, raised)",
              "floors::admit_raise(&request.database.0, raised.requested, raised)")),
        ):
            self.check_rejected_replacements("adapter-controls", law, original, mutants)

    def test_named_feed_pin_controls_bind_the_decoded_database_and_order(self):
        for law, original, mutants in (
            ("history evidence directory calls pass decoded database identities",
             "backend.lineage(database, challenge).await", ("backend.retained_floor(database).await",)),
            ("history evidence directory calls pass decoded database identities",
             "directory::retained_floor_reply(&database_id, &retained)?;", ("",)),
            ('a client takes a placed history pin only from its own database and only when recorded after its cursor',
             'answers::from_database(database.id(), &receipt.database_id)?;', ('',)),
            ('a client takes a placed history pin only from its own database and only when recorded after its cursor',
             'if !step::pin_advances(pin.after.0, recorded.basis.version().0) { return Err(malformed()); }', ('',)),
            ('a history pin is placed and released only for the decoded database and under the name of its owner',
             'crate::protocol::database::admit(self.database_id(), &order.database_id).map_err(WriteRefused::settled)?;\n'
             '        let id = order.id', ('let id = order.id',)),
            ('a history pin is placed and released only for the decoded database and under the name of its owner',
             'port.release_pin(&name).await', ('port.release_pin("").await',)),
        ):
            self.check_rejected_replacements("history-evidence-requests", law, original, mutants)

    def test_a_threshold_root_needs_k_distinct_signers(self):
        shell = "threshold-root"
        self.check_rejected_replacements(
            shell, "a public call is admitted before any credential or chain is read",
            "let seat = admission_step::seat(route);",
            ("let _early = Credentials::parse(headers)?;\n        let seat = admission_step::seat(route);",
             "let _chain = login::capability_chain(headers)?;\n        let seat = admission_step::seat(route);",
             "let seat = admission_step::seat(Route::Ordinary);"))

    def test_exact_seal_binds_the_cut_to_an_authenticated_batch_member(self):
        for law, original, replacements in (
            ("a stated version is compared with the version its frame states, never with a log position",
             "(Some(_), None) | (None, Some(_)) => return Err(invalid()),",
             ("(Some(_), None) | (None, Some(_)) => return Ok(()),",)),
            ("a seal shown for a cut requires a verified frame of its database at exactly its version",
             "!same_evidence_bytes(opened.database().as_slice(), database) || ",
             ("",)),
            ("a seal shown for a cut requires a verified frame of its database at exactly its version",
             "facts.home_version(&opened.opening)? != version",
             ("facts.home_version(&opened.opening)? < version", "Version(opened.at().0) != version", "false")),
            ("only an inline Exact batch can open a cut with the supplied payload, index and tags",
             "sealed.kind() == proto::SealKind::Exact, genesis.len(), seal.len()",
             ("true, genesis.len(), seal.len()",)),
            ("only an inline Exact batch can open a cut with the supplied payload, index and tags",
             "&frame.payload, frame.batch_index, &frame.tags,",
             ("&frame.payload, 0, &frame.tags,", "&frame.payload, frame.batch_index, &[] as &[bytes::Bytes],")),
            ("a covering seal or an empty genesis or seal cannot open a cut",
             "    exact && genesis > 0 && seal > 0\n}",
             ("    genesis > 0 && seal > 0\n}", "    exact && seal > 0\n}", "    exact && genesis > 0\n}")),
            ("the opening decodes the batch of the named segment and retains the supplied index and tags",
             "step::same_segment(genesis.id().0, segment.0)",
             ("step::same_segment(segment.0, segment.0)",)),
            ("the opening decodes the batch of the named segment and retains the supplied index and tags",
             "BatchOpening::decode(batch_index, tags)?",
             ("BatchOpening::decode(0, tags)?",)),
            ("the verified opening uses its own batch position, payload, genesis, seal and path",
             "VerifiedOpening::verify(self.position()?, self.opening.clone(),",
             ("VerifiedOpening::verify(self.seal.last, self.opening.clone(),",)),
            ("the verified opening uses its own batch position, payload, genesis, seal and path",
             "self.path.index).ok_or(Invalid::Seal)",
             ("0).ok_or(Invalid::Seal)",)),
            ("authentication precedes construction of the opening at the checked position",
             "crate::writer_evidence::authenticate_frame(genesis, seal, &opening, payload, path, at, replication)?;",
             ("",)),
            ("authentication precedes construction of the opening at the checked position",
             "Ok(Self { at: HomeLsn(at.0), opening })",
             ("Ok(Self { at: HomeLsn(seal.last.0), opening })",)),
            ("the aligned version comes from the authenticated header at the verified position",
             "header.coordinates()?.version(frame.at())",
             ("Ok(Version(frame.at().0))",)),
            ("the selected index lies inside a nonempty batch within the segment bounds",
             "previous < base - 1 || previous >= last || last > allowed",
             ("previous >= last || last > allowed", "previous < base - 1 || last > allowed", "previous < base - 1 || previous >= last")),
            ("the selected index lies inside a nonempty batch within the segment bounds",
             "index >= last - previous",
             ("index > last - previous",)),
            ("the selected index lies inside a nonempty batch within the segment bounds",
             "Some(previous + 1 + index)",
             ("Some(last)", "Some(previous + index)")),
            ("the seal check requires a matching segment, exact position, valid shape and verified commitment",
             "Some(position) => position == at, None => false",
             ("Some(position) => position >= at, None => false", "Some(position) => position == at, None => true")),
            ("the seal check requires a matching segment, exact position, valid shape and verified commitment",
             "if named != segment || !placed || !shaped",
             ("if !placed || !shaped", "if named != segment || !shaped", "if named != segment || !placed")),
            ("the seal check requires a matching segment, exact position, valid shape and verified commitment",
             "    verifies(commitment)\n}",
             ("    true\n}",)),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, replacements)

    def test_exact_seal_cannot_omit_its_kind(self):
        kind = 'proto::SealKind::Exact => step::SealForm::Exact(seal.batch_fields().map_or(0, |[_, genesis, _]| genesis.len())),'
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
        shape = "structural decoding checks hosted scope and both supplied identifiers"
        for original, mutant in (
            ("crate::frame_header::is_local_cell(&genesis.log_ref.cluster)", "false"),
            ("&genesis.id().0.to_be_bytes(), &segment,", "&segment, &segment,"),
            ("&genesis.log_ref.log.0.to_be_bytes(), &database,", "&database, &database,"),
        ):
            self.check_rejected_replacements("seal-evidence", shape, original, (mutant,))
        self.check_rejected_replacements(
            "seal-evidence", "replication selection checks the standard shape before the single keeper shape",
            "|| genesis.well_formed_with_replication(Replication::LocalSingleKeeper)", ("|| true",),
        )
        self.check_rejected_replacements(
            "seal-evidence", "wire tags are bounded before conversion to whole digests",
            "check::tag_count_fits(tags.len(), MAX_APPEND_RECORDS)", ("true",),
        )
        law = "historical admission binds the supplied cell database and segment to a certified writer"
        named = "cell.as_bytes(), &database, named.cluster.as_str().as_bytes(), &named.log.0.to_be_bytes(),"
        self.check_rejected_replacements(
            "seal-evidence", law, named, (named.replace("cell.as_bytes()", "named.cluster.as_str().as_bytes()"),),
        )
        self.check_rejected_replacements(
            "seal-evidence", law, "|| verify_writer(writer.genesis(), trust),", ("|| Ok(()),",),
        )

    def test_an_inline_custody_seal_must_verify_and_hold_the_cut(self):
        guard = ("let (writer, verified) = verified_exact_seal(sealed)?;\n"
                 "    if !verified.holds(Lsn(at)) {")

    def test_park_checks_tenure_and_records_the_end_before_certification(self):
        for original, replacement in (
            ("ready.seat.park_cold().await", "other.park_cold().await"),
            ("serving.holds(epoch)", "true"),
            ("observed.record.value.require_not_moving()?;\n        let standing = observed.standing.clone();",
             "let standing = observed.standing.clone();"),
            ("decision_now(&observed)?", "standing_decision(*writer_epoch, standing)?"),
            ("self.keep_receipt(db, epoch, through, parked.last.as_ref()).await?",
             "self.keep_receipt(db, epoch, Lsn(0), parked.last.as_ref()).await?"),
            ("self.commit_park(db, &judged, epoch, end, &change)", "self.commit_park(db, &judged, epoch, end, &ParkChange::Idle)"),
            ("self.certify_parked(db).await;", ""),
            ("self.packet_of_end(db, through).await?", "self.packet_of_end(db, Lsn(0)).await?"),
            ("root: &root, digest, packet: &packet", "root: &root, digest: [0; 32], packet: &packet"),
        ):
            self.check_rejected_replacements(
                "seal-evidence", "the observed tenure parks its own seat and records and certifies the parked end",
                original, (replacement,),
            )

    def test_park_keeps_the_exact_receipt_and_checks_archived_and_rebuilt_packets(self):
        for original, replacement in (
            ("is_of_end(last.cursor().through().0, at.0)", "true"),
            ("is_of_end(cursor.through().0, at.0)", "true"),
            ("archived.filter(|packet| is_of_end(packet.last().0, at.0))", "archived"),
            ("&ParkedSeal { writer_epoch, sealed }", "&ParkedSeal { writer_epoch: 0, sealed }"),
            ("self.kept_packet(db, Some(seal.digest()), at)", "self.kept_packet(db, None, at)"),
            ("&& is_of_end(packet.last().0, at.0)", ""),
            ("seal.opened(self.own.log.as_ref(), db, at)?;", ""),
            ("seal.first(), frames, seal.proof().clone()", "at, frames, seal.proof().clone()"),
            ("packet.verify(self.own.log.as_ref()).map_err(StorageRefusal::anomaly)?;\n        Ok(packet)", "Ok(packet)"),
            ("packet.verify(self.own.log.as_ref()).map_err(StorageRefusal::anomaly)?;\n            return Ok(Some(packet));",
             "return Ok(Some(packet));"),
        ):
            self.check_rejected_replacements(
                "seal-evidence", "a park keeps only a receipt ending at the parked position and verifies the packet for certification",
                original, (replacement,),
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
             'outcome.get("TerminalSealed")', 'outcome.get("Dropped")'),
            ("seal-evidence", "the writer checks both inventories before activating lifecycle",
             "records.require_versioned_terminal_evidence(&cell).await?;", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_terminal_fence_is_kept_from_the_parked_register(self):

        law = "fence-backed evidence binds the database, epoch, cut and chain"
        for original, mutant in (
            ("claim.writer_epoch, u128::from_be_bytes(claim.database), claim.through", "writer_epoch, 0, 0"),
            ("writer_epoch, checkpoint.log_ref.log.0, checkpoint.through.0", "claim.writer_epoch, checkpoint.log_ref.log.0, checkpoint.through.0"),
            ("u128::from_be_bytes(claim.database)", "checkpoint.log_ref.log.0"),
            ("checkpoint.log_ref.log.0, checkpoint.through.0", "checkpoint.log_ref.log.0, claim.through"),
            ("checkpoint.bytes() == bytes", "true"),
            ("checkpoint.genesis().log_ref == checkpoint.log_ref", "true"),
            ("checkpoint.chain == claim.chain", "true"),
            ("matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. })", "true"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (mutant,))

    def test_fenced_receipts_bind_the_certified_cut_and_keep_batch_evidence_separate(self):
        for law, original, replacement in (
            ("batch coverage without a frame requires an Exact seal",
             "batch_admissible(sealed.kind() == proto::SealKind::Exact,", "batch_admissible(true,"),
            ("batch coverage without a frame requires an Exact seal",
             "WriterSegment::decode(database.0, segment, genesis).and_then(|writer| writer.verify(seal))",
             "WriterSegment::decode(database.0, segment, genesis).and_then(|writer| writer.read(seal))"),
            ("a parked head is shown only at the end of its log, and a seal shown with it ends its batch there",
             "directory_step::parked_fits(parked.opaque_root_digest.len(), parked.through, head.at)",
             "directory_step::parked_fits(parked.opaque_root_digest.len(), parked.through, parked.through)"),
            ("a parked head is shown only at the end of its log, and a seal shown with it ends its batch there",
             "Ok(end) if end.0 == parked.through => Ok(()),", "Ok(_) => Ok(()),"),
            ("a parked head is shown only at the end of its log, and a seal shown with it ends its batch there",
             "Some(Evidence::FenceBacked(_)) => Err(invalid_head()),", "Some(Evidence::FenceBacked(_)) => Ok(()),"),
            ("the terminal receipt returns the verified evidence from its create-only register",
             "if evidence.digest() != expected_digest {", "if false {"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))


    def test_replay_charges_the_original_wire_size_once(self):
        for law, original, changed in (
            ("log and recovery image decodes share one charged projection",
             "codec.open(at, frame, purpose)", "codec.open(at, frame, OpeningPurpose::Read)"),
            ("log and recovery image decodes share one charged projection",
             "decoded(codec, at, codec.open_image(at, image)?)", "decoded(codec, at, codec.open_image(Lsn(1), image)?)"),
            ("log and recovery image decodes share one charged projection",
             "entry, charge, digest: header.digest(), masking, imported", "entry, charge: 0, digest: header.digest(), masking, imported"),
            ("log and recovery image decodes share one charged projection",
             "digest: header.digest(), masking, imported", "digest: [0; 32], masking, imported"),
            ("log and recovery image decodes share one charged projection",
             "sections, Some(Box::new(cut))", "sections, None"),
        ):
            self.check_rejected_replacements("standing", law, original, (changed,))

    def test_receipt_packets_bind_the_recorded_decision_and_time(self):
        for law, original, replacement in (
            ("a reply behind a recorded receipt fails only with an unknown outcome",
             "-> AfterApply<(Receipt, Option<CommittedPacket>)> {", "-> Result<(Receipt, Option<CommittedPacket>)> {"),
            ("a reply behind a recorded receipt fails only with an unknown outcome",
             "Box::pin(self.adapter_packet(&receipt, requirement)).await?", "None"),
            ("a fresh exact submit faults rather than replying without evidence",
             "PacketCheck::Unproven => Err(Anomaly::from_code(crate::errors::SUBMIT_UNSEALED,", "PacketCheck::Unproven => Err(Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE,"),
            ("reopening derives the original receipt from the durable Home row",
             "!stored.same_recorded_decision(receipt)", "false"),
            ("reopening derives the original receipt from the durable Home row",
             "self.adapter_packet(&stored, requirement).await", "self.adapter_packet(receipt, requirement).await"),
            ("exact submit retries use the original receipt position",
             "self.adapter_cut_evidence(receipt.basis.position())", "self.adapter_cut_evidence(0)"),
            ("exact submit retries use the original receipt position",
             "recorded.map(|time| time.0), receipt.system_time.0", "Some(receipt.system_time.0), receipt.system_time.0"),
            ("a local frame cannot be substituted for a retained Xact opening",
             "if !opens_frame(receipt) { return Ok(None); }\n        let head = adapter::Head", "let head = adapter::Head"),
            ("a local frame cannot be substituted for a retained Xact opening",
             "answer.matches_recorded_head(head)", "true"),
            ("only an applied batch or a signed refusal opens its frame",
             "receipt.decision.is_some(), matches!", "false, matches!"),
            ("a fresh erase faults rather than replying without evidence",
             "requirement == CommitRequirement::KeeperQuorum, replayed, packet.is_some()", "false, replayed, packet.is_some()"),
            ("a fresh erase faults rather than replying without evidence",
             "checked_packet(packet, requirement, receipt.replayed)", "checked_packet(packet, requirement, true)"),
            ("a fresh erase faults rather than replying without evidence",
             "missing?\n            }\n        };", "None\n            }\n        };"),
            ("only a replay without a quorum requirement can lack a packet",
             "if found || (replayed && !quorum) {", "if found || replayed {"),
            ("the recorded frame time must exist and equal the receipt time",
             "Some(time) => time == claimed, None => false", "Some(time) => time == claimed, None => true"),
            ("a tip that states versions is a committed frame at the head",
             "self.applied_packet(self.database.require_prefix()?.head).await", "Ok(None)"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_packet_lookup_keeps_the_applied_cut_and_append_proof(self):
        for law, original, replacement in (
            ("hosted original evidence checks its nominated database and version",
             "!frame.cut.is_at(cut.database_id(), position)", "false"),
            ("hosted original evidence checks its nominated database and version",
             "let packet = self.holding(log, at).await?;", "let packet = self.holding(log, at).await.ok().flatten();"),
            ("the receipt lookup uses the applied prefix and its own log",
             "self.packets().cut_packet(self.database.require_prefix()?, self.database.log().as_ref(), position).await", "Ok(None)"),
            ("the tip lookup refuses a position above the applied head",
             "!evidence_step::within_head(at.0, self.database.require_prefix()?.head.0)", "false"),
            ("exact retrieval checks memory then the archive at the same position",
             "self.archive(log).cut(at).await", "Ok(None)"),
            ("exact retrieval checks memory then the archive at the same position",
             "if let Some(packet) = self.kept.holding(at) { return Ok(Some(packet)); }", ""),
            ("the archive uses the reader database and log",
             "Archive::new(&self.store, &self.domain, self.database, log)", "Archive::new(&self.store, &self.domain, Uuid::nil(), log)"),
            ("a recent packet carries the verified append and every submitted frame",
             "CommittedPacket::acknowledged(&verified, records.into_iter().map", "CommittedPacket::acknowledged(&verified, records.into_iter().skip(1).map"),
            ("the writer installs the accepted group before keeping its packet",
             "self.install_group(&claim, frames, &anchors, packet, &now).await?", "unreachable!()"),
            ("the writer installs the accepted group before keeping its packet",
             "self.database.install_committed(state);", ""),
            ("the writer installs the accepted group before keeping its packet",
             "self.database.kept_packets.keep(packet, &self.database.options.memory);", ""),
            ("an acknowledged packet must end at the verified cursor of its database",
             "packet.last.0, cursor.through().0, packet.database == cursor.database()", "packet.last.0, packet.last.0, true"),
            ("memory returns only a held packet containing the requested position",
             "step::contains(commit.first.0, commit.last.0, at.0)", "true"),
            ("the log verifies evicted frames against their original proof",
             "packet.verify(log).map(|_| packet)", "Ok(packet)"),
            ("the pack lands before its keys and its keys before the index",
             "archive.keep(publication.store.as_ref(), &packets).await?", "archive.keep(publication.store.as_ref(), &[]).await?"),
            ("the pack lands before its keys and its keys before the index",
             "publication.keys.publish().await?;", ""),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_archive_packet_reads_distinguish_absence_from_damage(self):
        for law, original, replacement in (
            ("an archived cut selects the pack containing its position",
             "self.cut_in(pack.range, &self.key(pack.range)?, at).await", "self.cut_in(pack.range, &self.key(pack.range)?, pack.range.first).await"),
            ("a single cut reads one packet and rejects an empty page",
             "page.pop().ok_or_else(malformed).map(Some)", "Ok(page.pop())"),
            ("only a missing object turns an archive read error into absence",
             "error.code.is(&rtdb_unit_contract::error::MISSING_OBJECT), error", "true, error"),
            ("every decoded packet fits its slot and passes verification before delivery",
             "self.verified(&packet)?;", ""),
            ("every decoded packet fits its slot and passes verification before delivery",
             "step::page_packet(next, slot.first.0, packet.first().0, packet.last().0, range.last.0)", "true"),
            ("the archive checks packet ownership and asks its own log to verify the proof",
             "step::packet_owner(packet.database().uuid().as_u128(), self.database.as_u128())", "true"),
            ("the archive checks packet ownership and asks its own log to verify the proof",
             "packet.verify(self.log).map(drop).map_err(StorageRefusal::anomaly)", "Ok(())"),
            ("every offered packet is verified before encoding",
             "for packet in packets { self.verified(packet)?; }", ""),
            ("a conflicting object is reopened against the offered packets",
             "self.kept_pack(sealing, range, packets).await?", "bytes"),
            ("a conflicting pack must prove the same ordered frames",
             "for packet in &kept { self.verified(packet)?; }", ""),
            ("a conflicting pack must prove the same ordered frames",
             "eq(offered.iter().flat_map(CommittedPacket::frames))", "eq(kept.iter().flat_map(CommittedPacket::frames))"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_receipt_seals_follow_the_original_cut_until_its_pack_retires(self):
        for law, original, replacement in (
            ("collection retires packs strictly below the published floor",
             "index_step::seek(&self.packs, self.retired_through, position)",
             "index_step::seek(&self.packs, self.retired_through, Lsn(position.0 + 1))"),
            ("an applied reply never leaves without its own proved frame",
             "reply_step::decision_opens(applied.decision.as_ref().map(|decision| decision.salt.len()))", "true"),
            ("an applied reply never leaves without its own proved frame",
             "applied.batch_digest.len(), cut.is_some_and", "32, cut.is_some_and"),
            ("a kept packet opens the requested frame at its own position",
             "adapter_step::packet_offset(self.first.0, self.last.0, at.0)?;\n        self.frames.get",
             "adapter_step::packet_offset(1, self.last.0, at.0)?;\n        self.frames.get"),
            ("a kept packet opens the requested frame at its own position",
             "self.frames.get(usize::try_from(offset).ok()?)", "self.frames.first()"),
            ("a packet is proved whole and only up to its own last position",
             "packet_cursor(self.last.0, cursor.through().0,", "packet_cursor(self.last.0, self.last.0,"),
            ("a packet is proved whole and only up to its own last position",
             "self.database == cursor.database()", "true"),
            ("the archive reads the exact bytes of the packets that a page wants",
             "reader.read(start..last.bytes.end)", "reader.read(start..first.bytes.end)"),
            ("a pack that is held whole is measured by its own length", "bytes.len() as u64, range)?", "0, range)?"),
            ("the archive measures a pack against the selected unit",
             "reader.read(0..reader.plaintext_length())", "reader.read(0..pack::HEADER_BYTES as u64)"),
            ("the archive measures a pack against the selected unit",
             "&prefix, reader.plaintext_length(), range", "&prefix, 0, range"),
            ("the archive length comes from the same unit header as its reads",
             "pub fn plaintext_length(&self) -> u64 { self.header.plaintext_length() }\n\n    pub async fn read(",
             "pub fn plaintext_length(&self) -> u64 { 0 }\n\n    pub async fn read("),
            ("covered and parked cuts authenticate the same checked checkpoint packet",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, verify_signature)",
             "Self::opens_by(seal, checkpoint, checkpoint.through, SegmentHeader::id, chain_base, verify_signature)"),
            ("covered and parked cuts authenticate the same checked checkpoint packet",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, verify_signature)",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, |_| seal.previous, verify_signature)"),
            ("covered and parked cuts authenticate the same checked checkpoint packet",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, verify_signature)",
             "Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, |_, _, _, _| true)"),
            ('recovery opens only the image whose bytes the durable root of its database names',
             'intact(root.cursor().database() == database)?;', ''),
            ('recovery opens only the image whose bytes the durable root of its database names',
             'intact(root.matches(&bytes))?;', ''),
            ('recovery opens only the image whose bytes the durable root of its database names',
             'intact(projection.cut().database == database)?;', ''),
            ('recovery opens only the image whose bytes the durable root of its database names',
             'if holds { Ok(()) } else { Err(StorageRefusal::IntegrityFault) }', 'Ok(())'),
            ('recovery checks each record against its predecessor before it replays it above the root',
             'held.database == cut.database', 'true'),
            ('recovery checks each record against its predecessor before it replays it above the root',
             'held.version.0, cut.version.0, through.0, at.0, tip.0', 'held.version.0, cut.version.0, through.0, at.0, u64::MAX'),
            ('recovery checks each record against its predecessor before it replays it above the root',
             'intact(projection.cut() == cut)?;', ''),
            ('recovery checks each record against its predecessor before it replays it above the root',
             'through = at;', 'through = tip;'),
            ('recovery checks each record against its predecessor before it replays it above the root',
             'intact(through == tip)?;', ''),
            ("a parked head shows only a receipt opened for its database position and writer epoch",
             "cut_check_step::seal_applies(parked.writer_epoch, observed.writer_epoch())", "true"),
            ("a parked head shows only a receipt opened for its database position and writer epoch",
             "parked.sealed.opened(log.log.as_ref(), observed.db, through)", "parked.sealed.opened(log.log.as_ref(), observed.db, Lsn(0))"),
            ("a parked head shows only a receipt opened for its database position and writer epoch",
             "Err(error) if error.code == rtdb_log::errors::CUT_EVIDENCE => Ok(None),", "Err(_) => Ok(None),"),
            ("a parked head shows only a receipt opened for its database position and writer epoch",
             "root: *digest, sealed: kept_seal(records, cell, log, observed, *through).await?", "root: *digest, sealed: None"),
            ("a sealed cut opens through the retained view", "self.view.handle().read_cut_opening(position).await", "Ok(None)"),
            ("a cut opens through the applied prefix and the log of its own database, on a writer and on a follower",
             "cut_opening(self.database.require_prefix()?, self.database.log().as_ref(), position)",
             "cut_opening(self.database.require_prefix()?, other.as_ref(), position)"),
            ("a cut opens through the applied prefix and the log of its own database, on a writer and on a follower",
             "cut_opening(follower.committed().ok_or_else(not_applied)?, follower.log().as_ref(), position)",
             "cut_opening(follower.committed().ok_or_else(not_applied)?, self.log.as_ref(), position)"),
            ("a signed tip reaches a version only by the line its own batch's frame states",
             "let version = |at| line.version(at).map_err(|_| Invalid::Malformed);\n        Ok((version(HomeLsn(seal.last.0))?, version(HomeLsn(seal.commit.0))?))",
             "let version = |at| line.version(at).map_err(|_| Invalid::Malformed);\n        Ok((version(HomeLsn(seal.last.0))?, version(HomeLsn(seal.last.0))?))"),
            ("the restore opening follows the admitted acknowledgement and its published packet",
             "seat.admits_answer(&verified).await", "true"),
            ("the restore opening follows the admitted acknowledgement and its published packet",
             "CommittedPacket::acknowledged(&verified, records.into_iter().map(|record| record.frame).collect())",
             "CommittedPacket::acknowledged(&verified, Vec::new())"),
            ("the restore opening follows the admitted acknowledgement and its published packet",
             "Ok((published, restore_opening))", "Ok((published, None))"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_feed_positions_come_from_the_scoped_log(self):
        sample = "a hot sample retains its generation and standing revision through classification"
        scope = "feed observation and keeper reads use the log and database of the pool"
        page = "the keeper page preserves source and store before a wait advances its cursor"
        cursor = "a keeper joins at zero and continues only from its own stored position"
        for law, original, replacement in (
            (sample, "log.tip(id).await.map_err(StorageRefusal::anomaly)?", "Lsn(0)"),
            (sample, "if log.state(id).await.map_err(StorageRefusal::anomaly)?.as_ref() != Some(state)", "if false"),
            (sample, "if observed.tag != current.tag", "if false"),
            (sample, "hint.map(|at| at.0), through.0", "None, through.0"),
            (scope, "self.own.log.commits(source)", "other.log.commits(source)"),
            (scope, "self.own.scope.db(db), feed_key, hint", "self.own.scope.db(other), feed_key, hint"),
            (page, "page.from.store.0, page.next.store.0)", "page.next.store.0, page.next.store.0)"),
            (page, "if cursor.is_continued_by(page)", "if true"),
            (page, "if advance {\n                position.take(keeper, &page);", "if true {\n                position.take(keeper, &page);"),
            (cursor, "page.from.source == self.keeper && page.from.sequence == 0", "page.from.source == self.keeper"),
            (cursor, "page.continues(FeedCursor { source: self.keeper, store, sequence: wal_seq })", "true"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_installed_root_and_writer_replay(self):
        for law, original, replacement in (
            ("writer activation binds the installed root and replayed tip to the current seat",
             "self.open_leased(&lease).await", "self.open_leased(&other).await"),
            ("writer activation binds the installed root and replayed tip to the current seat",
             "opening.last_masking == root.last_masking", "true"),
            ("writer activation binds the installed root and replayed tip to the current seat",
             "prefix.verify_branch_prefix(log.log().as_ref(), log.codec()).await?", "true"),
            ("writer activation binds the installed root and replayed tip to the current seat",
             "writer.database() != self.database.db_log.database_id()", "false"),
            ("writer activation binds the installed root and replayed tip to the current seat",
             "self.database.installed_root_for_writer(), self.database.db_log.tip()", "self.database.installed_root_for_writer(), other.tip()"),
            ("writer activation binds the installed root and replayed tip to the current seat",
             "let base = root.opened()?;", "let base = other.opened()?;"),
            ("writer activation binds the installed root and replayed tip to the current seat",
             "lease.seat.require_current().await.map_err(StorageRefusal::anomaly)?;", ""),
            ("writer activation binds the installed root and replayed tip to the current seat",
             "writer_epoch.epoch, lease.through.0).opens(opened.0)", "writer_epoch.epoch, opened.0).opens(opened.0)"),
            ("writer activation binds the installed root and replayed tip to the current seat",
             "kept.serving(replayed)", "other.serving(replayed)"),
            ("writer activation binds the installed root and replayed tip to the current seat",
             "self.database.start_writer(writer_epoch, serving, restore_time_fence, first).await?;", ""),
            ("reopening replay advances within the requested end and the held stream",
             "state.stream_fixed.then_some(state.stream)", "None"),
            ("reopening replay advances within the requested end and the held stream",
             "Self::open(log, codec, catalogs, receipt_retention, end, expected).await",
             "Self::open(log, codec, catalogs, receipt_retention, end, None).await"),
            ("reopening replay advances within the requested end and the held stream",
             "Self::open_published(codec, catalogs, receipt_retention, end, expected).await",
             "Self::open_published(codec, catalogs, receipt_retention, end, None).await"),
            ("reopening replay advances within the requested end and the held stream",
             "if collected && !replay_step::opening_advances", "if !replay_step::opening_advances"),
            ("reopening replay advances within the requested end and the held stream",
             "catalogs.store.as_ref(), codec.database(), end,", "catalogs.store.as_ref(), codec.database(), Lsn::MAX,"),
            ("reopening replay advances within the requested end and the held stream",
             'if state.head != through { return Err(invalid("The image of the published root',
             'if false { return Err(invalid("The image of the published root'),
            ("reopening replay advances within the requested end and the held stream",
             "if !replay_step::opening_advances(state.opened.0, newer.opened.0) {", "if false {"),
            ("reopening replay advances within the requested end and the held stream",
             "installed_root(log, codec.database_id()).await?", "installed_root(log, other).await?"),
            ("reopening replay advances within the requested end and the held stream",
             "if !replay_order::admits_checkpoint(through.0, end.0) {\n            return Err(trimmed(",
             "if false {\n            return Err(trimmed("),
            ("reopening replay advances within the requested end and the held stream",
             ".image_of_root(codec.database(), &root)", ".image_of_root(codec.database(), &other)"),
            ("reopening replay advances within the requested end and the held stream",
             'if state.head != through { return Err(invalid("The image of the installed root',
             'if false { return Err(invalid("The image of the installed root'),
            ("reopening replay advances within the requested end and the held stream",
             "stream.check_aligned(state.head, state.version_at(state.head)?)?; }\n        state.consumed",
             "}\n        state.consumed"),
            ("reopening replay advances within the requested end and the held stream",
             "state.consumed = Some(root.cursor().clone());", "state.consumed = None;"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "Ok((_, image)) => database.newer_published_root(image, end).await?", "Ok((_, image)) => image"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "newer.through > image.through", "newer.through >= image.through"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "self.store.as_ref(), self.options.database, end,", "self.store.as_ref(), self.options.database, Lsn(0),"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "let installed = self.log().durable_root(self.db_log.database_id()).await.map_err(StorageRefusal::anomaly)?\n            .ok_or_else",
             "let installed = self.log().durable_root(other).await.map_err(StorageRefusal::anomaly)?\n            .ok_or_else"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "image_of_root(self.options.database, &installed)", "image_of_root(self.options.database, &other)"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "seat_step::RootFailure::Read(error) => error,", "seat_step::RootFailure::Read(error) => Self::root_damaged_error(error),"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "database.store.as_ref(), database.options.database, Some(end),\n                ).await?;\n                if let Ok(Some(newer)) = candidate.undamaged()",
             "database.store.as_ref(), database.options.database, None,\n                ).await?;\n                if let Ok(Some(newer)) = candidate.undamaged()"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "return Err(damaged);", "return Ok(());"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "ReadHead::Recorded => image.through", "ReadHead::Recorded => end"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "ReadHead::Latest => end", "ReadHead::Latest => image.through"),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "database.stand_on_root(opening, state, through).await?;", ""),
            ("the reader uses the selected image for the recorded cut and the sampled end for latest",
             "if opening_step::needs_suffix(self.require_prefix()?.head.0, through.0)", "if false"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_pre_takeover_look_uses_a_published_root_only_with_a_sampled_end(self):
        law = "the reader uses the selected image for the recorded cut and the sampled end for latest"
        for original, replacement in (
            ("Ok(end) => Some(end),", "Ok(_) => None,"),
            ("error.code == rtdb_log::errors::LOG_UNAVAILABLE => None,", "error.code != rtdb_log::errors::LOG_UNAVAILABLE => None,"),
            ("Some(end) => database.newer_published_root(image, end).await?", "Some(end) => image"),
            ("None => image,", "None => database.newer_published_root(image, Lsn(u64::MAX)).await?,"),
            ("let through = end.unwrap_or(image.through);", "let through = image.through;"),
            ("OpeningRoot { looked: true, ..opening }", "opening"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_continuity_callers_use_their_own_held_evidence_before_advancing(self):
        for law, original, replacement in (
            ('recovery requires its root and its generation before and after the replay to the tip',
             'require_authority(log, database, &root, generation).await?;\n    let tip', 'let tip'),
            ('recovery requires its root and its generation before and after the replay to the tip',
             'log.durable_root(database).await?.as_ref() != Some(root)', 'false'),
            ('recovery requires its root and its generation before and after the replay to the tip',
             'log.state(database).await? != Some(State::Writing(generation))', 'false'),
            ('recovery requires its root and its generation before and after the replay to the tip',
             'settled == Decision::Admitted', 'false'),
            ('recovery requires its root and its generation before and after the replay to the tip',
             'intact(owed <= tip)?;', ''),
            ('recovery requires its root and its generation before and after the replay to the tip',
             'replay(log, database, &mut projection, through, tip).await?;', ''),
            ('recovery requires its root and its generation before and after the replay to the tip',
             'require_authority(log, database, &root, generation).await?;\n    Ok(', 'Ok('),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_scoped_feed_checks_the_standing_and_cursor_before_advancing(self):
        for law, original, replacement in (
            ("the terminal standing supplies the exact end position and cause",
             "capture_digest: *capture_digest", "capture_digest: [0; 32]"),
            ("the terminal standing supplies the exact end position and cause",
             "successor: Some(DatabaseId(successor.into_bytes()))", "successor: None"),
            ("the terminal standing supplies the exact end position and cause",
             "!step::ends_at(position, through.0)", "false"),
            ("the scoped log and standing distinguish loss from every other end",
             "State::Lost { .. } => HeadShape::Lost", "State::Lost { .. } => HeadShape::Closed"),
            ("the scoped log and standing distinguish loss from every other end",
             "=> StandingTag::Lost(told)", "=> StandingTag::Ended(told)"),
            ("the scoped log and standing distinguish loss from every other end",
             "FeedChangeKind::Ended(end.clone())", "FeedChangeKind::Hot"),
            ("a disagreement between the standing and log fails the feed",
             "ClassifiedChange::Paused(told) => told,", "ClassifiedChange::Paused(_) => FeedChangeKind::Hot,"),
            ("a disagreement between the standing and log fails the feed",
             ".ok_or_else(|| Anomaly::from_code(errors::POOL_FEED_CODEC, \"The log and cell register disagree on the database end\"))?", ".unwrap_or(ClassifiedChange::Hot)"),
            ("only matching loss reports authorize a lost head and a closed log requires an end",
             "(HeadShape::Lost, _) | (_, StandingTag::Lost(_)) => None,", "(HeadShape::Lost, _) | (_, StandingTag::Lost(_)) => Some(ClassifiedChange::Hot),"),
            ("only matching loss reports authorize a lost head and a closed log requires an end",
             "(HeadShape::Closed, _) => None,", "(HeadShape::Closed, _) => Some(ClassifiedChange::Hot),"),
            ("a resumed head binds its serving scope and both cuts to the cursor database",
             "scope.cell == cell", "true"),
            ("a resumed head binds its serving scope and both cuts to the cursor database",
             "scope.pool == pool", "true"),
            ("a resumed head binds its serving scope and both cuts to the cursor database",
             "id.database_id == cursor.database_id", "true"),
            ("a resumed head binds its serving scope and both cuts to the cursor database",
             "cut.database_id == cursor.database_id", "true"),
            ("a resumed head binds its serving scope and both cuts to the cursor database",
             "cut.told().is_ok()", "true"),
            ("a resumed head binds its serving scope and both cuts to the cursor database",
             "cursor.committed.as_ref().map(cut)", "None"),
            ("a resumed scope requires the cell, pool and a matching database reference",
             "matches!(scope, Some((true, true, Some(true))))", "matches!(scope, Some((true, true, _)))"),
            ("only the committed cut may be absent and each present cut must match and decode",
             "matches!(head, Some((true, true)))", "matches!(head, None | Some((true, true)))"),
            ("only the committed cut may be absent and each present cut must match and decode",
             "matches!(committed, None | Some((true, true)))", "matches!(committed, None | Some((true, _)))"),
            ("every supplied cursor is checked before indexing progress",
             "cursors.iter().all(|cursor| cursor_in_scope(cursor, cell, pool))", "true"),
            ("a poll checks progress against the serving cell and pool",
             "requested_cursors(request.databases, node.access.cell(), &self.pool)?", "database_cursors(request.databases)"),
            ("a feed subscription checks progress against the serving cell and pool",
             "requested_cursors(selection.databases, node.access.cell(), &self.pool)?", "database_cursors(selection.databases)"),
            ("the next head is compared to the last delivered version",
             "state.head.as_ref().map(|before| before.version)", "None"),
            ("the next head is compared to the last delivered version",
             "let lost = matches!(change.kind, FeedChangeKind::Ended(HeadEnd::Lost { .. }));", "let lost = true;"),
            ("the next head is compared to the last delivered version",
             "state.committed = Some(head.cut.clone().ok_or_else(incomplete)?);", "state.committed = None;"),
            ("a subscription checks scope and starting cut before taking the resumed head",
             "!cursor_in_scope(cursor, node.access.cell(), &self.pool) || ", ""),
            ("a subscription checks scope and starting cut before taking the resumed head",
             " || !cursor_matches(cursor, &request.database_id, from)", ""),
            ("an older head cannot advance the cursor and the same revision can carry another commit",
             "Some(before) => before <= version,\n    }", "Some(before) => before < version,\n    }"),
            ("only a declared loss can lower the committed cut",
             "Some(old) => old < at || (lost && at < old),", "Some(old) => old != at,"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_exact_frame_coordinates_require_seal_inclusion(self):
        for law, original, replacement in (
            ("a signed tip reaches a version only by the line its own batch's frame states",
             "decode_opening(payload, batch_index, tags, false)?", "decode_opening(payload, 0, tags, false)?"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "if !parsed.stored.opening.header.matches_cell(false) { return None; }", ""),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "self.genesis().id().0, u128::from_be_bytes(batch.segment()), payload, index, tags", "self.genesis().id().0, self.genesis().id().0, payload, index, tags"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "let payload_bytes = bytes::Bytes::copy_from_slice(payload);", "let payload_bytes = bytes::Bytes::new();"),
            ("a frame opens only as the tag at its own index among all the tags that the batch's seal folds",
             "check::opens_tag(self.index, &self.tags,", "check::opens_tag(0, &self.tags,"),
            ("a frame opens only as the tag at its own index among all the tags that the batch's seal folds",
             "|tags| seal.matches_tag_slice(tags)", "|_| true"),
            ("a frame without a commit proof shows only what its writer's seal says, and a proof that is there is verified",
             "None => crate::writer_evidence::by_writer(&frame.seal, at),",
             "None => crate::writer_evidence::CommitEvidence::KeeperQuorum,"),
            ("a frame without a commit proof shows only what its writer's seal says, and a proof that is there is verified",
             "proof.verify(&frame.genesis, &frame.seal, self.trust)?",
             "crate::writer_evidence::by_writer(&frame.seal, at)"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "let canonical = parsed.encode().ok()?.to_vec();", "let canonical = bytes.to_vec();"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "parsed.stored.opening.batch_position(self.genesis(), seal, index).map(|p| p.0)", "Some(seal.last.0)"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "VerifiedOpening::verify(Lsn(at), opening, &payload_bytes, self.genesis(), seal, &path, self.replication())",
             "VerifiedOpening::verify(Lsn(at), opening, &payload_bytes, self.genesis(), seal, &path, Replication::LocalSingleKeeper)"),
            ("a writer receipt uses the canonical header and verified membership of its own batch",
             "OpenedFrame::from_authenticated(verified.at(), verified.into_opening().header, batch.database())",
             "OpenedFrame::from_authenticated(seal.last, verified.into_opening().header, batch.database())"),
            ("an Exact frame opening authenticates the seal and inclusion at the supplied position",
             "opening.matches_seal(genesis, seal, at, payload, path, replication).map_err(|_| Invalid::Malformed)?", "true"),
            ("an Exact frame opening authenticates the seal and inclusion at the supplied position",
             "opening.matches_seal(genesis, seal, at, payload, path, replication).map_err(|_| Invalid::Malformed)?",
             "opening.matches_seal(genesis, seal, at, payload, path, Replication::LocalSingleKeeper).map_err(|_| Invalid::Malformed)?"),
            ("an Exact certificate derives its physical position and authenticates before projecting a version",
             "authenticate_frame(&self.genesis, &self.seal, &self.opening, &self.payload, &self.path, at, replication)?;",
             "authenticate_frame(&self.genesis, &self.seal, &self.opening, &self.payload, &self.path, at, logkeeper_contract::Replication::LocalSingleKeeper)?;"),
            ("an Exact certificate derives its physical position and authenticates before projecting a version",
             "let at = self.authenticate()?;", "let at = self.seal.last;"),
            ("an Exact certificate derives its physical position and authenticates before projecting a version",
             "OpenedFrame::from_authenticated(HomeLsn(at.0), header, self.genesis.log_ref.log.0.to_be_bytes())",
             "OpenedFrame::from_authenticated(HomeLsn(at.0), header, [0; 16])"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_seal_admission_uses_the_native_seed_and_signature_verifier(self):
        self.check_rejected_replacements(
            "seal-evidence", "the predecessor check receives both native Logkeeper callbacks",
            "Self::verify_with(genesis, seal, logkeeper_contract::chain_base, logkeeper_contract::verify_signature)",
            ("Self::verify_with(genesis, seal, |_| seal.previous, logkeeper_contract::verify_signature)",
             "Self::verify_with(genesis, seal, logkeeper_contract::chain_base, |_, _, _, _| true)"),
        )
        self.check_rejected_replacements(
            "seal-evidence", "the checkpoint check receives the requested cut and both native Logkeeper callbacks",
            "Self::for_checkpoint_with(seal, checkpoint, at, logkeeper_contract::chain_base, logkeeper_contract::verify_signature)",
            ("Self::for_checkpoint_with(seal, checkpoint, checkpoint.through, logkeeper_contract::chain_base, logkeeper_contract::verify_signature)",
             "Self::for_checkpoint_with(seal, checkpoint, at, |_| seal.previous, logkeeper_contract::verify_signature)",
             "Self::for_checkpoint_with(seal, checkpoint, at, logkeeper_contract::chain_base, |_, _, _, _| true)"),
        )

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
        ):
            self.check_rejected_replacements(
                "seal-evidence", "a verified predecessor seal is signed under its genesis and spans a batch of its segment",
                check, (mutant,),
            )
        self.check_rejected_replacements(
            "seal-evidence", "the predecessor seal uses its genesis identity and chain seed",
            "Self::verified_by(genesis, seal, SegmentGenesis::id, chain_base, verify_signature)",
            ("Self::verified_by(genesis, seal, SegmentGenesis::id, |_| [0; 32], verify_signature)",),
        )
        self.check_rejected_replacements(
            "seal-evidence", "equivocation compares seals of the same segment",
            "self.segment.0 == other.segment.0 && self.seal.equivocates(&other.seal)",
            ("self.seal.equivocates(&other.seal)",),
        )

    def test_archive_ports_use_lsns_for_pack_ranges_and_paging(self):
        for law, original, mutant in (
            ("pack ranges carry physical coordinates",
             "pub struct PackRange {\n    pub first: Lsn,", "pub struct PackRange {\n    pub first: u64,"),
            ("the archive answers a range in physical coordinates",
             "first_unarchived(&self, range: PackRange) -> Result<Option<Lsn>>",
             "first_unarchived(&self, range: PackRange) -> Result<Option<u64>>"),
            ("archive reads carry the requested end to the packets that the log proves",
             "next, through, left)", "next, range.last, left)"),
            ("the packets_after cursor preserves the manifest observation",
             "step::needs_page(after.0, through.0, max)", "true"),
            ("the packets_after cursor preserves the manifest observation",
             "step::pack_budget(range.first.0, next.0, result.len(), max)", "Some(max)"),
            ("the packets_after cursor preserves the manifest observation",
             "next, through, left)", "next, through, max)"),
            ("the packets_after cursor preserves the manifest observation",
             "after = packet.last();", "after = range.last;"),
            ("archive reads carry the requested end to the packets that the log proves",
             "slot.first <= through", "slot.first <= range.last"),
            ("archive reads carry the requested end to the packets that the log proves",
             "self.verified(&packet)?;", ""),
            ("archive paging carries physical endpoints",
             "mut after: Lsn, through: Lsn", "mut after: Lsn, through: u64"),
        ):
            self.check_rejected_replacements("archive-floor-coordinates", law, original, (mutant,))

    def test_certificate_producers_keep_the_incarnation_lsn_separate_from_the_cut_version(self):
        for law, original, mutant in (
            ("a critical frame cannot be returned as aligned Exact evidence",
             "StoredFrame::decode(&frame.body)?.opening.header.requires_extension()", "false"),
            ("the incarnation projects the physical Home position of the restore marker (R79 §6)",
             "        marker_position,\n        marker_version: coordinates.version(marker_position)?,", "        marker_position: Lsn(coordinates.version(marker_position)?.0),\n        marker_version: coordinates.version(marker_position)?,"),
        ):
            self.check_rejected_replacements("cut-certificate", law, original, (mutant,))

    def test_r79_every_place_read_uses_its_own_authority(self):
        for law, original, mutants in (
            ("the live every-place read requires the current writer epoch or unrestricted Read over the database (R79 §3.6)",
             'every_row: principal.reader_scope(name) == ScopeFilter::Database,', ("every_row: true,",)),
            ("the live every-place read requires the current writer epoch or unrestricted Read over the database (R79 §3.6)",
             "if every && !reads_every_place(self.writer_epoch.is_some(),", ("if every && !reads_every_place(true,", "if false && !reads_every_place(self.writer_epoch.is_some(),")),
            ("a terminal snapshot requires unrestricted scope after admitting Read (R79 §3.6)",
             'if scope != ScopeFilter::Database { return Err(Reason::Unauthorized(Default::default())); }',
             ("if false { return Err(Reason::Unauthorized(Default::default())); }", "")),
            ("a terminal feed checks unrestricted scope for every place after admitting Read (R79 §3.6)",
             "crate::protocol::change_feed::require_every_row(&scope)?;",
             ("if scope == ScopeFilter::Unrestricted { return Err(Reason::Unauthorized(Default::default())); }", "")),
        ):
            self.check_rejected_replacements("every-place-authority", law, original, mutants)

    def test_r79_span_admission_precedes_ordered_grants_and_last_until_decision(self):
        for law, original, mutants in (
            ('only Write and unrestricted Read admits the epoch-free guard (R79 S4)',
             'writes: rights.contains(Right::Write),', ('writes: true,', 'writes: rights.contains(Right::Read),')),
            ('only Write and unrestricted Read admits the epoch-free guard (R79 S4)',
             'match guard(every, self.writer_epoch.is_some(),', ('match guard(every, true,', 'match guard(false, self.writer_epoch.is_some(),')),
        ):
            self.check_rejected_replacements("span-admission", law, original, mutants)

    def test_r79_cut_certificate_decodes_only_authenticated_wire_fields(self):
        for law, original, mutants in (
            ("A retired critical placed opening refuses before protobuf decoding",
             "Fault::Extension => crate::status::extension_refusal(unsupported_extension()),",
             ("Fault::Extension => Status::invalid_argument(\"extension\"),",)),
            ("the retired R58 cut certificate fields reserve their tags and names",
             '  reserved 2 to 4;\n  reserved "mark_w", "mark_grants", "seals";',
             ('  reserved 2 to 4;', '  reserved "mark_w", "mark_grants", "seals";')),
        ):
            self.check_rejected_replacements("cut-verifier", law, original, mutants)

    def test_the_one_cut_certificate_verifier(self):
        """R79 §3.3, §3.5, §5: the one verifier's steps, CR1–CR5, and no watermark before verification."""
        for law, original, mutants in (
            ("single-log evidence binds the cell kind, database and witnessed version (CR5)",
             "!header.matches_cell(is_local_cell(&self.genesis.log_ref.cluster))", ("false",)),
            ("single-log evidence binds the cell kind, database and witnessed version (CR5)",
             "opened.database == database, opened.version, v, opened.header.witnesses_version()", ("true, opened.version, v, true",)),
            ("single-log evidence binds the cell kind, database and witnessed version (CR5)",
             "FrameHeader::Extension { .. } => return Err(Invalid::FrameExtensionUnsupported),",
             ("FrameHeader::Extension { .. } => (),",)),
            ("single-log evidence binds the cell kind, database and witnessed version (CR5)",
             "FrameHeader::Genesis { birth, .. } => self.require_birth_place(*birth)?,",
             ("FrameHeader::Genesis { .. } => {}",)),
        ):
            self.check_rejected_replacements("cut-verifier", law, original, mutants)
        self.check_rejected_replacements(
            "cut-verifier", "the wire verifier is the one verifier (R79 §3.3)",
            "core::judge(evidence, database, v, selection, kind, state, None).map_err(Invalid::anomaly)",
            ("Ok(Verdict::Embedded)",))

    def test_live_feed_observes_an_inherited_mask_while_idle(self):
        shell = "change-feed"
        for law, original, mutants in (
            ("a fork or loss successor captures a feed baseline even when placed",
             "if own_log_tells_every_erase(ancestors, loss) {",
             ("if head.feed_window(0).1 || own_log_tells_every_erase(ancestors, loss) {",)),
            ("a feed page without a mask check rests on a history that began here",
             "ancestors.is_empty() && succeeds_loss.is_none()", ("ancestors.is_empty()",)),
            ("a feed page clears only while no ancestor erase has passed its baseline",
             "if self.adapter_feed_family_advanced(basis).await? { return Ok(None); }", ("",)),
            ("a feed page clears only while no ancestor erase has passed its baseline",
             "if !own_log_tells_every_erase(ancestors, loss) {", ("if false {",)),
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
             "applied.changed(self.monotonic.now() + Duration::from_secs(30)).await?;",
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
        self.check_rejected_replacements(
            "change-feed", "the Multi change source retains its head argument",
            "serving_step::change_floor(floor, named)", ("serving_step::change_floor(floor, None)",))
        read = "change_page(self.change_source_with(&head, storage, floor), request, scope).await"
        self.check_rejected_replacements(
            "change-feed", "the Multi feed reads each page on its selected head",
            read, (read.replace("&head", "&other_head"),),
        )

    def test_covered_cursor_progress_needs_no_control_cut(self):
        self.check_rejected_replacements(
            "change-feed", "the register covers equal and earlier acknowledged commits",
            "Some(current) => requested.0 <= current", ("Some(current) => requested.0 < current", "Some(current) => requested.0 >= current"),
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
            ("prior.primary_key == event.primary_key", "true"),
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
        bounds = "the writer refuses cursor acknowledgements above the admitted head before opening history"
        self.check_rejected_replacements(
            "change-feed", bounds,
            "if backup_w33_step::acknowledgement_past_head_step(original_at.is_some(), after.0, newest) {",
            ("if backup_w33_step::acknowledgement_past_head_step(true, after.0, newest) {", "if false {"),
        )
        self.check_rejected_replacements(
            "change-feed", bounds, "Ok(CursorStep::Onward(CursorBounds { head, newest, floor }))",
            ("Ok(CursorStep::Onward(CursorBounds { head, newest, floor: RestorableFloor::default() }))",),
        )
        self.check_rejected_replacements("change-feed", bounds, "head.meta.check_feed_resume(after.0)?;", ("",))
        law = "an eligible acknowledgement at or below the ordered pin position settles without appending"
        for original, mutant in (
            ("held.at, held.cursor_started", "Some(enrollment.0), held.cursor_started"),
            ("held.cursor_started.map(|time| time.0)", "pin.cursor_started"),
            ("held.expires.0,", "pin.expires,"),
            ('rtdb_fold_contract::errors::CUT_RETIRED, "The cursor pin has lapsed"', 'rtdb_fold_persisted::errors::ROOT_MALFORMED, "The cursor pin has lapsed"'),
            ("let held = meta.pin(&pin.name)", "self.reserve_control(writer_epoch, Record::Beacon)?;\n            let held = meta.pin(&pin.name)"),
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
        self.check_rejected_replacements(
            "change-feed", law, "seat.witnessed.pending_lower()", ("None", "seat.witnessed.latest_safe_lower()"),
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
            "delivery::charge(*deliveries, most, last == Some(key))", ("delivery::charge(*deliveries, most, false)",),
        )
        self.check_rejected_replacements(
            "change-feed", "the exposed positioned page counts one delivery per ordered receipt and interest",
            "admit_entries(entries, at, after, resume, limit, &mut deliveries)",
            ("admit_entries(entries, at, after, resume, limit, &mut 0)",),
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
             'step::Shown::ErasedAddress(event.primary_key.len())', "step::Shown::ErasedAddress(0)"),
            ("a receipt-bound erased address carries no row key",
             "step::images_asked(shown, !event.before.is_empty(), ids_only)", "step::images_asked(shown, false, ids_only)"),
            ("the erased address wire shape requires its receipt and carries only its table",
             "event.writer_receipt.is_none() || !event.primary_key.is_empty()", "!event.primary_key.is_empty()"),
            ("the erased address wire shape requires its receipt and carries only its table",
             "|| !event.primary_key.is_empty() || !event.before.is_empty()", "|| !event.primary_key.is_empty()"),
            ("the erased address wire shape requires its receipt and carries only its table",
             "event.writer_receipt.is_none() || !event.primary_key.is_empty()", "event.writer_receipt.is_none()"),
            ("the erased address wire shape requires its receipt and carries only its table",
             "if event.rows_named_later { HostedChange::ErasedUnnamed { table } }", "if !event.rows_named_later { HostedChange::ErasedUnnamed { table } }"),
            ("only an erase that names its rows later is told as one",
             "AdapterChange::ErasedSample => HostedChange::ErasedAddress", "AdapterChange::ErasedSample => HostedChange::ErasedUnnamed"),
            ("positioned erased images reuse their receipt after interest and visibility admission",
             "touch.visible.then(|| (change.clone(), Replaced::NotStated))",
             "Some((change.clone(), Replaced::NotStated))"),
            ("positioned erased images reuse their receipt after interest and visibility admission",
             'change: selected, writer_receipt: Some(writer_receipt(touch.at, touch.event_key)?)', 'change: selected, writer_receipt: Some(writer_receipt(touch.at, [0; 32])?)'),
            ("positioned erased images reuse their receipt after interest and visibility admission",
             "pages_step::touch_audience(keyed, any_place)", "pages_step::touch_audience(keyed, false)"),
            ("positioned erased images reuse their receipt after interest and visibility admission",
             "TouchAudience::Keyed((id, interest)) => (Some((id, interest.rows(), scope)), None, None)",
             "TouchAudience::Keyed(_) => (None, None, Some(read.interests.following(name, scope)))"),
            ("positioned erased images reuse their receipt after interest and visibility admission",
             ".chain(ordinary.into_iter().flatten()).chain(every)", ".chain(ordinary.into_iter().flatten())"),
            ("retained markers use the signed position under their own interest on every page",
             'writer_receipt(at, key)?', 'writer_receipt(at, [0; 32])?'),
            ("retained markers use the signed position under their own interest on every page",
             "pages_step::deliver_interest(read_as == scope, owes(at, &key, interest))",
             "pages_step::deliver_interest(read_as == scope, owes_event(at))"),
            ("a local slot requires its original table visibility and an absent image",
             "cells.is_none() && admits_local_marker(head, commit, request)",
             "admits_local_marker(head, commit, request)"),
            ("a local slot requires its original table visibility and an absent image",
             '!definition.dropped && request.scope.access().is_allowed()', "true"),
            ("a local slot requires its original table visibility and an absent image",
             "Basis::new(head.cut().basis.database_id(), commit.version().0)", "Basis::new(commit.database(), commit.version().0)"),
            ("a local slot requires its original table visibility and an absent image",
             "|| touches.binary_search_by_key(&(at.0, slot.writer_receipt), |touch| (touch.at, touch.event_key)).is_ok()", ""),
            ("the signed address supplies a missing event only for its owner table and admitted reader",
             "|| cells.is_some_and(|cells| !cells.contains(row.cell))",
             "|| cells.is_some_and(|cells| cells.contains(row.cell))"),
            ("the signed address supplies a missing event only for its owner table and admitted reader",
             'row.owner != rtdb_storage_encoding::coord::HOME_OWNER || ', ""),
            ("the signed address supplies a missing event only for its owner table and admitted reader",
             '|| !request.scope.access().is_allowed()\n        || touches.binary_search_by_key(&(at.0, key)', '|| touches.binary_search_by_key(&(at.0, key)'),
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
            ("backup_w33_step::retained_cursor_step(after.0, floor.position, *newest)", "backup_w33_step::retained_cursor_step(after.0, 0, *newest)"),
            ("let time = self.cursor_time(asked.after, &bounds).await?;", "let time = None;"),
            ("lo.max(fresh)", "lo.min(fresh)"),
            ("CursorPinWindow::starting_for(started, WitnessedUpper::from_widened(witnessed.upper()), time, ClockBounds::DEFAULT)?",
             "CursorPinWindow::starting_for(started, WitnessedUpper::from_widened(witnessed.lower()), time, ClockBounds::DEFAULT)?"),
            ("(started.as_timestamp(), window, window.warn_at)", "(started.as_timestamp(), window, window.expires)"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))

    def test_hosted_cursor_pin_requires_write_and_warns_during_idle_delivery(self):
        for law, original, replacement in (
            ("a call to the writer is admitted by its right and by whether it needs the whole database",
             "needs.whole, self.ingress()", "false, self.ingress()"),
            ("a capability that hides rows is refused what needs the whole database, as an account is",
             'let every_row = principal.reader_scope(name) == ScopeFilter::Database;',
             'let every_row = capability.is_some() || principal.reader_scope(name) == ScopeFilter::Database;'),
            ('a live feed open is refused to a reader who is not granted every row before it is decoded or routed',
             'require_every_row(&admitted.principal().reader_scope(&open.database))', 'require_every_row(&rtdb_domain::scope::ScopeFilter::Database)'),
            ('a live feed open is refused to a reader who is not granted every row before it is decoded or routed',
             '            .map_err(|reason| owner_feed_refusal(reason, "Changes requires unrestricted row visibility"))?;', '            .map_err(|reason| owner_feed_refusal(reason, "Changes requires unrestricted row visibility")).ok();'),
            ('a live feed open is refused to a reader who is not granted every row before it is decoded or routed',
             "let open = DecodedChangesOpen::try_from(open)?;",
             "let open = DecodedChangesOpen::try_from(&proto::ChangesOpen::default())?;"),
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
            'let admits_marker = scope.access().is_allowed();',
            ('let admits_marker = true;',),
        )

    def test_hosted_positioned_change_pages_stop_at_the_admitted_owner_frontier(self):
        for law, original, mutant in (
            ("the positioned feed scans signed Home addresses from its inclusive receipt with bounded work",
             "let examined = change_policy::scan_count(requested);", "let examined = usize::MAX;"),
            ("the positioned feed scans signed Home addresses from its inclusive receipt with bounded work",
             "commit.positioned_writer_rows_from(after).into_iter()", "commit.positioned_writer_rows_from(None).into_iter()"),
            ("an owner page that stops early bounds the positioned feed before image materialization",
             "let frontier = nomination.frontier.into_iter().chain(routed).min();", "let frontier = nomination.frontier;"),
            ("hosted redacted events keep the receipt of the writer event without reading its images",
             "if !request.retains_event(at, receipt) { continue; }\n        if !within_frontier(at, receipt) { continue; }",
             "if !request.retains_event(at, receipt) { continue; }"),
            ("a routed marker requires a whole table read and scope and has no competing row image",
             "Some(scan) if request.ranges.is_empty() =>", "Some(scan) =>"),
            ("a routed marker requires a whole table read and scope and has no competing row image",
             '|| event.table != request.table || !request.scope.access().is_allowed()', "|| event.table != request.table"),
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

    def test_change_feed_cannot_read_under_an_attachment_that_moved_or_another_scope(self):
        law = "the unscoped feed opens its read context and reconfirms the attachment before reading"
        self.check_rejected_replacements(
            "change-feed", law,
            ")).await, interrupted)?;\n        self.check_still_attached()?;",
            (")).await, interrupted)?;",),
        )
        self.check_rejected_replacements(
            "change-feed", "a refused feed context keeps its own reason and only a cancelled wait is an interruption",
            "Ok(context) => Ok(context),\n        Err(Some(reason)) => Err(reason),",
            ("Ok(context) => Ok(context),\n        Err(Some(_)) => Err(interrupted()),",),
        )
        self.check_rejected_replacements(
            "change-feed", "feed context admission distinguishes cancellation from a refused read",
            "Some(Err(refused)) => Err(Some(refused)),\n        None => Err(None),\n    }\n}",
            ("Some(Err(_)) => Err(None),\n        None => Err(None),\n    }\n}",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            ".changes_with_delivery(change, context, self.reader_scope(), cancellation)",
            (".changes_with_delivery(change, context, &ScopeFilter::Database, cancellation)",),
        )

    def test_change_feed_cannot_drop_post_read_authority_and_attachment_check(self):
        law = "the change feed re-checks the reader's authority and attachment after the ordered read, before delivery"
        self.check_rejected_replacements(
            "change-feed", law,
            "let delivery = self.check_delivery_after_read(ports.node.monotonic().now()).await;",
            ("let delivery = Ok(());",),
        )
        self.check_rejected_replacements(
            "change-feed", law, "admission_step::release_delivery(answer, delivery)", ("Ok(answer)",),
        )
        self.check_rejected_replacements(
            "change-feed", "a feed answer leaves only when the check after its read passed, and a refusal keeps its reason",
            "match delivery {\n        Ok(()) => Ok(answer),\n        Err(denied) => Err(denied),",
            ("match delivery {\n        Ok(()) => Ok(answer),\n        Err(_) => Ok(answer),",),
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
            "capability.check(WallTime::from_micros(node.now().0))",
            ("Ok(())",),
        )

    def test_rtdb_v1_change_feed_cannot_drop_post_read_attachment_and_delivery_check(self):
        law = "rtdb.v1 re-checks attachment and delivery before emitting change-feed frames"
        self.check_rejected_replacements(
            "change-feed", law,
            "let (page, delivery) = admitted.changes(change).await.map_err(rtdb_wire::grpc::anomaly)?;\n        self.check_attachment(call, database)?;",
            ("let (page, delivery) = admitted.changes(change).await.map_err(rtdb_wire::grpc::anomaly)?;",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "service.renew_caller(&call).await?;\n                service.check_query_delivery(&call, &database)",
            ("service.renew_caller(&call).await?;", "service.check_query_delivery(&call, &database)"),
        )
        for indent, frame in (
            (12, "schema_frame"), (16, "restored_frame(through.database_id(), mark)"),
            (24, "frame"), (12, "change_trailer(through, page.coverage.reach())"),
        ):
            self.check_rejected_replacements(
                "change-feed", law, f"check_page().await?;\n{' ' * indent}yield {frame}", (f"yield {frame}",),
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
            'match request.interests.check_authorities(self.opened.wall.now(), |call| call.check_interest_after_snapshot(snapshot)).await {',
            ('match Ok::<_, Vec<_>>(true) {',),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            'Ok(false) => return Err(Reason::Unauthorized(Default::default())),',
            ('Ok(false) => {},',),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            'self.interest_scope_after_snapshot(snapshot).await?;\n        self.check_read_access().await',
            ('self.check_read_access().await', 'self.interest_scope_after_snapshot(snapshot).await'),
        )
        self.check_rejected_replacements(
            "change-feed", "failed authority checks are collected by handle",
            'self.authorities_asked(now, check).await.into_iter()\n'
            '            .filter_map(|(handle, answer)| answer.err().map(|reason| (handle, reason))).collect()',
            ('self.authorities_asked(now, check).await.into_iter()\n            .filter_map(|_| None).collect()',),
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
            ("the permit projects only rights admitted at its exact birth",
             "let rights = role.rights_at_birth(ceilings);", "let rights = role.held_rights();"),
            ("the permit projects only rights admitted at its exact birth",
             "role.coverage().admits(target), rights.bits(), needed.bits(),", "true, rights.bits(), needed.bits(),"),
            ("the permit projects only rights admitted at its exact birth",
             "rights.bits(), needed.bits(),", "needed.bits(), needed.bits(),"),
            ("the permit projects only rights admitted at its exact birth",
             "visibility: rights.decision_visibility(),", "visibility: DecisionScope::unrestricted(),"),
            ('typed Submit takes the rights of its effects and the row visibility of its caller to the writer',
             '            self.authorize_submit(crate::protocol::submit_rights(&transaction))?;\n',
             ''),
            ('typed Submit takes the rights of its effects and the row visibility of its caller to the writer',
             'let visibility = self.principal.decision_visibility(self.database.name());', 'let visibility = DecisionScope::unrestricted();'),
            ('typed Submit takes the rights of its effects and the row visibility of its caller to the writer',
             "        self.authorize(rights)\n", "        self.authorize(RightSet::only(Right::Write))\n"),
        ):
            self.check_rejected_replacements("submit-reader-scope", law, original, (mutant,))

    def test_p11_preserves_row_visibility_and_refuses_retired_scope_assertions(self):
        for law, original, mutants in (
            ('configured accounts and role sessions project their own effective rights (P11)',
             'self.role_session().map_or_else(|| self.rights_on(database), DatabaseSession::rights);',
             ('self.rights_on(database);', 'self.role_session().map_or_else(|| self.rights_on(database), DatabaseSession::held_rights);')),
            ('the right to write rows comes from the effective database write grant (P11)',
             'if self.contains(Right::Write) { RowWrites::Given }', ('if true { RowWrites::Given }',)),
            ('only the Read right lets a decision answer about stored rows',
             'if self.contains(Right::Read) { ScopeFilter::Database }', ('if true { ScopeFilter::Database }',)),
            ('a state-bearing request checks retired fields before deserialization (P11)',
             'let walked = check_request_fields::<M>(&frame).map_err(refused_frame)?;\n    let _charged = charge_walked(walked, memory)?;\n    M::decode(frame)',
             ('M::decode(frame)', 'let _ = check_request_fields::<M>(&frame).map_err(refused_frame)?;\n    M::decode(frame)')),
            ('retired state-bearing fields are refused throughout the typed request (P11)',
             'self.check(body, &self.messages[index], admits, remaining)?;', ('let _ = body;',)),
            ('the embedded writer passes the admitted visibility into the serial judge',
             'GuardedWrite::adapter_admitted(principal, submit, visibility)',
             ('GuardedWrite::adapter(principal, submit)',)),
        ):
            self.check_rejected_replacements("submit-reader-scope", law, original, mutants)
        self.check_rejected_replacements(
            "submit-reader-scope", "Submit reserves the retired assertion number and name (P11)",
            'reserved 16;\n  reserved "reader_scope_token";', ('',),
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
            ("the point column lookup uses the admitted catalog version",
             "definition_at_version(table, basis.version())", "definition_at_version(table, head.cut().basis.version())"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_bearer_proof_cutoff_mutants(self):
        for law, original, replacement in (
            ("bearer proof lifetime advances from the retained monotonic wall sample",
             "(now.tick(), WallTime::from_micros(upper))", "(now.tick(), WallTime::from_micros(wall))"),
            ("bearer proof lifetime advances from the retained monotonic wall sample",
             "self.witnessed.passed().map(|passed| passed.0)", "None"),
            ("the host converts both counts and preserves the elapsed duration parts",
             "counted_from.map(parts), counted.map(parts)", "counted.map(parts), counted_from.map(parts)"),
            ("a window held since both clocks were read ends by its ticks and the suspend on top of them",
             "held.as_nanos(), ticks.as_nanos()", "ticks.as_nanos(), ticks.as_nanos()"),
            ("a window held since both clocks were read ends by its ticks and the suspend on top of them",
             "(now < until).then_some(until)", "(now <= until).then_some(until)"),
            ("bearer proof lifetime advances from the retained monotonic wall sample",
             "token.verify(&policy, proved_key, Timestamp(upper.as_micros()))?;",
             "token.verify(&policy, proved_key, Timestamp(now.as_micros()))?;"),
            ("an observed root set stays fresh for its refresh window of awake and suspended time",
             "set.versions().reach(versions) && started.until(POLICY_REFRESH, &self.monotonic).is_some())",
             "set.versions().reach(versions))"),
            ("an observed root set stays fresh for its refresh window of awake and suspended time",
             "Observation::Fresh { set, started, .. } => started.until(POLICY_REFRESH, &self.monotonic)",
             "Observation::Fresh { set, started, .. } => started.until(Duration::MAX, &self.monotonic)"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_register_and_watch_resume_bounds_match_their_encodings(self):
        register = "route continuations include register key bytes and protobuf framing (R83)"
        for expression in ("ROUTE_SNAPSHOT_CURSOR_BYTES",):
            self.check_rejected_replacements("resumable-tokens", register, f"request.continuation.as_ref(), *{expression},", ("request.continuation.as_ref(), 1024,",))
        ceiling = "the database watch cursor ceiling includes the full frame and credentials (R83)"
        self.check_rejected_replacements("resumable-tokens", ceiling, "subscribe.encoded_len(), key_len(3), delimiter,",
                                         ("0, key_len(3), delimiter,", "subscribe.encoded_len(), key_len(3), 1,"))
        self.check_rejected_replacements("resumable-tokens", ceiling, "time_micros: Some(i64::MIN)", ("time_micros: None",))
        admission = 'a database watch derives its cursor ceiling from the full frame and credentials (R83)'
        self.check_rejected_replacements("resumable-tokens", admission, 'self.encoded_len() > crate::protocol::watch::watch_resume_bytes()',
                                         ('self.encoded_len() > 64 << 10',))
        emission = "a database watch emits only positions admitted by the same resume bound (R83)"
        self.check_rejected_replacements("resumable-tokens", emission, "last.resume_cursor = self.resume.encode_for_session()?;",
                                         ("last.resume_cursor = self.resume.encode_to_vec().into();",))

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
             ("if self.partition_in.len() + self.partition_prefixes.len() > 64 { return Err(String::new()); }\n        self.check_filter(def, self.filter.as_ref())",)),
            ("predicate guards draw from the whole append and sealed guards retain the operation cap",
             "// Predicate guards draw from the whole append envelope.\n    Ok(())",
             ("operation(guard)",)),
            ("predicate guards draw from the whole append and sealed guards retain the operation cap",
             "Some(Guard::Witnessed(_)) => return operation(guard),",
             ("Some(Guard::Witnessed(_)) => return Ok(()),",)),
            ("Changes checks the encoded selection registration before charging feed memory",
             "let bytes = registration.encoded_len();", ("let bytes = interest.encoded_len();",)),
            ("Changes checks the encoded selection registration before charging feed memory",
             "admission_step::registration_fits(kind, bytes, rtdb_storage_encoding::read_token::READ_ENVELOPE_BYTES)",
             ("admission_step::registration_fits(kind, bytes, CHANGE_FEED_BYTES)",)),
            ("shared gRPC construction uses the selected codec and applies each configured limit",
             "grpc = grpc.max_decoding_message_size(limit);", ("let _ = limit;",)),
            ("shared gRPC construction uses the selected codec and applies each configured limit",
             "grpc = grpc.max_encoding_message_size(limit);", ("let _ = limit;",)),
            ("shared streaming dispatch forwards the bound method and request through the selected gRPC shape",
             "Ok(grpc.$shape(method, request).await)", ("Ok(grpc.unary(method, request).await)",)),
            ("shared streaming dispatch forwards the bound method and request through the selected gRPC shape",
             "($codec).charging($crate::dispatch::memory::$shape(request.extensions()))", ("$codec",)),
            ("shared unary dispatch supplies both standard limits and uses the selected codec",
             "unary, $request, move |request: tonic::Request<$req>|", ("server_streaming, $request, move |request: tonic::Request<$req>|",)),
            ("a sealed range is served from its archive before the feed asks for a writer",
             "return Ok(Response::new(self.sealed_feed(admitted, open.clone(), range.clone(), deadline)?));", ("",)),
            ("read ingress checks the whole request byte budget before charging memory",
             "body.check_bytes(body.encoded_len())?;", ("body.check_bytes(body.queries.len())?;",)),
            ("read ingress checks the whole request byte budget before charging memory",
             'read_reservation(read_request_bytes(&mut body), body.resume_bytes()).map_err(refused)?',
             ('Ok(read_request_bytes(&mut body)).map_err(refused)?', 'read_reservation(read_request_bytes(&mut body), 0).map_err(refused)?')),
            ("read byte overflow carries the typed limit and the maximum",
             "require_at_most(bytes, READ_ENVELOPE_BYTES, proto::refusal::LimitKind::ReadRequestBytes,",
             ("require_at_most(0, READ_ENVELOPE_BYTES, proto::refusal::LimitKind::ReadRequestBytes,",
              "require_at_most(bytes, READ_ENVELOPE_BYTES, proto::refusal::LimitKind::BatchSize,")),
            ("the read RPC uses the byte-budgeted wire codec",
             "server_streaming, request, move |request: Request<v1::QueryRequest>| async move { service.query(request).await },\n                read_codec()",
             ("server_streaming, request, move |request: Request<v1::QueryRequest>| async move { service.query(request).await },\n                checked_codec()",)),
            ("a read frame checks its length before decoding protobuf",
             "M::check_frame_budget(bytes)?;", ("", "M::check_frame_budget(0)?;",)),
            ("a read frame checks its length before decoding protobuf",
             "request.check_bytes(bytes)?;", ("request.check_bytes(request.encoded_len())?;",)),
            ("a sealed range admits its bytes before its interests are decoded",
             "require_read_request_budget(open.encoded_len())?;", ("", "require_read_request_budget(0)?;")),
            ("one four MiB read envelope also bounds the sealed recipe including its framing",
             "const MAX_BYTES: usize = READ_ENVELOPE_BYTES - TOKEN_OVERHEAD;",
             ("const MAX_BYTES: usize = 8 * 1024 * 1024;", "const MAX_BYTES: usize = READ_ENVELOPE_BYTES;")),
            ("Submit admits the answer recipes of its guards under the read envelope and charges the rest to append",
             "if !append_step::operation_fits(recipe_bytes, READ_ENVELOPE_BYTES) {",
             ("if !append_step::operation_fits(recipe_bytes, SUBMIT_ENVELOPE.max_bytes_per_operation as usize) {", "if false {")),
            ("Submit admits the answer recipes of its guards under the read envelope and charges the rest to append",
             "append_step::submission_bytes(wire_bytes, request.encoded_len(), recipe_bytes)",
             ("append_step::submission_bytes(0, request.encoded_len(), recipe_bytes)", "wire_bytes")),
            ("only an answer guard deducts its recipe contents from the operation charge",
             "guard\n                    .encoded_len()\n                    .saturating_sub(answer_recipe_bytes(guard))",
             ("guard.encoded_len()", "0")),
            ("row lowering still charges every named row to the admitted append bytes",
             "let (rows, _) = append::decode_rows_columnar(request, append_bytes, memory)?;",
             ("let rows = typed_wire::submit_rows(&request.rows)?;",)),
            ("the shared row decoder charges each put against the admitted append and operation caps",
             "let mut charged = append_bytes;", ("let mut charged = 0;",)),
            ("the shared row decoder charges each put against the admitted append and operation caps",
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
            ("Some(place.clone()),", "Some(Vec::new()),"),
            ("Some(Predicate { table: self.table.clone(), partition_in: places, partition_prefixes: BTreeSet::new()",
             "Some(Predicate { table: self.table.clone(), partition_in: BTreeSet::new(), partition_prefixes: places"),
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
            (bounds, "alternatives_step(&wire.rejected,", "alternatives_step(&[],"),
            (bounds, "for candidate in alternatives {", "for candidate in &wire.rejected {"),
            (bounds, "let formed = receipt.is_well_formed();", "let formed = true;"),
            (bounds, "strategy_class(physical_strategy_to_wire(receipt.chosen) as i32)", "strategy_class(1)"),
            (bounds, "checked_plan_step(receipt, formed, strategy, work)", "checked_plan_step(receipt, formed, strategy, None)"),
            (absent, 'work_step::optional_tag_step(decoded).map_err(|_| invalid("unknown query work executor"))', 'Ok(decoded.unwrap_or(None))'),
            (absent, 'work_step::optional_tag_step(decoded).map_err(|_| invalid("unknown query work exact fallback"))', 'Ok(decoded.unwrap_or(None))'),
        ):
            self.check_rejected_replacements("read-consistency", law, original, (mutant,))

    def test_query_work_reports_the_distinct_admitted_place_set_roots(self):
        shell = "read-consistency"
        count = "query work counts distinct admitted place set roots before matching data"
        roots = "batch reads report only admitted distinct member roots at the expiry floor"
        wire = "the per-query wire report carries the admitted member root count"
        for law, original, replacements in (
            (roots, "resolve_key_in(source, definitions, &query.predicate, evaluation, scope, budget, None)",
             ("resolve_key_in(source, definitions, &query.predicate, cut, scope, budget, None)",)),
            (roots, "report.member_roots = roots;", ("report.member_roots = report.rows_examined;",)),
            (count, "let visible = read.with_admitted_versions(admitted.as_ref());", ("let visible = read.with_admitted_versions(None);",)),
            (count, "members.extend(places);", ("members.clear();",)),
            (roots, "let selection = if query.predicate.has_membership() {", ("let selection = if true {",)),
            (roots, "page_policy::disclosed(scope.access().is_allowed(), members.len() as u64)",
             ("page_policy::disclosed(true, members.len() as u64)",)),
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
             "adapter_indexed_interest(selection, basis, positioned, now, &ScopeFilter::Unrestricted,"),
            ("indexed Changes admits the registration scope and charges retained evidence before installation",
             "charge.extend(captured.saturating_mul(4))", "Ok(())"),
            ("indexed Changes captures from the preceding complete cut of a partial cursor",
             "let basis = admission_step::indexed_basis(after.position, after.event.is_some());", "let basis = after.position;"),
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
             "        let at = self.replica_cut(read, until)?;\n        self.typed_read_with_versions(",
             ("        let at = TypedCut::Head;\n        self.typed_read_with_versions(",)),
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
              "                    queries, *read, until, read_evidence, scope, &self.cancellation,"),
             (("attachment.adapter_read(\n"
               "                    queries, request.at, read_evidence, &scope, &self.cancellation,"),)),
            ("a followed handle is handed out only for a bounded read",
             "pub async fn reader(&self, db_id: DatabaseId, _read: &ReplicaRead) -> Result<Arc<DatabaseHandle>> {",
             ("pub async fn reader(&self, db_id: DatabaseId) -> Result<Arc<DatabaseHandle>> {",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_fresh_reads_keep_the_log_end_across_role_and_generation_checks(self):
        for law, original, mutant in (
            ("the same database supplies the state and tip and only a writing or parked log answers",
             "self.log.tip(self.database_id())", "self.log.tip(other)"),
            ("the same database supplies the state and tip and only a writing or parked log answers",
             'Err(Anomaly::gone("The database has ended"))', "tip"),
            ("a writer without a lease checks the current segment across the observation",
             "step::leased(self.closed(), self.writer.leads())", "self.writer.leads()"),
            ("a writer without a lease checks the current segment across the observation",
             "before.0, self.writer.generation().segment().0,", "before.0, before.0,"),
            ("receipt evidence uses the applied prefix after confirming the fresh end",
             "ReceiptsNow::of_read(&read, self.database.applied_prefix()?)", "Some(cached)"),
            ("a reader catches up and rechecks the ready head against the same end",
             "self.database.catch_up(end).await?;", ""),
            ("a reader catches up and rechecks the ready head against the same end",
             "self.database.seat.phase.ready().map(|state| state.head.0)", "Some(end.0)"),
            ("both roles confirm the requested end and a superseded writer withdraws",
             "Ok(led) => led.is_of(self.database_id()),", "Ok(_) => true,"),
            ("both roles confirm the requested end and a superseded writer withdraws",
             "self.database.writes().withdraw_writer();", ""),
            ("both roles confirm the requested end and a superseded writer withdraws",
             "self.confirm_as_reader(end).await?", "self.confirm_as_reader(Lsn(0)).await?"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (mutant,))

    def test_a_read_index_certifies_the_exact_end_of_one_fresh_round(self):
        shell = "certified-read-index"
        for law, original, replacements in (
            ("a read index submits the exact fresh end when the lease cannot answer",
             "        let end = self.log.fresh_end().await?;\n        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::CertifyReadIndex",
             ("        let _ = self.log.fresh_end().await?;\n        let end = self.log.fresh_end().await?;\n        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::CertifyReadIndex",)),
            ("the writer certifies the round target under the confirmed seat",
             "        let read = self.confirm_end(end).await?;\n        self.read_index_at(held, read)",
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
            ("a planned head that the published prefix does not answer is confirmed at the round it asked for",
             "let observed = self.confirmed_prefix(end).await?;", ("let observed = self.confirmed_prefix(self.last_end()).await?;",)),
            ("a recorded receipt is confirmed at a round sent for it",
             "let read = self.confirm_end(end).await?;\n        self.database.require_prefix()?;",
             ("let read = self.confirm_end(earlier).await?;\n        self.database.require_prefix()?;",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_leased_read_confirms_only_under_the_actors_own_head_lease(self):
        shell = "certified-read-index"
        for law, original, replacements in (
            ("a leased confirmation answers the applied head only while the actor itself holds the head lease",
             "confirm_step::leased(led, self.database_id(), applied)",
             ("self.last_read",)),
            ("a leased confirmation answers the applied head only while the actor itself holds the head lease",
             "and_then(|seat| seat.led())",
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
            ("a linearizable read checks the published lease and falls back to a fresh log end",
             "        let end = self.log.fresh_end().await?;\n        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::ConfirmRead { end, reply }))).await",
             ("        Err(rtdb_log::errors::no_writer())",)),
            ("a linearizable read checks the published lease and falls back to a fresh log end",
             "snapshot.seat.leads()",
             ("!snapshot.seat.leads()",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_certified_replica_read_applies_admission_and_answers_at_its_exact_cut(self):
        law = "a certified replica read admits the live floor and family closure and must apply and select its exact cut"
        for original, replacements in (
            ("let (admission, captured_head) = self.admit_cut(at).await?;",
             ("let (admission, captured_head) = unchecked;",)),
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
             "Ok((value, Arc::new(basis)))", ("Ok((value, unchecked))",)),
            ("typed delivery requires and applies the read admission before it holds the capture",
             "basis: InflightBasis::of(&*head),", ("basis: unchecked,",)),
            ("a speculative generation is checked at capture and again alongside the family at delivery",
             "read.require_current().await?;", ("",)),
            ("a speculative generation is checked at capture and again alongside the family at delivery",
             "Self::Speculative(read) => read.require_current().await,", ("Self::Speculative(_) => Ok(local),",)),
            ("a speculative generation is checked at capture and again alongside the family at delivery",
             "database.require_current_family(basis).await?;", ("",)),
            ("a speculative read admits its position and family closure and passes the generation to delivery",
             "self.handle.admit_speculative_read(generation, position, epoch, pool).await?;",
             ("self.handle.admit_replica_read(&head, None).await?;", "self.handle.admit_speculative_read(generation, 0, epoch, pool).await?;")),
            ("a speculative read admits its position and family closure and passes the generation to delivery",
             "self.handle.protected_answer(&admission, UnopenedHead::from(head), Some(release),",
             ("self.handle.protected_answer(&admission, UnopenedHead::from(head), None,",)),
            ("a speculative read admits its position and family closure and passes the generation to delivery",
             "read_typed_at(&head, &storage, queries, cut, scope, options, None, work)",
             ("read_typed_at(&head, &storage, queries, cut, &ScopeFilter::Unrestricted, options, None, work)",)),
            ("speculative release re-admits the same position and compares the masks the answer held",
             "admit_speculative_read(self.generation, self.position, self.epoch, self.pool.as_deref())",
             ("admit_speculative_read(self.generation, 0, self.epoch, self.pool.as_deref())",)),
            ("speculative release re-admits the same position and compares the masks the answer held",
             "if !same_masks(&current.family_closure().read_fingerprint(), &self.mask) {", ("if false {",)),
            ("the database submits the same speculative generation and position for admission",
             "ReadAdmission::speculative(self.writes.as_ref(), generation, position, epoch, pool)",
             ("ReadAdmission::speculative(self.writes.as_ref(), generation, 0, epoch, pool)",)),
            ("the read port forwards the generation epoch and pool to the seated writer",
             "self.speculative_read_admission(generation, epoch, pool).await",
             ("self.speculative_read_admission(generation, None, pool).await",
              "self.speculative_read_admission(generation, epoch, None).await")),
            ("speculative admission rejects a position below the live floor",
             "admission.require_cut(position)?;\n        Ok((admission, region))", ("Ok((admission, region))",)),
            ("speculative selection uses the grant republished after the head observation",
             "place: database.options.place.clone(),", ("place: other.options.place.clone(),",)),
            ("speculative selection uses the grant republished after the head observation",
             "scope_step::pool_allowed(pool.map(|name| name == place.pool.name.as_str()))", ("true",)),
            ("speculative selection uses the grant republished after the head observation",
             "seat.require_current().await.map_err(|_| not_seat())?;", ("",)),
            ("speculative selection uses the grant republished after the head observation",
             "let current = seat.authority().epoch.0;", ("let current = epoch.unwrap_or_default();",)),
            ("speculative selection uses the grant republished after the head observation",
             "scope_step::snapshot_epoch(epoch, current)", ("current",)),
            ("speculative selection uses the grant republished after the head observation",
             "latest.admission.require_scope(place, current,", ("snapshot.admission.require_scope(place, current,",)),
            ("the read floor comes from this database's standing and missing standing refuses admission",
             "Ok(super::super::floor_of(&standing).position)", ("Ok(0)",)),
            ("speculative admission reads the live seat floor and fresh complete masking chain without joining the writer queue",
             "let floor = self.read_floor_in_force().await?;", ("let floor = 0;",)),
            ("speculative admission reads the live seat floor and fresh complete masking chain without joining the writer queue",
             "published.incarnation == generation.incarnation, published.generation, generation.generation,",
             ("true, published.generation, generation.generation,",
              "published.incarnation == generation.incarnation, generation.generation, generation.generation,")),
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
            'Some(check_relay(&session, witness, &anchor, &self.0.monotonic).ok_or_else(relay_read_deadline)?)',
            "                    Err(relay_read_deadline())?;",
            "service_step::stream_witness(routed, wire_witness)",
        ):
            self.check_rejected_replacements("certified-read-index", law, original, ('Some(witness)',))

    def test_an_operators_drop_names_the_quarantine_that_stands(self):
        for law, original, replacements in (
            ("an operator's drop is judged against the quarantine that stands",
             "DropScope::ordered(db, &view, quarantine_digest),", ("Ok(DropScope::Ordinary),",)),
            ("only the digest of the quarantine that stands opens a quarantined head to a drop",
             "(true, quarantine_digest == Some(evidence_digest))", ("(true, quarantine_digest.is_some())",)),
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
             "None => scope.suspended().await?,", ("None => scope.log.head().await?,",)),
            ("a head without a serving scope is read only under a suspension",
             "if !still_head(opened, checked.writer_epoch()) { return Ok(None); }", ("",)),
            ("the head of a suspended database is refused under a quarantine and once the suspension is lifted",
             "observed.standing.require_unquarantined(self.db)?;", ("",)),
            ("the head of a suspended database is refused under a quarantine and once the suspension is lifted",
             "if !observed.standing.is_suspended() {", ("if false {",)),
        ):
            self.check_rejected_replacements("certified-read-index", law, original, replacements)

    def test_a_pool_head_read_obtains_a_peer_certificate_and_stays_within_its_placement(self):
        for law, original, replacements in (
            ("a hosted head read certifies before using a placed follower",
             "let (index, fanout) = self.obtain_read_index(admitted, ask, metadata, routing).await?;",
             ("let (index, fanout) = cached_head();",)),
            ("a hosted head read certifies before using a placed follower",
             "let (exact, _) = reader_bounds(at);", ("let (exact, _) = reader_bounds(ReadCut::Head);",)),
            ("a hosted head read certifies before using a placed follower",
             "index_step::follower_index(exact, index.basis.position(), (index, fanout))",
             ("index_step::follower_index(None, index.basis.position(), (index, fanout))",
              "index_step::follower_index(exact, u64::MAX, (index, fanout))")),
            ("a hosted head read certifies before using a placed follower",
             'return self.relay_read(admitted, peer, request_metadata, body, request.at.into(), index, report.clone(), deadline).await,',
             ('return self.relay_read(admitted, peer, request_metadata, body, request.at.into(), Option::<CertifiedCut>::None, report.clone(), deadline).await,',)),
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
            ("a relay checks the cut of a peer's pages against the read and its certificate",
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
             ('let request = DecodedReadIndex::try_from(proto::IndexedQuery::default())?;',)),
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
             ('RefusalEffect::NotApplied).await?.map_err(pre)?;\n'
              '        self.check_replica_delivery(admitted, call.database()).await?;'),
             ('RefusalEffect::NotApplied).await?.map_err(pre)?;',)),
            ("the certifying call checks the caller and passes managed scope into its one round",
             "    pub(crate) async fn certify_read_index(&self) -> Outcome<rtdb_storage_encoding::coord::Cut> {\n"
             "        self.check_reader_authority().await?;",
             ("    pub(crate) async fn certify_read_index(&self) -> Outcome<rtdb_storage_encoding::coord::Cut> {\n"
              "        self.bound_scope().await?;",
              "    pub(crate) async fn certify_read_index(&self) -> Outcome<rtdb_storage_encoding::coord::Cut> {")),
            ("the certifying call checks the caller and passes managed scope into its one round",
             "self.attachment().adapter_read_index(scope).await",
             ("self.attachment().adapter_read_index(None).await",
              "self.attachment().adapter_read_index(scope, None).await")),
            ("the relay rotates only inside the demand-sized follower prefix",
             "view.followers(key, now, None).into_iter().take(width)",
             ("view.followers(key, now, None).into_iter()",)),
            ("the hosted node has a read-index route and refuses certified replica execution",
             ("fn read_indexes(&self) -> Option<&dyn rtdb_adapter_services::data::adapter::ReadIndexRouting> {\n"
              "        Some(self)"),
             (("fn read_indexes(&self) -> Option<&dyn rtdb_adapter_services::data::adapter::ReadIndexRouting> {\n"
               "        None"),)),
        ):
            self.check_rejected_replacements("certified-read-index", law, original, replacements)

    def test_r91_typed_place_hints(self):
        shell = "typed-place-hint"
        for law, original, mutants in (
            ("a database mismatch redirects to the exact binding",
             "route_identifier(requested, bound.0)", ("route_identifier(&bound.0, bound.0)",)),
            ("a rebound names only the bound database",
             "database_id: Some(to_wire(bound)),", ("database_id: None,",)),
            ("an ended database gives no new scope",
             "cause: cause.into(),\n        rescope: None,", ("cause: cause.into(),\n        rescope: Some(Rescope::default()),",)),
            ("a database serializes its complete identifier",
             "identifier_bytes(&database.0)", ("identifier_bytes(&[0; 16])",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_the_member_probe_stays_between_the_nodes_of_one_pool(self):
        for law, original, mutant in (
            ("a relayed session carries one call", "is_some_and(|session| !session.takes())", "is_some_and(|_| false)"),
            ("each session that a pool member relays is opened for one call", "extensions.insert(RelayedCall::new());", ""),
            ('FX1 a client of the ingress asks for no path of the peer directory', 'if ingress_only_path(path) {', "if false {"),
            ("FX2 only a connection of the pool relay carries a call about a family member",
             "admission_step::wrong_origin(route, origin.authorized_pool.is_some(), origin.relayed)", "admission_step::wrong_origin(route, origin.authorized_pool.is_some(), true)"),
            ("FX2 the listener checks the origin before assigning the route its seat",
             "let origin = self.origin_for(origin, route)?;", "let origin = origin.cloned().unwrap_or_default();"),
            ("FX2 certificate login uses the proof of the admitted origin",
             'origin.listener, origin.proof, &credentials', 'origin.listener, ConnectionProof::default(), &credentials'),
            ("FX2 bearer login requires secret transport and checks the presented token at the listener time",
             "login::bearer_route(origin.listener.require_secret_transport(), inner.bearers.as_ref())",
             "login::bearer_route(Ok(()), inner.bearers.as_ref())"),
            ("FX2 bearer login requires secret transport and checks the presented token at the listener time",
             ".admit(token.as_bytes(), inner.wall.now())", ".admit(&[], inner.wall.now())"),
            ("FX2 configured login cannot accept a bearer as an account",
             'Credentials::Bearer(_) => Err(unauthenticated("unknown session")),',
             "Credentials::Bearer(_) => authenticator.name_trusted(None, peer).map_err(auth_error),"),
        ):
            self.check_rejected_replacements("family-member-probe", law, original, (mutant,))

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
             'require_owner_scope(origin.authorized_pool.is_some(), false)?;\n'
             '            return Ok(Response::new(futures::stream::empty().boxed()));', 'return Ok(Response::new(futures::stream::empty().boxed()));'),
            ("an empty or unscoped opening cannot cross pools and owner reads use the authorized route",
             "if !enters_scoped(cross_pool, scoped) {", "if false {"),
            ("an empty or unscoped opening cannot cross pools and owner reads use the authorized route",
             "OwnerFeedPort::open(Arc::clone(&routes.heads), owner, authorized_pool,",
             "OwnerFeedPort::open(Arc::clone(&routes.heads), owner, routes.ingress.pool(),"),
            ("RX1 the authorized pool must equal the logical route",
             "!in_pool(&self.binding.pool, authorized_pool)", "false"),
            ("RX1 coverage names the logical database and its birth key",
             'authorize_database(owner_pool, self.database().0, &birth_key,\n'
             '            &rtdb_domain::tenant::KeyGrants::NONE, RightSet::only(Right::Read), now)',
             'authorize_database(owner_pool, stream.database, &birth_key,\n'
             '            &rtdb_domain::tenant::KeyGrants::NONE, RightSet::only(Right::Read), now)'),
            ("RX1 the release declares the owner relay feature",
             '"changes.owner-relay",', '"changes.future-owner-relay",'),
            ("RX1 a target has the watch and archive reader for both owner feeds",
             "self.pool_watch.as_ref().is_some() && self.sealed_changes_reader.as_ref().is_some()",
             "self.pool_watch.as_ref().is_some()"),
            ("RX1 negotiation and advertisement use the target owner's installed feed routes",
             'require_features(metadata, self.supports_owner_feeds())',
             'require_features(metadata, true)'),
            ("RX1 negotiation and advertisement use the target owner's installed feed routes",
             'advertised_capabilities(self.supports_owner_feeds())',
             'advertised_capabilities(true)'),
        ):
            self.check_rejected_replacements("owner-feed-routed", law, original, (mutant,))

    def test_owner_single_log_refuse_never_placed(self):
        shell = "owner-single-log"
        law = "SHARD-v2 §9 owner reads do not refuse never-placed databases"
        for original, refusal in (
            ("let floor = archive.floor();\n        if after < floor.position {",
             "if archive.home().placed_from().is_none() { return Err(invalid_owner_feed()); }"),
            ("home.check_not_undone(request.after).map_err(|error| refusal(&error))?;",
             "if home.shard_placement().mark_fold_state().placed_from() == 0 { return Err(Reason::InvalidRequest(Default::default())); }"),
            ("let (current, current_pool, current_scope) = self.sealed_read_scope(id).await?;",
             "if home.meta.placed_from().is_none() { return Err(missing()); }"),
        ):
            self.check_forbidden_replacements(shell, law, original, (f"{refusal}\n        {original}",))

    def test_owner_single_log_evidence_mutants(self):
        for law, original, mutant in (
            ("SHARD-v2 §9 Home completeness is capped at the captured durable head and opens its Exact frame",
             "let limit = Version(step::applied_top(through.0, home.cut().basis.version().0));", "let limit = through;"),
            ("SHARD-v2 §9 a partial cursor finishes the same commit before advancing",
             "step::page_cut(after.0, limit.0, partial)", "step::page_cut(after.0, limit.0, false)"),
            ("SHARD-v2 §9 Home completeness is capped at the captured durable head and opens its Exact frame",
             "self.home_certificate_frame(cut).await?", "self.home_certificate_frame(limit).await?"),
            ("SHARD-v2 §9 the verified Home tiling derives from an authenticated single-log frame",
             "page_step::home_page(*owner, HOME_OWNER, selection.tables.len(), *window)",
             "page_step::home_page(*owner, *owner, selection.tables.len(), *window)"),
            ("SHARD-v2 §9 the verified Home tiling derives from an authenticated single-log frame",
             "Ok(Verified { version: v, window: *window, owner_page })", "Ok(Verified { version: v, window: CellRange::ALL, owner_page })"),
            ("SHARD-v2 §9 the single-log frame witnesses its own signed time",
             "(Some(time), Some(SingleLogTimeWitness::Judge)) => Ok(Some(time)),", "(Some(_), Some(SingleLogTimeWitness::Judge)) => Ok(Some(Timestamp(0))),"),
            ("SHARD-v2 §9 a pass with a single-log opening verifies the existing read frame",
             "core::verify_single_log_owner_cut(&frame, database, at.position, selection, &kind, &mut state.history, state.keepers.as_deref())",
             "trust_owner_tiling(&frame, database, at.position, selection, &kind, state)"),
        ):
            self.check_rejected_replacements("owner-single-log", law, original, (mutant,))

    def test_database_selector_is_unique_and_keeps_the_complete_identity(self):
        for law, original, mutant in (
            ("the database selector carries the id and generation exactly once",
             "route_generation: target.told,", "route_generation: None,"),
            ("the database selector carries the id and generation exactly once",
             "request.metadata_mut().insert_bin(DATABASE_TARGET_HEADER,", "request.metadata_mut().append_bin(DATABASE_TARGET_HEADER,"),
            ("only a sole database selector reaches decoding",
             "pool_rule::check_sole_header(values.next(), values.next())", "pool_rule::check_sole_header(values.next(), None)"),
            ("only a canonical selector with a complete identity is consumed",
             "message.encode_to_vec().as_slice() != bytes.as_ref()", "false"),
            ("only a canonical selector with a complete identity is consumed",
             "metadata.remove_bin(DATABASE_TARGET_HEADER);", ""),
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
            "PoolRoute::WrongTarget => return Err(routed_origin_refused()),", ("PoolRoute::WrongTarget => None,",))
        self.check_rejected_replacements(shell, "client issuer trust belongs to the ingress identity's cell",
            "if !scope.is_ingress() || &scope.cell != clients.cell() {", ("if !scope.is_ingress() {",))

    def test_cell_ingress_cross_pool_origin_restricts_target_dispatch(self):
        for law, original, mutant in (
            ("the relay decodes the certified home when it differs from the target",
             "Some(PoolName::try_from(client.authorized_pool).map_err(|_| routed_origin_refused())?)", "None"),
            ("the relay decodes the certified home when it differs from the target",
             "listener: ListenerAuth::Tls, remote", "listener: ListenerAuth::Plain, remote"),
            ("a directory call requires ingress before reading routing headers",
             "router_step::missing_ingress(ingress_only_path(request.uri().path()), &ingress)", "false"),
            ("a cross-pool origin reaches only an allowlisted path",
             "router_step::cross_pool_path_refused(&origin.authorized_pool, authorized_pool_feature(request.uri().path()))", "false"),
            ("a cross-pool origin requires a scoped handler",
             "admission_step::wrong_origin(route, origin.authorized_pool.is_some(), origin.relayed)", "admission_step::wrong_origin(route, false, origin.relayed)"),
        ):
            self.check_rejected_replacements("cell-ingress", law, original, (mutant,))

    def test_cell_ingress_checks_the_exact_pool_before_dispatch_and_fences_the_answer(self):
        for law, original, mutant in (
            ("ingress strips the caller marker and asks the selected pool for its own witness",
             'request.headers_mut().insert(DELEGATION_HEADER, http::HeaderValue::from_static("forward"));', ''),
            ("ingress strips the caller marker and asks the selected pool for its own witness",
             "if !report_deadline {", "if report_deadline {"),
            ("deadline and disconnect preserve the claim of each handed-off call",
             'if passed_deadline(&error) { deadline_exceeded_status(RefusalEffect::NotApplied) }', 'if passed_deadline(&error) { deadline_exceeded_status(RefusalEffect::MayHaveApplied) }'),
            ("deadline and disconnect preserve the claim of each handed-off call",
             "loss(passed_deadline(error), effect, ())", "loss(passed_deadline(error), RefusalEffect::NotApplied, ())"),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "admit_route(&mut request, &pool, &client, now, remote)?;", ""),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             'Forward::Direct => Arc::clone(&self).channel(pool, hint).await?',
             'Forward::Direct => Arc::clone(&self).channel(sni_pool, hint).await?'),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "sent.store(true, Ordering::SeqCst);", ""),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "let after_handoff = forwarded_effect(request.uri().path());",
             "let after_handoff = RefusalEffect::NotApplied;"),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "set_routed_client(request.headers_mut(), pool, pool, key, remote);",
             "set_routed_client(request.headers_mut(), pool, other, key, remote);"),
            ("each forwarded call's answer is judged by its keeper witness before the ingress returns the reply",
             'self.admit_answer(&mut response, bounded && !operational, &channel.peer, &anchor, after_handoff)?;', ''),
            ("each forwarded call's answer is judged by its keeper witness before the ingress returns the reply",
             'Ok(rtdb_grpc::egress::watch_response(response, connection, clock))', 'Ok(response)'),
            ("each forwarded call's answer is judged by its keeper witness before the ingress returns the reply",
             'let witness = check_relay(peer, witness, anchor, self.effects.monotonic()).ok_or_else(refused)?;',
             ''),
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

    def test_cell_ingress_resolves_and_checks_the_authenticated_destination(self):
        for law, original, mutants in (
            ("the router resolves the caller identity and cell entry stays within the certificate",
             "router.home(target.database, target.told)", ("router.home(target.database, None)",)),
            ("the router resolves the caller identity and cell entry stays within the certificate",
             "client.granted_pools().find", ("all_pools().find",)),
            ("each RPC authorizes its selected route before forwarding to the exact target",
             "let key = client.authorize(pool, now).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;",
             ("let key = [0; 32];",)),
            ("the owner relay allowlist names exactly Changes",
             'rtdb_paths::CHANGES.as_bytes()',
             ('rtdb_paths::QUERY.as_bytes()',)),
            ("the owner relay allowlist names exactly Changes",
             'pool_relay_step::same_path(path.as_bytes(), FEED)',
             ('path.as_bytes().starts_with(FEED)',)),
            ("the owner relay allowlist names exactly Changes",
             'owner_feed_path(path).then_some(OWNER_RELAY_FEATURE)',
             ('Some(OWNER_RELAY_FEATURE)',)),
            ("the ingress dispatch channel is authenticated through the cell peer dialer",
             "dialer.open_ingress_http2(&pool, &member).await",
             ("dialer.open_unchecked(&member).await",)),
            ("the ingress dispatch channel is authenticated through the cell peer dialer",
             'Self::dial(dialer, open, expected, member)',
             ('Self::dial(dialer, open, PoolName::try_from(member.node.to_string()).unwrap_or(expected), member)',)),
            ("the ingress dials an authenticated member of the exact pool in its own cell",
             "channel.relay_member(pool.as_str())?", ("other.relay_member(pool.as_str())?",)),
            ("the ingress dials an authenticated member of the exact pool in its own cell",
             "pool_of(&peer.scope), peer.scope.pool() == pool.as_str(), peer.role == PoolRole::Member,",
             ("PoolOf::Data, peer.scope.pool() == pool.as_str(), peer.role == PoolRole::Member,",
              "pool_of(&peer.scope), true, peer.role == PoolRole::Member,")),
            ("the ingress dials an authenticated member of the exact pool in its own cell",
             "member.writer_key, peer.key,", ("Some(peer.key), peer.key,",)),
            ('a peer directory call that names an unknown feature is refused before its path is read',
             "if let Err(status) = require_known_features(request.headers()) {",
             ("if false {",)),
            ("feature matching uses the complete release manifest",
             "known_feature(data_features(), name)", ("true",)),
            ("every requirement is judged in header order up to the first refusal",
             "headers.get_all(REQUIRE_HEADER)", ("headers.get(REQUIRE_HEADER)",)),
            ("only a met feature admits a call",
             "if judge(callee, has_feature(name), offered) { return Ok(()); }", ("return Ok(());",)),
            ("Data requires the listener offer and non-Data has no offer",
             "Some(offered(name))", ("Some(true)",)),
            ("only a feature of the release passes outside the Data service",
             "judge(callee, has_feature(name), offered)", ("judge(callee, true, offered)",)),
        ):
            self.check_rejected_replacements("cell-ingress", law, original, mutants)

    def test_typed_busy_mutants(self):
        connection_overload = "Reason::Overloaded(Overloaded { dimension: OverloadDimension::Connections.into() })"
        for law, original, mutants in (
            ("only admitted predicate evidence can replace the generic status diagnostic",
             "Some((cause.code, cause.detail))", ("None", "Some((cause.detail, cause.code))")),
            ("only admitted predicate evidence can replace the generic status diagnostic",
             "decoded, rtdb_schema::errors::INVALID_PREDICATE.name, status.message(),",
             ('decoded, rtdb_schema::errors::INVALID_PREDICATE.name, "",',)),
            ("hosted Busy names its producer and only a dimensioned overload uses Overloaded",
             "code: code.to_owned(),", ('code: "busy".into(),',)),
            ("hosted Busy names its producer and only a dimensioned overload uses Overloaded",
             "detail.map(|cause| cause.code().unapplied_class())", ("None",)),
            ("Query refusals pass the public detail and unbounded row kind to the typed decision",
             "refusal_step::incorrect_step(error.code.detail, kind)",
             ("refusal_step::incorrect_step(error.code.detail, IncorrectKind::Invalid)",)),
            ("only an absent database is refused Gone",
             "Missing::Gone => Reason::Gone(Gone::default())", ("Missing::Gone => Reason::KeyExpired(Empty {})",)),
            ("the hosted adapter projects every Busy through the typed renderer",
             "return Some(busy_refusal(kind, error.code.detail, error.diagnostic_code()));",
             (f"return Some({connection_overload});",)),
            ("adapter status details project every Busy through the typed renderer",
             "Fallback::Busy(kind) => return busy_refusal(kind, error.code.detail, error.diagnostic_code()),",
             (f"Fallback::Busy(_) => return {connection_overload},",)),
            ("adapter status details project every Busy through the typed renderer",
             "refusal_step::specific_step(non_busy_anomaly_refusal(error), fallback)", ("fallback",)),
            ("the route wins before the leaf and a specialized limit needs its own diagnostic",
             "non_busy_step(early_refusal(error), &error.kind)", ("non_busy_step(None, &error.kind)",)),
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
             "status_step::GrpcReasonGroup::ResourceExhausted => busy_refusal(BusyKind::ResourceExhausted, None, Kind::Busy(BusyKind::ResourceExhausted).name()),",
             (f"status_step::GrpcReasonGroup::ResourceExhausted => {connection_overload},",)),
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
             "match refusal_step::absence(missing, detail) {",
             ("match refusal_step::absence(NotFoundKind::Database, detail) {",)),
            ("only an absent database is refused Gone",
             "        RequestFallback::NotFound(missing) => absent_reason(missing, error.code.detail),",
             ("        RequestFallback::NotFound(_) => Reason::Gone(Gone::default()),",)),
            ("a refusal of the log says that nothing was found and never that a database has no head",
             "Self::NotFound | Self::Gone => errors::REFUSED_NOT_FOUND,",
             ("Self::NotFound => errors::UNKNOWN_DATABASE,\n            Self::Gone => errors::REFUSED_NOT_FOUND,",)),
            ("only the reader of the head register says that a database has no head",
             "Anomaly::from_code(UNKNOWN_DATABASE,", ("Anomaly::from_code(REFUSED_NOT_FOUND,",)),
            ("a claim is judged against no database only where the state of its log was read and is absent",
             "None => return Err(rtdb_log::no_head()),", ("None => return Err(StorageRefusal::NotFound.anomaly()),",)),
            ("a missing object or gap is not read as a position below the feed floor",
             "matches!(error.code.detail, Some(public::CUT_RETIRED | public::UNKNOWN_BASIS))",
             ("rtdb_value::error::Kind::NotFound(_)",)),
        ):
            self.check_rejected_replacements("typed-busy", law, original, mutants)
        self.check_forbidden_replacements(
            "typed-busy", "a refusal of the log takes the code of an empty register",
            "Self::NotFound | Self::Gone => errors::REFUSED_NOT_FOUND,",
            ("Self::NotFound => errors::UNKNOWN_DATABASE,\n            Self::Gone => errors::REFUSED_NOT_FOUND,",),
        )
        self.check_forbidden_replacements(
            "typed-busy", "an upstream resource refusal becoming watch admission overload",
            "Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Route, reason, true)),",
            ("Err(reason) => {\n"
             "    let reason = match reason {\n"
             "        proto::refusal::Reason::Busy(ref busy) if busy.code == rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted).name() => watch_bytes_refusal(),\n"
             "        reason => reason,\n"
             "    };Outcome::Refusal(proto::Refusal::for_verb(Verb::Route, reason, true))}",),
        )

    def test_whole_stream_mutants(self):
        for law, original, mutant in (
            ("every client of the services reads whole answers",
             "Grpc::new(WholeAnswers::of(inner))", "Grpc::new(inner)"),
            ("every answer of a listener ends in order only after its status",
             "whole_answer(response).map(|body| {", "response.map(|body| {"),
            ("the listener takes a request for whole only where its client ended it",
             "arrived(whole_request(request), clock.as_ref())", "arrived(request, clock.as_ref())"),
            ("the cell ingress hands on only whole requests and answers",
             "whole_request(request.map(Body::new))", "request.map(Body::new)"),
            ("the cell ingress hands on only whole requests and answers",
             'Ok(rtdb_grpc::egress::watch_response(response, connection, clock))', "Ok(response)"),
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
            ("the listener reports the address actually bound by the transport",
             "self.listener.local_addr()", "NetAddress::ephemeral_memory()"),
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
