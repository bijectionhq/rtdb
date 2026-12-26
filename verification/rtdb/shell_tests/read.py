"""Mutation controls for the read shells (spec/read.allium): database reads, query operators and indexes."""

from shell_tests.base import ShellCase


class ReadShellTests(ShellCase):
    def test_delivery_refusal_projects_the_original_coordinate(self):
        self.check_rejected_replacements(
            "change-feed", "only a recognized page byte limit can identify a delivery",
            "_ => LimitClass::Other,", ("_ => LimitClass::PageBytes,",),
        )
        law = "a positive delivery ceiling is paired with the original row or Cell coordinate"
        for original, mutant in (
            ("delivery_limit(class, self.feed_item.as_ref(), self.limit)", "delivery_limit(class, None, self.limit)"),
            ("event.event_key.as_ref(), event.interest", "event.event_key.as_ref(), commit.position"),
            ("commit.database, commit.position, commit.time_micros", "commit.database, bytes, commit.time_micros"),
            ("cell.head_version, cell.source_id, cell.source_sequence", "cell.head_version, cell.source_sequence, cell.source_id"),
            ("Ok(Bound::Delivery { item, bytes })", "Ok(Bound::Delivery { item, bytes: 1 })"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_database_read_floor_and_refresh_monitor(self):
        floor = "read admission preserves the selected tables and both cut coordinates through each refusal"
        release = "ending a refresh gives back the turn before waking all waiters"
        refresh = "both direct and promoted refreshes hold the round guard across the work"
        for shell, law, original, mutant in (
            ("floor-reads", floor, "check_history_floor(floors, tables, position, system_time)",
             "check_history_floor(floors, tables, position, None)"),
            ("floor-reads", floor, "Refusal::BelowFloor { floor } => ReadFloorRefusal::Retired { floor }",
             "Refusal::BelowFloor { floor } => ReadFloorRefusal::Retired { floor: position }"),
            ("view-cache", release, "self.0.turns().land();", ""),
            ("view-cache", release, "self.0.turn_free.notify_waiters();", "self.0.turn_free.notify_one();"),
            ("view-cache", refresh, "return refresh(extra).await;", "return refresh(false).await;"),
            ("view-cache", refresh, "let result = refresh(round.extra).await;", "let result = refresh(extra).await;"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_cleared_reply_and_stream_custody(self):
        grants = "a successful cleared result keeps the grants of both answers and their earliest deadline"
        poison = "a poisoned stream lock closes both frame and cutoff admission"
        for law, original, mutant in (
            (grants, "cleared_step::joined(self.grants, other.grants)", "self.grants"),
            (grants, "Some(a.earlier(&b))", "Some(b)"),
            (grants, "cleared_step::transpose(self.value, self.grants)", "cleared_step::transpose(self.value, Vec::new())"),
            (poison, "let mut state = poisoned.into_inner();\n            state.closed = true;", "let state = poisoned.into_inner();"),
            (poison, "gate::admits_egress(self.closed, cutoff_live", "gate::admits_egress(false, cutoff_live"),
            (poison, "gate::admits_cutoff(self.closed, cutoff.is_live()", "gate::admits_cutoff(false, cutoff.is_live()"),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))

    def test_feed_schema_receipt_and_neighbors(self):
        receipt = "schema events use the requested table receipt at both page and lane boundaries"
        agreement = "schema agreement compares both neighboring versions and the complete visibility declaration"
        for law, original, mutant in (
            (receipt, "schema_receipt(start, through, at, receipt)", "schema_receipt(start, start, at, receipt)"),
            (receipt, "owed(cursor).then_some(at)", "Some(at)"),
            (receipt, "charge_touch(budget, &[], 0)?;", ""),
            (receipt, "visible: true, withheld: false", "visible: false, withheld: true"),
            (agreement, "declared(before), declared(at)", "declared(at), declared(at)"),
            (agreement, "definition.generation, definition.dropped", "definition.generation, false"),
            (agreement, "definition.visibility.as_ref()", "None"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_strict_scan_window_and_table_binding(self):
        cursor = "the physical cursor keeps the bound cut and the first unexamined cell"
        tables = "the scan binds each unchanged table identity to the original window"
        for law, original, mutant in (
            (cursor, "after.goes_on(cut.basis, context)", "true"),
            (cursor, "scan_page(page.next, run.end)", "scan_page(run.end, run.end)"),
            (cursor, "CellRange::new(start, end)?", "CellRange::new(cells.start, end)?"),
            (tables, "scan_binding(head, query, cut, *cells)?", "scan_binding(head, query, cut, window)?"),
            (tables, "scan_oid(changed, found)", "scan_oid(false, found)"),
        ):
            self.check_rejected_replacements("strict-scan-producer", law, original, (mutant,))

    def test_only_the_left_puts_unresolved_gap_opens_a_start(self):
        closure = "default histories keep the full prefix and only settled narrow windows use a live closure"
        start = "a movable start belongs to the put at the left edge and uses its own clipped newer bound"
        for law, original, mutant in (
            (closure, "Self::within(rtdb_typed::changes::HistoryWindow::always())", "Self::within(window)"),
            (closure, "if !scan::narrow(from, to)", "if scan::narrow(from, to)"),
            (closure, "HistoryWindow::settles(self.window.clone(), edits)", "HistoryWindow::settles(self.window.clone(), edits.skip(1))"),
            (closure, "window_closure(&by_valid(headers), from, to)", "window_closure(&by_valid(headers), to, from)"),
            (start, "edge.side == rtdb_typed::changes::EdgeSide::Before", "edge.side == rtdb_typed::changes::EdgeSide::After"),
            (start, "start_probe(shown.op == EventOp::Put,", "start_probe(true,"),
            (start, "edge.reach(index.span(position))", "edge.reach(index.span(edge.position))"),
            (start, "start::undecided(edge.from, edge.to, ended)", "start::undecided(edge.from, edge.to, None)"),
        ):
            self.check_rejected_replacements("version-time", law, original, (mutant,))

    def test_mask_projection_and_staged_predecessors_follow_their_source(self):
        mask = "projected reads borrow only missing mask columns and strip them only after judgment"
        staged = "the staged batch is clipped to the snapshot before the live or filed predecessor lookup"
        winner = "one predecessor search charges the winning row and takes its own put clock"
        for shell, law, original, mutant in (
            ("inherited-restore", mask, "extra_mask_column(requested, column)", "extra_mask_column(None, column)"),
            ("inherited-restore", mask, "read_event_with_put_columns(row, source_columns)", "read_event_with_put_columns(row, put_columns)"),
            ("inherited-restore", mask, "cells.remove(*column)", "cells.get(*column)"),
            ("version-time", staged, "self.snapshot.staged_batch(through)", "self.snapshot.staged_batch(pos)"),
            ("version-time", staged, "live.lookup_batch_time(flushed, pos)", "live.lookup_batch_time(flushed, flushed)"),
            ("version-time", winner, "last.meet(number(event.iid),", "last.meet(number(upper),"),
            ("version-time", winner, 'time_cell(cells.get("t"))', 'time_cell(cells.get("other"))'),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_counts_keep_their_own_cut_and_dependencies(self):
        occupied = "occupied place counts preserve their own generation and census cut"
        prefix = "a unique condition counts the exact signed ordered prefix at its predecessor and assigned instant"
        signed = "a count takes every holder from the same signed range and valid slice"
        groups = "a grouped count records each distinct visible match before advancing the maximum"
        for law, original, mutant in (
            (occupied, "frontier.offer_run(entries, *generation)", "frontier.offer_run(entries, 0)"),
            (occupied, "frontier.has_new(*since)", "frontier.has_new(0)"),
            (occupied, "count_new(&sections.read(), &range, *generation, *since)", "count_new(&sections.read(), &range, *generation, 0)"),
            (prefix, "count_slice(*valid_time, at.0)", "count_slice(false, at.0)"),
            (signed, "read.entries_valid(&range, ScanDirection::Forward, window, now)", "read.entries(&range, ScanDirection::Forward)"),
            (signed, "counted.extend_events(table, &events);", ""),
            (groups, "candidates.insert(event.iid)", "true"),
            (groups, "counted.extend_row(table, iid, cells);", ""),
            (groups, "reader_step::add_counted(*group, largest)", "reader_step::add_counted(*group, 0)"),
        ):
            self.check_rejected_replacements("bound-judge", law, original, (mutant,))

    def test_seek_and_displacement_preserve_the_originating_block_and_slot(self):
        cursor = "a cursor reuses only the standing block and its own mask"
        result = "a seek returns the origin and sample of the checked slot after charging decode growth"
        certainty = "only a matching delta names a definite displacement inside the edit extent"
        erased = "displacement checks the erased slots of this series and block until a certain witness stands"
        for law, original, mutant in (
            (cursor, "same_block(*held, index)", "same_block(*held, *held)"),
            (cursor, "same_block(opened.0, index)", "same_block(index, index)"),
            (cursor, "self.open_sample_block(index, lo, hi, reverse, scratch, budget)", "self.open_sample_block(0, lo, hi, reverse, scratch, budget)"),
            (result, "budget.charge(additional)?;", "budget.charge(0)?;"),
            (result, "Ok(Some((decoded, block.created_at)))", "Ok(Some((decoded, self.cut.version())))"),
            (result, "checked_slot(instant, sample.at_micros, origin, sample)", "checked_slot(instant, instant, origin, sample)"),
            (certainty, "find(|(version, _)| *version == at)", "find(|(version, _)| *version <= at)"),
            (certainty, "block.retractions.base(), false", "block.retractions.base(), true"),
            (certainty, "ended_slots(block, extent, at, folded, first, last)", "ended_slots(block, extent, at, folded, first, first)"),
            (erased, "let held = (key.clone(), index);", "let held = (key.clone(), 0);"),
            (erased, "self.erased_slots(&held, block, extent, closed.as_ref(), admission)", "self.erased_slots(&held, block, extent, None, admission)"),
            (erased, "erased.contains(slot)", "erased.contains(0)"),
            (erased, "if found.stands { break; }", "if found.folded { break; }"),
        ):
            self.check_rejected_replacements("series-slots", law, original, (mutant,))

    def test_a_point_route_cannot_replace_or_double_charge_a_resident(self):
        publication = "only a complete point route competes for its own reservation under the cache lock"
        eviction = "the point route queue releases the oldest charge and records the admitted total"
        for law, original, mutant in (
            (publication, "entries.routes.contains_key(&learned)", "false"),
            (publication, "publication(resident, pool, entries.bytes,", "publication(resident, pool, 0,"),
            (publication, "Publication::AlreadyPresent => return,", "Publication::AlreadyPresent => {},"),
            (eviction, "entries.order.pop_front()", "entries.order.pop_back()"),
            (eviction, "released(entries.bytes, route.charge.bytes())", "entries.bytes"),
            (eviction, "entries.bytes = total;", "entries.bytes = 0;"),
        ):
            self.check_rejected_replacements("reservation-order", law, original, (mutant,))

    def test_native_change_reservation_commits_both_totals_only_on_success(self):
        law = "a native reservation updates both totals only after the count limits, byte target and hard cap admit the delivery"
        for original, mutant in (
            ("self.bytes.saturating_add(bytes)", "bytes"),
            ("group_count, group_limit(self.limits.groups)", "0, group_limit(self.limits.groups)"),
            ("used, self.limits.byte_limit()", "bytes, self.limits.byte_limit()"),
            ("self.limits.byte_limit(), super::MAX_BYTES,", "self.limits.byte_limit(), usize::MAX,"),
            ("self.deliveries = next;", "self.deliveries = 0;"),
            ("self.bytes = used;", "self.bytes = bytes;"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_only_a_fresh_keeper_sample_translates_a_stable_wake(self):
        law = "stable observations translate only fresh keeper samples and retain matching wakes"
        for original, mutant in (
            ("(old.premise.0, old.wake.as_micros())", "(premise.0, old.wake.as_micros())"),
            ("fallback_wake(wall.as_micros(), premise.0, prior, None)", "fallback_wake(wall.as_micros(), premise.0, None, None)"),
            ("translated_wake(wall.as_micros(), premise.0, lower.0)", "translated_wake(wall.as_micros(), premise.0, premise.0)"),
            ("prior, Some(UNWITNESSED_RECHECK_MICROS),", "prior, None,"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_native_change_receiver_counts_every_event_against_the_hard_cap(self):
        law = "the receiving page checks the same hard cap even for an indivisible delivery"
        for original, mutant in (
            ("total.saturating_add(change_bytes(&entry.change))", "change_bytes(&entry.change)"),
            ("bytes > super::MAX_BYTES || ", ""),
            ("bytes > super::MAX_BYTES || ", "bytes >= super::MAX_BYTES || "),
            ("admitted.deliveries, limits.event_limit(), bytes, limits.byte_limit()", "1, limits.event_limit(), bytes, limits.byte_limit()"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_instant_series_uses_the_same_address_and_whole_edit(self):
        select = "series address selection consults the id list only on an admitted place without a prefix"
        replay = "series replay checks the same address and entire extent before using a staged mask"
        for law, original, mutant in (
            (select, "series_step::asks_ids(admitted, prefix.is_some())", "admitted"),
            (select, "id.starts_with(p)", "place.starts_with(p)"),
            (replay, "series_step::edit_address(edit.table == query.predicate.table,", "series_step::edit_address(true,"),
            (replay, "series_step::probe_mask(first, last)", "true"),
            (replay, "series_step::disturbs(relevant, first, last, masked)", "series_step::disturbs(relevant, first, first, masked)"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("primary-row-page", law, original, (mutant,))

    def test_primary_restrictions_use_the_actual_filter_and_first_place(self):
        points = "placed point admission receives the whole row conjunction only for eligible reads"
        window = "the primary plan compares the actual first place window when no point set exists"
        for law, original, mutant in (
            (points, "predicate.closed_places().is_some(), rows", "true, rows"),
            (points, "Filter::And(terms) => terms.as_slice(),", "Filter::And(terms) => &terms[1..],"),
            (window, "point_ids_for(predicate, placed, true)", "point_ids_for(predicate, true, true)"),
            (window, "primary::place_range(predicate, place) !=", "primary::place_range(predicate, place) =="),
            (window, "read_step::restricts_primary(points, narrowed)", "read_step::restricts_primary(points, Some(true))"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("placed-typed-reads", law, original, (mutant,))

    def test_absence_uses_the_authorized_history_and_keeps_its_lower_version(self):
        gate = "every validated query passes through the absence authority gate"
        scope = "only complete row authority permits the empty range shape"
        held = "the empty range witness holds the admitted index bounds and the excluded version only after the history read"
        for law, original, mutant in (
            (gate, "empty_range::check_scope(&query.shape, scope)?;", ""),
            (scope, "scope == &ReaderScope::Unrestricted", "true"),
            (held, "source.admit_empty_range_history(&key, &range, after).await?;", ""),
            (held, "occupied::witness_after(after.0, first_occupied.map(|at| at.0))", "occupied::witness_after(after.0, None)"),
            (held, "after: Version(lower)", "after: Version(first)"),
            (held, "bound(upper)?", "bound(lower)?"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("derived-read-footprint", law, original, (mutant,))

    def test_series_compaction_and_mask_queries_share_the_admitted_cut(self):
        admission = "series admission passes the exact requested version and the manifest floor"
        compaction = "every series merge succeeds before its retained floor changes"
        mask = "the single slot and full mask queries read the same admitted version"
        for law, original, mutant in (
            (admission, "admitted_cut::admit(floor, cut)", "admitted_cut::admit(0, cut)"),
            (compaction, "admit_cut(self.retained_floor, floor)?;", ""),
            (compaction, "store.merge_settled(floor)?", "store.clone()"),
            (mask, "cut: cut.version()", "cut: Version(0)"),
            (mask, "self.masks.is_retracted_at(slot, self.cut)", "self.masks.is_retracted_at(slot, Version(0))"),
            (mask, "self.masks.effective_at(self.cut)", "self.masks.effective_at(Version(u64::MAX))"),
        ):
            self.check_rejected_replacements("floor-reads", law, original, (mutant,))

    def test_counted_sources_and_cell_damage_follow_the_exact_row(self):
        counted = "a counted row contributes its identity and every unit together"
        source = "only a binary group key or the bound parent can name a fold source"
        retry = "a retry retains only selected cell damage and marks that same event"
        for law, original, mutant in (
            (counted, "*table == receipts_table()", "false"),
            (counted, "self.0.row(table, iid);", ""),
            (counted, "depend_on_units(&mut self.0, table, cells);", ""),
            (source, "fold_source(table == groups, key, name)", "fold_source(false, key, name)"),
            (source, "name.get(start..)?", "name.get(end..)?"),
            ("a put contributes its own identity and document",
             "event.iid, event.operation.document()", "event.iid, None"),
            ("a range uses the upper key only when bounded",
             "cells_step::is_bounded(hi.len())", "cells_step::is_bounded(lo.len())"),
            (source, "FoldSource::Unknown => None,", "FoldSource::Unknown => Some(table.clone()),"),
            ("a damaged unit column depends on every erasure", "None => read.any(),", "None => (),"),
            ("an unnamed source of a folded history depends on every erasure",
             "Some(source) => read.aggregate(&source),", "Some(_) => (),"),
            (retry, "aside_step::is_shown(columns.map(|selected| selected.contains(column)))", "true"),
            (retry, "aside_step::is_cut(selected.contains(column))", "false"),
            (retry, "self.note(table, event.iid, &event.header(), unread);", ""),
        ):
            self.check_rejected_replacements("erased-units", law, original, (mutant,))

    def test_scoped_drops_and_masks_do_not_disclose_a_hidden_write(self):
        mask = "a hidden change closes visible history without its payload or admission"
        earlier = "the empty follower searches earlier visible writes of the dropped table at their own cuts"
        named = "only a batch named in the current scope can supply a projected drop"
        direction = "only ascending pages consult drops through their projected upper bound"
        for law, original, mutant in (
            (mask, "visible(&written), has_readable_predecessor", "true, has_readable_predecessor"),
            (mask, "written.operation = StoredOperation::DELETE;", ""),
            (mask, "written.admission = None;", ""),
            (earlier, "image_step::drop_query(labelled, starts_empty)", "image_step::drop_query(labelled, false)"),
            (earlier, "batch.cut.basis.position() < at", "batch.cut.basis.position() <= at"),
            (earlier, "write.table == *table && event_visible", "event_visible"),
            (named, "image_step::named_drop(named)", "named.is_some()"),
            (named, "self.number_at(source, at).await?", "at"),
            (direction, "let dropped = if descending", "let dropped = if !descending"),
            (direction, "|(_, number, _)| *number <= upper", "|(_, number, _)| *number < upper"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_session_timeouts_keep_subsecond_precision_across_inputs(self):
        both = "opening and replacing a timeout retain the whole duration or disable zero"
        wire = "the wire timer validates both parts before constructing the duration"
        sql = "SQL applies the unit before testing for a disabled timer"
        for law, original, mutant in (
            (both, "statement_timeout: statement_timeout.filter(|limit| settings_step::timeout_enabled(limit.as_secs(), limit.subsec_nanos()))", "statement_timeout"),
            (both, "self.statement_timeout = timeout.filter(|limit| settings_step::timeout_enabled(limit.as_secs(), limit.subsec_nanos()))", "self.statement_timeout = timeout"),
            (wire, "wire_duration(timeout.seconds, timeout.nanos)", "wire_duration(timeout.seconds, 0)"),
            (wire, 'WireDuration::Invalid => return Err(Anomaly::from_code(INVALID_SETTING, "Invalid statement timeout duration"))', "WireDuration::Invalid => None"),
            (wire, "Some(Duration::new(seconds, nanos))", "Some(Duration::from_secs(seconds))"),
            (sql, "timeout_micros(number, unit)", "timeout_micros(number, Unit::Millis)"),
            (sql, "enabled_micros(micros)", "enabled_micros(number)"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_a_hidden_database_cannot_supply_a_floor_or_disclose_a_negative_id(self):
        authorize = "await visibility uses the catalog entry and its own read authorization"
        select = "only authorized per-database maxima become await floors"
        advance = "an advance joins the old and new positions of the same database"
        merge = "every merged floor retains its own database key"
        for law, original, mutant in (
            (authorize, "same_session = name == self.database", "same_session = true"),
            (authorize, "await_token_db_visibility(database.is_some(), same_session, read_auth)", "Named::Readable"),
            (select, "floor_named(named, ids.iter().max()", "floor_named(Named::Readable, ids.iter().max()"),
            (select, "ids.iter().max().map(|id| id.0)", "ids.iter().min().map(|id| id.0)"),
            (select, "floor.advance(Basis::new(database.database_id(), version))", "floor.advance(Basis::new([0; 16], version))"),
            (advance, "raised(held, Some(basis.version().0))", "Some(basis.version().0)"),
            (advance, "insert(basis.database_id(), Version(version))", "insert([0; 16], Version(version))"),
            (merge, "self.advance(Basis::new(database, version.0))", "self.advance(Basis::new(database, 0))"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_snapshot_identity_is_checked_again_at_the_admitted_cut(self):
        issue = "a committed snapshot seals its own cut and cap for the named principal"
        opened = "a snapshot opens only under the expected database and principal and checks the payload"
        identity = "snapshot history and binding retain their separate identities"
        select = "redemption retains the session floor and tightens the cap at the named cut"
        captured = "token checks and issuance share the cut and history of the same read"
        restore = "the session authenticates the held database before selecting its exact cut"
        for law, original, mutant in (
            (issue, "cut_position: cut.basis.position()", "cut_position: 0"),
            (issue, "cap: db.cap()", "cap: None"),
            (opened, "snapshot_binding(expected_database_id, principal)", 'snapshot_binding(expected_database_id, "")'),
            (opened, "!named::same_database(payload.database_id, expected_database_id)", "false"),
            (identity, ".chain_update(read.history_incarnation().to_be_bytes())", ""),
            (identity, ".for_principal(principal)", ""),
            (select, "            floor: session_floor,", "            floor: None,"),
            (select, "tighter_limit(self.cap, statement_cap)", "tighter_limit(None, statement_cap)"),
            (captured, "restored_token_rejected(restored.is_some(), token_matches)", "restored_token_rejected(false, token_matches)"),
            (captured, "system_reader.is_some(), unrestricted, true, true", "system_reader.is_some(), true, true, true"),
            (restore, "authenticated_snapshot(token, held.database_id(), principal_binding, keyring)", "authenticated_snapshot(token, [0; 16], principal_binding, keyring)"),
            (restore, "token.to_selector(basis.await_floor, basis.snapshot_time)", "token.to_selector(None, basis.snapshot_time)"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_idle_session_creation_and_commit_report(self):
        diagnose = "commit reports the retained abort diagnosis before synthesizing a missing reason"
        opening = "a new session wraps its own placement and parent cancellation"
        for law, original, mutant in (
            (diagnose, "tx.error().cloned().unwrap_or_else", "None.unwrap_or_else"),
            (diagnose, "crate::errors::COMMIT_MODE,", "crate::errors::INVALID_SNAPSHOT_TOKEN,"),
            (opening, "timezone, statement_timeout, parent)?", "timezone, None, parent)?"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_scoped_pages_respect_both_coordinate_systems(self):
        erase = "the scoped erase projects its own batch and preserves the raw stop"
        window = "the scoped scan checks raw retention and the projected interval of the same batch"
        cursor = "a partial scoped page resumes from its last emitted projected group"
        for law, original, mutant in (
            (erase, "self.number_at(&source, end).await?", "end"),
            (erase, "ScopedErase::Stop(raw) => Some(raw)", "ScopedErase::Stop(raw) => Some(upper)"),
            (erase, "ScopedErase::Expired => return Err(cursor_expired())", "ScopedErase::Expired => None"),
            (window, "source.floor, projected.position(), after, upper", "after, batch.cut.basis.position(), after, upper"),
            (cursor, "groups.last().filter(|_| more)", "groups.first().filter(|_| more)"),
            (cursor, "page_step::resume_at(last, descending)", "last"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_whole_row_erase_uses_every_shown_content_above_its_floor(self):
        floor = "shown holds only puts above the latest whole-row erase"
        content = "shown charges new units and holds the newest witness keyed by projected content"
        output = "shown emits every surviving content newest first with all visited units"
        read = "shown reads the requested row and its units and carries undecodable columns"
        for law, original, mutant in (
            (floor, "step::arrival(self.floor, precedence,", "step::arrival(None, precedence,"),
            (floor, "is_later(Some(floor), *held)", "is_later(Some(*held), floor)"),
            (content, "self.units.insert(unit)", "false"),
            (content, "if !read.columns.contains(*column)", "if read.columns.contains(*column)"),
            (content, "bincode::serialize(&content)", "bincode::serialize(&())"),
            (content, "step::keep_newest(held, precedence, event)", "()"),
            (content, "true, content.len(), event_bytes(&event)?", "true, 0, event_bytes(&event)?"),
            (output, "std::cmp::Reverse(*precedence)", "*precedence"),
            (output, "units: self.units,", "units: BTreeSet::new(),"),
            (read, ".chain(units)", ""),
            (read, "charge.hold(newest.take(read, event)?)", "Ok(())"),
            (read, "lacks: aside.columns()", "lacks: BTreeSet::new()"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("erased-units", law, original, (mutant,))

    def test_loss_before_and_after_read_delivery(self):
        classify = "only a typed key loss carries the key loss marker"
        delivery = "a delivered failure keeps its cause and observes a stop on the same snapshot"
        lookup = "the file lookup and the newest root answer concern the same loss"
        head = "only a confirmed head of the lost file database judges its table and file"
        guard = "the delivery guard checks the lost file or no lookup is claimed"
        report = "only a replaced or unsettled file wraps the original diagnosis"
        for law, original, mutant in (
            (classify, "FaultKind::KeyLost) => Loss::Erased { key_lost: true }", "FaultKind::KeyLost) => Loss::Damaged"),
            (classify, "EraseRetired) => Loss::Erased { key_lost: false }", "EraseRetired) => Loss::Erased { key_lost: true }"),
            (classify, "coded_loss(erased_since_basis(error),", "coded_loss(false,"),
            (delivery, "needs_transaction(self, stopped, loss(&error))", "needs_transaction(self, false, loss(&error))"),
            (lookup, "newest_answer(still_reads(lost).await)", "Newest::Reads"),
            (lookup, "told(loss == Loss::Missing, newest)", "told(false, newest)"),
            (head, "let head = database.linearizable_head().await?.into_head();",
             "let Ok(confirmed) = database.linearizable_head().await else { return Ok(true); }; let head = confirmed.into_head();"),
            (head, "u128::from_be_bytes(lost.database)", "u128::from_be_bytes(head.cut().basis.database_id())"),
            (head, "head.reads_file(&lost.table, &lost.file)", "head.reads_file(&lost.table, \"\")"),
            (guard, "guard.still_reads(&lost).await", "Ok(true)"),
            (guard, "told(loss(&error) == Loss::Missing, Newest::NotAsked)", "told(false, Newest::NotAsked)"),
            (report, "Told::Loss => return error,", "Told::Loss => \"retry\","),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_session_analytical_ranges_reach_the_matching_tickets(self):
        bounds = "analytical membership compares big-endian identities with both inclusive endpoints"
        count = "partitioning admits the count and emits each pair in big-endian order"
        tickets = "analytical tickets preserve each index, range, reader count and mask"
        for law, original, mutant in (
            (bounds, "u128::from_be_bytes(self.end.0)", "u128::from_be_bytes(self.start.0)"),
            (bounds, "contains_id(slice, u128::from_be_bytes(iid.0))", "contains_id(slice, u128::from_le_bytes(iid.0))"),
            (count, "if !has_slice(0, count)", "if false"),
            (count, "end: Iid(end.to_be_bytes())", "end: Iid(start.to_be_bytes())"),
            (tickets, "Ok((0..count)", "Ok((1..count)"),
            (tickets, ".zip(ranges)\n            .map", ".zip(ranges.into_iter().rev())\n            .map"),
            (tickets, "iid_range: Some(range),", "iid_range: None,"),
            (tickets, "                erase_mask_digest,\n            })", "                erase_mask_digest: [0; 32],\n            })"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_session_arrow_inputs_retain_the_original_page_and_failure(self):
        portal = "portal binding takes a single page and counts its actual rows"
        flight = "Flight conversion validates first and preserves decoder errors"
        for law, original, mutant in (
            (portal, "let rows = self.single_page().map(|page| page.as_record_batch().num_rows());",
             "let rows = Some(self.row_count());"),
            (portal, "input_step::bind_one(rows, &self.0)", "input_step::bind_one(Some(1), &self.0)"),
            (flight, "validate_page(batch)?;\n        match input_step::flight_page", "match input_step::flight_page"),
            (flight, "Some(decoded) => decoded.map(Self),", "Some(_) => Self::from_arrow(batch, memory),"),
            (flight, "ArrowDocuments::from_batch(batch, memory)", "Ok(None)"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_only_the_redeemed_statement_token_may_execute(self):
        admission = "a SQL token cannot replace a write capture at admission"
        execution = "execution compares the resolved token with the admitted token and passes through the clock and cap"
        for law, original, mutant in (
            (admission, "at_admission(asks, basis.capture.as_ref().and_then(QueryCapture::claim_reads).is_some())",
             "at_admission(asks, false)"),
            (admission, "basis.resume_token = selected.snapshot_token.flatten();", "basis.resume_token = None;"),
            (execution, "named == Some(snapshot_token)", "true"),
            (execution, "named.map(|token| token.is_some())", "named.map(|_| false)"),
            (execution, "system_time_cap: resolved.snapshot_time", "system_time_cap: None"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_held_stop_is_local_to_the_watched_work(self):
        for law, original, mutant in (
            ("creation and writer handoff detach the read and leave no work",
             "*self.watched.lock() = cleared(Weak::new());", "self.watched.lock().held = Weak::new();"),
            ("read replacement and statement start update the same locked watch",
             "capture_step::keep(&mut *self.watched.lock(), Arc::downgrade(held));", "capture_step::keep(&mut *self.watched.lock(), Weak::new());"),
            ("read replacement and statement start update the same locked watch",
             "capture_step::begin(&mut *self.watched.lock(), work);", "capture_step::begin(&mut *self.watched.lock(), self.cancellation.clone());"),
            ("a new statement replaces the token and clears the previous stop",
             "watched.work = Some(work);", "watched.work = None;"),
            ("a new statement replaces the token and clears the previous stop",
             "watched.stopped, Change::Begin", "watched.stopped, Change::Stop { has_work: true }"),
            ("refusal cancels only the attached work and uses its presence under the same lock",
             "work.cancel();", "self.cancellation.cancel();"),
            ("refusal cancels only the attached work and uses its presence under the same lock",
             "has_work: watched.work.is_some()", "has_work: true"),
            ("only a kept snapshot tells the transaction about the current stop",
             "Snapshot::Renewed => None,", "Snapshot::Renewed => Some(true),"),
            ("only a kept snapshot tells the transaction about the current stop",
             "asks_anew(held_stop)", "false"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_session_setting_commit_and_display(self):
        for law, original, mutant in (
            ("notifications compare displayed values and keep the new spelling",
             "notification(value, changed)", "notification(value, true)"),
            ("access replies use the current normalized setting and preserve other spellings",
             "access_reply(name == known::READ_ONLY,", "access_reply(true,"),
            ("the transaction merges both key sets against the original settings",
             "since.user_gucs.keys().chain(now.user_gucs.keys())", "now.user_gucs.keys()"),
            ("the transaction merges both key sets against the original settings",
             "after.cloned(), before != after", "after.cloned(), true"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_session_registry_expires_before_renewal(self):
        for law, original, mutant in (
            ("a duplicate cannot replace a live handle or an expiry notice",
             "first, idle, acquired);", "idle, first, acquired);"),
            ("one clock sample expires the handle before a presentation can renew it",
             "renew(&mut live.lease, now, acquire);", "renew(&mut live.lease, now, false);"),
            ("one clock sample expires the handle before a presentation can renew it",
             "self.expire(entry, now);\n        match entry", "match entry"),
            ("only a released user restarts the lease clock",
             "released(live.lease.users)", "released(1)"),
            ("expiry keeps the duration and reservation of the handle it closes",
             "expires(live.lease.users,", "expires(0,"),
            ("expiry keeps the duration and reservation of the handle it closes",
             "after: live.lease.limit,", "after: live.lease.idle,"),
        ):
            self.check_rejected_replacements("session-state", law, original, (mutant,))

    def test_temporal_scan_consumes_the_captured_admission(self):
        for law, original, replacement in (
            ("the selector preserves inclusive and exclusive ends",
             "basis_step::between(from.0, to.0)", "basis_step::from_to(from.0, to.0)"),
            ("the selector preserves inclusive and exclusive ends",
             "basis_step::from_to(from.0, to.0)", "basis_step::between(from.0, to.0)"),
            ("only the system window is capped at the cut successor",
             "valid.interval(clock)?", "valid.interval(cut)?"),
            ("only the system window is capped at the cut successor",
             "basis_step::cap_system(cut.0, cutoff.0,", "basis_step::cap_system(cut.0, cut.0,"),
            ("point and range resolvers use the same policy basis",
             "point_resolver(bounds, self.read.scan.clamp_valid_time, admitted)",
             "point_resolver(bounds, self.read.scan.clamp_valid_time, None)"),
            ("only an admitted covering event can skip the remaining entity",
             "== rtdb_fold_core::temporal::basis::Admission::Apply",
             "== rtdb_fold_core::temporal::basis::Admission::Skip"),
            ("a visit shows what the newer events left before it takes the event",
             "PolygonView::new(valid, system, header.valid_time)",
             "PolygonView::new(INITIAL_VALID_TIMES, INITIAL_SYSTEM_TIME_CEILINGS, header.valid_time)"),
            ("only an applied erase masks later steps of the same entity",
             "self.entity = Some((header.iid, step.row));",
             "self.entity = Some((header.iid, Row { erased: false, ..step.row }));"),
            ("point lookup skips unadmitted erases before testing for a terminal erase",
             "if !applies {", "if !applies && header.op != EventOp::Erase {"),
            ("only consecutive versions of the same admitted row share breakpoints",
             "self.cell.begin_version(self.iid == Some(header.iid));", "self.cell.begin_version(true);"),
            ("the shown interval respects the query clamp and valid bounds",
             "shown_slice(self.clamp_valid_time,", "shown_slice(false,"),
            ("a query's system window starts at the history floor, and only an erase reaches the versions stored below it",
             "{ selected } else { snapshot.readable_system_time(selected)? }", "{ selected } else { selected }"),
            ("a query's system window starts at the history floor, and only an erase reaches the versions stored below it",
             "if scan.includes_expired { selected }", "if false { selected }"),
            ("a snapshot refuses a system window that lies below its floor entirely",
             "from_floor(floor, window)?.ok_or_else(|| super::history_window(floor))",
             "from_floor(floor, window)?.ok_or(window)"),
        ):
            self.check_rejected_replacements("scan", law, original, (replacement,))

    def test_a_missing_page_never_counts_as_absent(self):
        law = "only a file page whose key is lost, and whose rows the erases explain, counts as absent"
        lost = "Err(error) if error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::KeyLost)) => {\n                let page"
        for original, replacement in (
            (lost, "Err(error) => {\n                let page"),
            (lost, lost.replace("Err(error) if ", "Err(error) if error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)) || ")),
            ("_ => refused,\n                    })?;", "_ => refused,\n                    }).ok();"),
        ):
            self.check_rejected_replacements("scan", law, original, (replacement,))

    def test_a_fragment_gives_its_rows_from_one_source(self):
        for law, original, replacement in (
            ("a fragment holds the scan's own rows only until its source is chosen",
             "    Remote(VecDeque<ColumnBatch>),", "    Remote(VecDeque<ColumnBatch>, PartitionScan<W>),"),
            ("the source that a fragment chose is the one that is read",
             "Some(batches) => Self::Remote(batches),", "Some(_) => Self::Local(fallback),"),
            ("what the asked node told is judged before anything is read",
             "Source::Nobody(error) => Err(error),", "Source::Nobody(_) => Ok(None),"),
        ):
            self.check_rejected_replacements("scan", law, original, (replacement,))

    def test_signed_slice_replacement_mutants(self):
        geometry = "a slice replacement selects the original overlapping assertions and preserves their outside fragments"
        signs = "original retractions and surviving fragments carry the source image at the replacing position"
        for law, original, mutant in (
            (geometry, "remaining, ended, lo, hi, stamp.1)", "remaining, ended, lo, hi, 0)"),
            (geometry, "edited(holding(&target.projection), ", "edited(Holding::Slices, "),
            (signs, "&version.image, &changes,", "&version.image, &changes[..1],"),
            (signs, "sign: if asserts { Sign::Plus } else { Sign::Minus }", "sign: if asserts { Sign::Minus } else { Sign::Plus }"),
            (signs, "remaining.splice(ended.start..ended.end, ended.surviving());", "remaining.drain(ended.start..ended.end);"),
            ("a put over no instant asserts nothing", "put.filter(|_| lo < hi)", "put"),
            ("a pruning merge of a table with an archive reads what its rows keep there before it drops a version",
             "let later = keep_rows_held_outside(&mut held.histories, &read, horizon);", "let later = std::mem::take(&mut held.histories);"),
            ("a row an archived run holds keeps every version", "{ &mut whole } else", "{ &mut step } else"),
            ("a row kept whole derives its entries from its whole history", "histories.append(&mut outside);", "outside.clear();"),
        ):
            self.check_rejected_replacements("signed-slice-replacement", law, original, (mutant,))

    def test_place_census_reservation(self):
        for law, original, mutants in (
            ("census reservation probes use the authenticated table generation and both passed interval bounds (R81)",
             "delta.get(&page.census.section).into_iter().flatten()",
             ("delta.values().flatten()",)),
            ("census reservation probes use the authenticated table generation and both passed interval bounds (R81)",
             "&& range.holds(&entry.key)", ("", "&& range.reaches(&entry.key)", "&& range.is_open()")),
            ("a census turn holds only in-range puts without predecessor occupancy and wholesale edits to its table (R81)",
             "return wholesale || census_probes(page, delta).any(|probe| !occupied.contains(&probe));",
             ("return true;", "return wholesale || census_probes(page, delta).next().is_some();", "return wholesale;")),
            ("hosted ordering admits predecessor occupancy from the staged decision's basis before checking the reservation (R81)",
             "open.snapshot(), &buffers, &table, &range, cut.basis.position(), buffers.read_memory(),",
             ("open.snapshot(), &buffers, &table, &range, position, buffers.read_memory(),",
              "base.snapshot(), &buffers, &table, &range, cut.basis.position(), buffers.read_memory(),")),
            ("embedded ordering checks retained occupancy in the predecessor before publishing the candidate (R81)",
             "if self.state.retains_occupancy(probe, self.head, &erased)",
             ("if state.retains_occupancy(probe, position, &erased)",)),
        ):
            self.check_rejected_replacements("place-census", law, original, mutants)

    def test_place_census_requires_footprint_authority(self):
        for law, original, replacement in (
            ("Data checks footprint authority before routing a place census",
             "self.admit(&admitted, &body.database, Right::ReadFootprint)?;", ""),
            ("a place census checks both rights on its authenticated target before opening occupancy",
             "RightSet::only(Right::Read).with(Right::ReadFootprint)", "RightSet::only(Right::ReadFootprint)"),
            ("a place census checks both rights on its authenticated target before opening occupancy",
             "self.admit_census_footprint()?;", ""),
        ):
            self.check_rejected_replacements("place-census", law, original, (replacement,))

    def test_retained_place_census(self):
        for law, original, mutants in (
            ("every retained put contributes even when its table declares no indexes (R77)",
             "if header.op == EventOp::Put {\n                occupied.push(",
             ("if header.op == EventOp::Put && derives_images {\n                occupied.push(",)),
            ("a filtered fork derives occupancy from all retained birth versions (R77)",
             "let postings = events.iter().filter(|event| event.header().op == EventOp::Put)\n        .map(|event| columnar_occupancy(defined, event, None)).collect::<Result<Vec<_>>>()?;",
             ("let postings = Vec::new();",)),
            ("a census admits only retained versions at its cut under lineage erasure (R77)",
             "entry.at <= cut && snapshot.admits_index_version(entry.at, Timestamp(entry.time))\n                && !hidden(erased, table, &entry.version) && !occupancy::closed(entry, |unit| erased.closes_in_memory(unit))?",
             ("entry.at >= cut", "entry.at <= cut && !hidden(erased, table, &entry.version)", "entry.at <= cut")),
            ("an uncovered persisted occupancy run refuses the complete census (R77)",
             "FileSection::Missing => return Err(uncovered()),",
             ("FileSection::Missing => continue,",)),
            ("the publication premise observes a place's first retained write after the census (R77)",
             "Ok(count + u64::from(extent?.first > since))",
             ("Ok(count + u64::from(extent?.last > since))", "Ok(count + u64::from(extent?.first >= since))", "Ok(count)")),
            ("the ordered witnessed guard refuses newly occupied places over its predecessor (R77)",
             "conflict: admission::conflict(new, self.version.0).map(Version)", ("conflict: None", "conflict: (new == 0).then_some(self.version)")),
            ("an ordered census premise binds the retained and predecessor table generation, erasure and complete authority (R77)",
             "occupancy::is_occupancy(&premise.section)", ("true",)),
            ("an ordered census premise binds the retained and predecessor table generation, erasure and complete authority (R77)",
             "premise.erasure == self.erasure", ("true",)),
            ("an ordered census premise binds the retained and predecessor table generation, erasure and complete authority (R77)",
             "if !self.admits(table, premise) {", ("if false {",)),
            ("the durable single-owner guard uses the shared verdict and the ordered count (R77)",
             "let judgment = predecessor.judge(&table, premise, since, |generation, since| {",
             ("let judgment = bypass(&table, premise, since, |generation, since| {",)),
            ("every embedded retained put contributes an occupancy posting inside the commit delta (R77)",
             "delta.entry(rtdb_index::occupancy::key(table.table_ref())).or_default().push(posting);",
             ("drop(posting);",)),
            ("every embedded retained put contributes an occupancy posting inside the commit delta (R77)",
             "self.unit_keys.extend(event.units().into_iter().flatten()",
             ("self.unit_keys.extend(BTreeSet::<Vec<u8>>::new().iter()",)),
            ("every embedded retained put contributes an occupancy posting inside the commit delta (R77)",
             "EventOperation::Put(row) => Some(row),",
             ("EventOperation::Put(_) => None,",)),
            ("the embedded page uses the shared census at the retained cut (R77)",
             "let occupancy = state.occupancy_at(&request.table.table_ref(), window.range(), at, &erased)?;",
             ("let occupancy = self.state.occupancy_at(&request.table.table_ref(), window.range(), self.head, &erased)?;",)),
            ("embedded occupancy masks closed units from indexed attachments (R77)",
             "hidden.push(entry.version);", ("let _ = entry.version;",)),
            ("the embedded guard uses the shared verdict and counts at the ordered predecessor (R77)",
             "let held = self.db.state.occupancy_at(table, &range, self.db.head, self.erased)?;",
             ("let held = self.db.state.occupancy_at(table, &range, since, self.erased)?;",)),
            ("the place premise uses complete indexed evidence at the prefetched predecessor (R77)",
             "return rtdb_index::occupancy::count_new(&sections.read(), &range, *generation, *since);",
             ("return Ok(0);", "return rtdb_index::occupancy::count_new(&sections.read(), &range, *generation, self.cut.basis.position());")),
            ("a continuation must name the same cut and retained selection (R77)",
             "!admission::retained_resume(cursor.cut == cut, cursor.context == context)", ("cursor.cut != cut", "cursor.context != context")),
        ):
            self.check_rejected_replacements("place-census", law, original, mutants)

    def test_held_place_census(self):
        for law, original, mutants in (
            ("opened hosted occupancy runs fill the frontier of the held window without an inventory stamp (R81)",
             "frontier.offer_run(entries, generation)", ("frontier.offer_run(entries, 0)",)),
            ("the hosted census selects a live declaration under whole-table authority",
             "found.map(|entry| (entry.generation, entry.dropped)), access == RowAccess::All",
             ("found.map(|entry| (entry.generation, false)), access == RowAccess::All", "found.map(|entry| (entry.generation, entry.dropped)), true")),
            ("the hosted enrollment must survive both floors of the captured head",
             "hosted::retained_pin(held, head.history_floor().0)", ("hosted::retained_pin(held, i64::MIN)",)),
            ("the hosted inventory commits each data object and inherited cap in order",
             "stamp_cap(stamp, trie.fork_cap);", ("stamp_cap(stamp, None);",)),
            ("the hosted inventory commits each data object and inherited cap in order",
             "stamp.update(data.sha256);", ("stamp.update([0; 32]);",)),
            ("the hosted cap commits its shape and both selected times",
             "stamp.update(time.to_be_bytes());", ("", "stamp.update(time.to_le_bytes());")),
            ("the hosted cap commits its shape and both selected times",
             "stamp.update(head.to_be_bytes());", ("", "stamp.update(head.to_le_bytes());")),
            ("the hosted cap commits its shape and both selected times",
             "(cap.position, cap.system_time.0, cap.valid_time.map(|time| time.0))",
             ("(cap.at, cap.system_time.0, cap.valid_time.map(|time| time.0))", "(cap.position, 0, None)")),
            ("the hosted inventory commits each data object and inherited cap in order",
             "stamp_step::data_tag(object.is_some())", ("stamp_step::data_tag(true)",)),
            ("the hosted inventory commits each data object and inherited cap in order",
             "stamp_step::length_word(key.len())", ("stamp_step::length_word(0)",)),
            ("the census cursor appends the last place after its timed cut and context",
             "place_census_step::cursor_bytes(bytes, &self.after)", ("place_census_step::cursor_bytes(bytes, &[])",)),
            ("only a bounded nonempty cursor suffix resumes the restored selection",
             "names_place(after.len(), MAX_KEY_BYTES)", ("names_place(bytes.len(), MAX_KEY_BYTES)",)),
            ("only a bounded nonempty cursor suffix resumes the restored selection",
             "context: header.context, after: after.to_vec()", ("context: header.context, after: bytes.to_vec()",)),
            ("the held cursor binds its live enrollment and admits only forward cuts and the unread suffix (R81)",
             "!admission::held_cut(hold.from.0, cut.version().0)", ("!admission::held_cut(0, cut.version().0)",)),
            ("the held cursor binds its live enrollment and admits only forward cuts and the unread suffix (R81)",
             "stamp.update(self.generation.to_be_bytes());", ("",)),
            ("the census frontier uses the admitted page size and reads the selected generation in range",
             "occupancy::Frontier::for_page(self.limit)", ("occupancy::Frontier::for_guard()",)),
            ("the census frontier uses the admitted page size and reads the selected generation in range",
             "occupancy::extents(read, &self.range, self.census.generation)", ("occupancy::extents(read, &self.range, 0)",)),
            ("the held cursor binds its live enrollment and admits only forward cuts and the unread suffix (R81)",
             "stamp.update(hold.opened.0.to_be_bytes());", ("stamp.update(hold.from.0.to_be_bytes());",)),
            ("the held cursor binds its live enrollment and admits only forward cuts and the unread suffix (R81)",
             "cursor.cut.basis.version().0, cut.version().0,", ("0, cut.version().0,",)),
            ("the held cursor binds its live enrollment and admits only forward cuts and the unread suffix (R81)",
             "cursor.context == context,", ("true,",)),
            ("the held cursor binds its live enrollment and admits only forward cuts and the unread suffix (R81)",
             "cursor.cut.basis.database_id() == cut.database_id()", ("true",)),
            ("the passed interval includes every admitted place through the last emitted key or the end of the range (R81)",
             "let range = (self.range.0.clone(), upper);",
             ("let range = (Vec::new(), upper);", "let range = (self.range.0.clone(), Vec::new());")),
            ("the passed interval includes every admitted place through the last emitted key or the end of the range (R81)",
             "admission::page_end(self.hold, more, places.last().map(Vec::as_slice))",
             ("admission::page_end(self.hold, more, places.first().map(Vec::as_slice))",
              "admission::page_end(None, more, places.last().map(Vec::as_slice))")),
            ("the passed interval includes every admitted place through the last emitted key or the end of the range (R81)",
             "let more = extents.next().transpose()?.is_some();", ("let more = false;",)),
            ("the passed interval includes every admitted place through the last emitted key or the end of the range (R81)",
             "let upper = occupancy::after(after).0;", ("let upper = occupancy::after(None).0;",)),
            ("the passed interval includes every admitted place through the last emitted key or the end of the range (R81)",
             "cursor: after.map(cursor)", ("cursor: None",)),
            ("the ordered witness retains its original hold and tests first occupancy only in its passed range (R81)",
             "held == Some(&premise.hold)",
             ("true",)),
            ("the ordered witness retains its original hold and tests first occupancy only in its passed range (R81)",
             "premise.hold.from.0, since, self.version.0", ("0, since, self.version.0",)),
            ("the ordered witness retains its original hold and tests first occupancy only in its passed range (R81)",
             "since, self.version.0, self.admits(table, &premise.census)", ("since, u64::MAX, self.admits(table, &premise.census)", "since, self.version.0, true",)),
            ("the ordered witness retains its original hold and tests first occupancy only in its passed range (R81)",
             "if !self.admits_range(table, premise, since, held) {", ("if false {",)),
            ("the ordered witness retains its original hold and tests first occupancy only in its passed range (R81)",
             "has_new(&premise.range, generation, since)", ("has_new(&occupancy::after(None), generation, since)",)),
            ("the census frontier never loses a smaller admitted place and merges the first version across runs (R81)",
             "self.entries.pop_last();", ("self.entries.pop_first();",)),
            ("the census frontier never loses a smaller admitted place and merges the first version across runs (R81)",
             "*first = (*first).min(entry.at);", ("*first = (*first).max(entry.at);",)),
            ("the bounded range guard tests earliest retained occupancy and includes one lookahead beyond a full page (R81)",
             "Self::new(limit.saturating_add(1))", ("Self::new(limit)",)),
            ("the bounded range guard tests earliest retained occupancy and includes one lookahead beyond a full page (R81)",
             "if extent?.first > since", ("if extent?.last > since",)),
            ("each held hosted continuation takes the confirmed head (R81)",
             "(None, Some(self.handle.confirm_head_read_captured().await?))",
             ("(Some(cursor.cut.basis.position()), None)",)),
            ("opened hosted occupancy runs fill the frontier of the held window without an inventory stamp (R81)",
             "census.held_window(resume.as_ref(), hold, limit)?",
             ("census.window(resume.as_ref(), floor, inventory.finalize().into(), limit)?",)),
            ("embedded held pages scan admitted versions at the fresh head (R81)",
             "if hold.is_some() { self.head } else { cursor.cut.basis.position() }",
             ("cursor.cut.basis.position()",)),
            ("embedded ordered range judgment checks the held range under the admitted erase state (R81)",
             "self.db.state.census_frontier(table, range, self.db.head, generation, self.erased, &mut frontier)?;",
             ("self.db.state.census_frontier(table, &occupancy::after(None), self.db.head, generation, self.erased, &mut frontier)?;",
              "self.db.state.census_frontier(table, range, since, generation, self.erased, &mut frontier)?;")),
            ("the durable ordered range judgment reads the passed interval at the predecessor (R81)",
             "&self.snapshot, self.storage, table, range, self.cut.basis.position(), &self.memory,",
             ("&self.snapshot, self.storage, table, &rtdb_index::occupancy::after(None), self.cut.basis.position(), &self.memory,",
              "&self.snapshot, self.storage, table, range, *since, &self.memory,")),
            ("durable Submit and Publish supply the live enrollment and witnessed range to the shared judge (R81)",
             "predecessor.judge_range(&table, page, since, hold.as_ref(), |range, generation, since| {",
             ("predecessor.judge_range(&table, page, since, Some(&page.hold), |range, generation, since| {",)),
        ):
            self.check_rejected_replacements("place-census", law, original, mutants)

    def test_placed_place_census(self):
        """R77 at N > 1: a placed census certifies every owner's cells and merges occupancy by cell custody."""
        for law, original, mutants in (
            ("the shared continuation commits to the erase state and retained inventory (R77)",
             'stamp.update(erasure);\n        stamp.update(inventory);',
             ('stamp.update(inventory);', 'stamp.update(erasure);')),
        ):
            self.check_rejected_replacements("place-census", law, original, mutants)

    def test_retained_batch_identity_mutants(self):
        for law, original, mutant in (
            ("a retained identity comes from a put of the same table and entity",
             "batch_step::retain_id(name.take(), decoded_id(event))", "batch_step::retain_id(None, decoded_id(event))"),
            ("only unnamed entities consult the newest decodable historical id",
             "histories.point(table, *iid)?.iter()", "histories.point(table, *iid)?.iter().rev()"),
            ("only the document id can name a retained write",
             'document()?.get("_id")', 'document()?.get("id")'),
            ("a retained write needs its resolved identity before grouping",
             "ids.get(&(table.clone(), event.iid)).cloned()", "ids.get(&(table.clone(), Iid::default())).cloned()"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_retained_batch_cut_pair_mutants(self):
        for law, original, mutant in (
            ("the retained clocks come from the captured head and its clipped upper cut",
             "storage.recorded_time(head, upper).await?", "storage.recorded_time(head, after).await?"),
            ("the retained clocks come from the captured head and its clipped upper cut",
             "batch_step::reads_batch_time(upper, current.basis.position())", "batch_step::reads_batch_time(upper, upper)"),
            ("the retained cut pair uses both batch keys at one admitted database",
             "[position, batch_step::position_before(position)]", "[position, position]"),
            ("the retained cut pair uses both batch keys at one admitted database",
             "batch_step::cut_pair(position, cut(position), &cut)", "batch_step::cut_pair(position, cut(0), &cut)"),
            ("the retained cut pair uses both batch keys at one admitted database",
             "batch_step::batch_clock(times.batch_time(position), Timestamp::MIN)", "batch_step::batch_clock(times.batch_time(0), Timestamp::MIN)"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_batch_change_images_follow_order_and_visibility(self):
        for law, original, mutant in (
            ("the batch partitions the same entity by the full sorted precedence key",
             "events.sort_unstable_by_key(|event| event.header().precedence())",
             "events.sort_unstable_by_key(|event| event.system_from)"),
            ("the batch partitions the same entity by the full sorted precedence key",
             "written.covers(event.header().precedence())", "written.covers(write.event.header().precedence())"),
            ("only a requested live predecessor can accompany the close",
             "close_plan(previous, current.is_some(), change_step::shows_before(images))",
             "close_plan(previous, current.is_some(), true)"),
            ("the newest covering event decides the image even on removal",
             "history.iter().find(|event| event.valid_time.contains(valid_at))",
             "history.iter().rev().find(|event| event.valid_time.contains(valid_at))"),
            ("the first held drop across followed tables wins",
             ".find(|&at| may_hold(table, at))", ".find(|_| true)"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_delivery_admission_reads_both_address_lengths_and_all_evidence(self):
        law = "delivery admission uses the actual receipt flags, address lengths, predecessor count and typed key limit"
        for original, mutant in (
            ("self, positioned, receipt, admission,", "self, positioned, true, admission,"),
            ("self, positioned, receipt, admission,", "self, positioned, receipt, false,"),
            ("place.len(), id.len(), before,", "id.len(), place.len(), before,"),
            ("id.len(), before, crate::model::MAX_KEY_BYTES,", "id.len(), 0, crate::model::MAX_KEY_BYTES,"),
            ("id.len(), before, crate::model::MAX_KEY_BYTES,", "id.len(), before, usize::MAX,"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_change_feed_admission_mutants(self):
        for law, original, mutant in (
            ("only actual readable nonredacted events project stored admission",
             "telling.admitted.then_some(event.admission.as_ref())", "telling.visible.then_some(event.admission.as_ref())"),
            ("the feed exposes exact admission only when the selected event remains visible",
             "touch.admission.as_ref().filter(|_| touch.visible && !touch.withheld)", "touch.admission.as_ref()"),
            ("erased address markers never read stored admission",
             "writer_receipt(at, key, None)", "writer_receipt(at, key, admission)"),
            ("feed release decodes only canonical bounded admission bytes",
             "if !rtdb_value::canonical::is_encoding(bytes, &admission.encode_to_vec()) {", "if false {"),
            ("feed release decodes only canonical bounded admission bytes",
             "open_admission_body(&admission)?;", ""),
        ):
            self.check_rejected_replacements("authz-feed-admission", law, original, (mutant,))

    def test_counter_sweep_uses_the_captured_evidence(self):
        for law, original, mutant in (
            ("a sweep resumes only the authenticated cursor of this owner and wake",
             "cursor.owner_epoch, cursor.due_through_micros,", "cursor.writer_epoch, cursor.due_through_micros,"),
            ("a sweep resumes only the authenticated cursor of this owner and wake",
             "sweeps_on(life.as_ref() == incarnation, sealed, sweep)", "sweeps_on(true, sealed, sweep)"),
            ("a sweep resumes only the authenticated cursor of this owner and wake",
             "call.principal.reader_scope(&body.database) != ReaderScope::Unrestricted", "false"),
            ("a counter page seals its exclusive address and releases under renewed scope",
             "address_to_wire(after)", "Default::default()"),
            ("a counter page seals its exclusive address and releases under renewed scope",
             "let release = read_release(&admitted, &call).await?;", "let release = unchecked();"),
            ("the sweep advances from the pending page and repeats the same selection",
             "advance_idle_owner_time(Version(after_version),", "advance_idle_owner_time(Version(0),"),
            ("the Home sweep closes only under the confirmed clock and its keeper witness",
             "counter_floor(cut.system_time.0,", "counter_floor(due_through.0,"),
            ("the Home sweep closes only under the confirmed clock and its keeper witness",
             "counter_owner(owner, rtdb_writer::cut_evidence::HOME_OWNER)", "counter_owner(owner, owner)"),
            ("counter coverage projects the same cut into incarnation restore and page",
             "home.owner_counter_page(tenure, through, floor, due_through, after)",
             "home.owner_counter_page(tenure, through, due_through, due_through, after)"),
        ):
            self.check_rejected_replacements("owner-family-admission", law, original, (mutant,))

    def test_every_owner_read_is_admitted_under_the_committed_family_mask(self):
        shell = "owner-family-admission"
        for law, original, mutants in (
            ("an owner's admitted state is the committed mask whole, joined with the owner's own folded masks (SHARD-v2 R52)",
             "        masks.extend(own);\n", ("",)),
            ("an owner's admitted state is the committed mask whole, joined with the owner's own folded masks (SHARD-v2 R52)",
             "let mut masks = (**committed).clone();", ("let mut masks = (**own).clone();",)),
            ("a read admission admits a shard owner through the one owner rule (SHARD-v2 R52)",
             "head.opened_as_owner(&self.masks)", ("head.opened(&self.masks)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "no read path of an owner consults a resolution gate (SHARD-v2 R52)",
            "        head.opened_as_owner(&self.masks)",
            ("        admission.require_resolved_at(head)?; head.opened_as_owner(&self.masks)",))
        for original, replacement in (
            ("let state = self.handle.erase_status(erased, &head).await?;",
             "let state = self.handle.erase_status(erased, &head).await?; let rows = head.registers().read(current, &[]).await?;"),
        ):
            self.check_forbidden_replacements(
                shell, "an unopened head gives serving its registers and definitions alone", original, (replacement,))
        self.check_forbidden_replacements(
            shell, "only serving reads the registers of an unopened head",
            "        let read = read_capture::admit(&head, storage, ReadSelector::linearizable()).await?;",
            ("        let read = read_capture::admit(head.registers(), storage, ReadSelector::linearizable()).await?;",))
        self.check_forbidden_replacements(
            shell, "the aligned owner admission needs no resolution gate (SHARD-v2 R52)",
            "    /// Admits the owner under the whole committed family mask",
            ("pub fn require_resolved_in(masks: &LineageErasures, placement: &ShardPlacement) -> Result<()> { Ok(()) }\n    /// Admits the owner under the whole committed family mask",))

    def test_a_purge_receipt_authenticates_the_mask_audited_over_retained_roots(self):
        for law, original, mutants in (
            ("disposal offers the same purged state under the debt count read before the attempt",
             "let held = error.code == crate::errors::ERASE_STAGING_HELD;", ("let held = true;",)),
            ("disposal offers the same purged state under the debt count read before the attempt",
             "Ok((state, purged))", ("Ok((state, true))",)),
            ("disposal offers the same purged state under the debt count read before the attempt",
             "committed.basis.position(), committed, judged, state,", ("committed.basis.position(), committed, 0, state,",)),
            ("missing lines include resolutions and lost regions before the undated fallback",
             "missing_step::undated(missing.len())", ("false",)),
            ("only the winning give up writes the missing evidence at its own position",
             "archive.give_up(self.issuer, basis.position(), judged)", ("archive.give_up(self.issuer, basis.position(), 0)",)),
            ("only the winning give up writes the missing evidence at its own position",
             "stays @ (GaveUp::Published | GaveUp::OwedSince) => return Ok(Some(stays)),",
             ("GaveUp::Published | GaveUp::OwedSince => {}",)),
            ("a hosted receipt binds the audited mask from the committed ledger to its settled surfaces",
             "if !evidence.audited_under(&family_mask_digest) {",
             ("if false {", "if !evidence.audits.passed_under(&family_mask_digest) {")),
            ("the receipt reads every later committed position that closes the erase's units, with its progress records (SHARD-v2 R53)",
             "if progress.audits.still_reached() { continue; }", ("",)),
            ("coverage under an earlier attachment rule cannot certify the current mask",
             "prior.audited_under(&family_mask_digest);", ("prior.audits.passed_under(&family_mask_digest);",)),
            ("coverage under an earlier attachment rule cannot certify the current mask",
             "if passed { prior.answered_by(pass) } else { BTreeSet::new() }", ("prior.answered_by(pass)",)),
            ("coverage under an earlier attachment rule cannot certify the current mask",
             "let covered = plan::PassCoverage::of(&prior, audited_mask);",
             ("let covered = plan::PassCoverage::of(&prior, true);",)),
            ("coverage under an earlier attachment rule cannot certify the current mask",
             "let attested = audited_mask || passed;",
             ("let attested = true;",)),
            ("a pass is due for a pending or owed root that no audit judged",
             "let mut roots = member.pending.clone();", ("let mut roots = BTreeSet::new();",)),
            ("a pass is due for a pending or owed root that no audit judged",
             "roots.extend(self.evidence.owed_of(member.database));", ("",)),
            ("a retained image holds the erase until each pending and owed root is judged",
             "unread.extend(evidence.owed_of(member));", ("",)),
            ("a retained image holds the erase until each pending and owed root is judged",
             "if evidence.audits.still_reached() { return Ok(Err(ImagesHeld::Unaudited)); }", ("",)),
            ("a retained image holds the erase until each pending and owed root is judged",
             "if !super::joins::all_judged(&judged_before.judged(member, &retained.pending)) { return Ok(Err(ImagesHeld::Root)); }",
             ("", "if !super::joins::all_judged(&evidence.judged(member, &retained.pending)) { return Ok(Err(ImagesHeld::Root)); }")),
            ("a receipt waits for every owed root",
             "read_subjects(evidence.owes_a_root(),", ("read_subjects(false,",)),
            ("a receipt waits for the search by unit over a root past the erase",
             "evidence.owes_search(self.issuer, position, entry)) {", ("false) {",)),
            ("log review waits for every original and subsequently claimed member",
             "settlement.settles(DatabaseId::from_uuid(self.issuer), position),", ("true,",)),
            ("log review waits for every original and subsequently claimed member",
             "entry.discharged_by(self.issuer.into_bytes(), &settlement),", ("true,",)),
            ("log review waits for every original and subsequently claimed member",
             "leaves_a_member(&evidence, &settlement),", ("false,",)),
            ("the purge signature binds the mask digest after the physical settlement",
             "put_bytes(&mut hash, &receipt.family_mask_digest);", ("",)),
            ("the purge signature binds the mask digest after the physical settlement",
             "put_bytes(&mut hash, &lost.statement_digest);", ("",)),
            ("the purge signature binds the retirement floor and digest",
             "hash.update(retired.floor.to_be_bytes());", ("",)),
            ("the purge signature binds the retirement floor and digest",
             "put_bytes(&mut hash, &retired.digest);", ("",)),
            ("the purge signature binds the mask digest after the physical settlement",
             "hash.update(receipt.key_home.to_be_bytes());", ("",)),
            ("a verifier takes a purge over attested key buckets alone unless its caller says otherwise",
             "AcceptedKeyHomes::Attested => Some(proto::KeyHomeKind::AttestedBuckets as i32)",
             ("AcceptedKeyHomes::Attested => None", "AcceptedKeyHomes::Attested => Some(proto::KeyHomeKind::LocalFiles as i32)")),
            ("a verifier takes a purge over attested key buckets alone unless its caller says otherwise",
             "step::check(signed, receipt_digest(receipt), required, receipt.key_home)",
             ("step::check(signed, signed, required, receipt.key_home)", "step::check(signed, receipt_digest(receipt), None, receipt.key_home)")),
            ("a receipt states the key home that the settling store opened",
             "evidence.key_home = self.store.keys().lineages().home_kind();", ("",)),
        ):
            self.check_rejected_replacements("purge-receipt", law, original, mutants)
        self.check_rejected_replacements(
            "owner-mask-fence",
            "the family window classifies each member's retained roots and carries forward departed members",
            "for catalog in plan.retained_catalogs(member).await? {",
            ("for catalog in [Arc::clone(&member.catalog)] {",),
        )

    def test_read_admission_rejects_another_head_or_a_missing_erasure_gate(self):
        gate = "check_erasure_pending(head, cut.basis, tables).await?;"
        self.check_rejected_replacements(
            "view-cache", "read admission selects the cut and checks erasure on the same head",
            gate, (gate.replace("(head,", "(other_head,"), ""),
        )

    def test_a_nearest_join_refuses_a_list_that_was_cut_short(self):
        self.check_rejected_replacements(
            "answer-guard", "a nearest join passes on a right list only when it is whole",
            "if !crate::request_limit::is_whole_list(page.rows.len(), page.resume.is_some(), *per as usize) {",
            ("if page.rows.is_empty() {",),
        )

    def test_a_claim_about_the_present_needs_a_confirmed_head(self):
        for law, original, mutant in (
            ("only the writer's confirmation makes a confirmed head",
             "writes.confirmed_head().await.map(|head| Self(UnopenedHead::from(head)))",
             "writes.replayed_head().await.map(|(_, head)| Self(UnopenedHead::from(head)))"),
            ("the served definition and keyed history take the confirmed head",
             "self.linearizable_head().await?.definition(&self.storage, table).await",
             "crate::feeds::read_definition(self.applied_head().await?.registers(), &self.storage, table).await"),
            ("a waiting feed ends when its seat lost the writer",
             "let head = self.handle.feed_head().await?;", "let head = self.applied_head().await?;"),
            ("a feed waits at a confirmed head on a seat",
             "        if self.is_seat() {\n            return self.linearizable_head()",
             "        if self.follows() {\n            return self.linearizable_head()"),
            ("a scoped statement takes the head of an unscoped one",
             "placed.handle().statement_head(at).await?", "placed.applied_head().await?"),
            ("a statement as of a time takes a head that settles it or that the writer confirmed",
             "InstantHead::Confirmed => Ok(Arc::new(self.linearizable_head().await?.into_head())),", "InstantHead::Confirmed => Ok(applied),"),
            ("a statement as of a time takes a head that settles it or that the writer confirmed",
             "instant_head(last, asked.0, self.is_seat(),", "instant_head(last, asked.0, true,"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("view-cache", law, original, (mutant,))

    def test_an_admitted_read_cannot_leave_its_head_cut_or_tables(self):
        for law, original, replacement in (
            ("write preparation and execution both project the session floor",
             "open.read_basis(timezone, search_path, self.read_floor.as_deref().map(|floor| &floor.value))", "open.read_basis(timezone, search_path, None)"),
            ("both open write paths pass the floor into capture",
             "self.read = true;\n        self.staged.capture(timezone, search_path, floor)", "self.read = true;\n        self.staged.capture(timezone, search_path, None)"),
            ("the session floor names the same database and a covered durable position",
             "head.meta.floor_held(cut.basis.position(), cut.basis.position(), floor.position())",
             "head.meta.floor_held(floor.position(), floor.position(), cut.basis.position())"),
            ("the session lets go of the floor that a refusal names as undone, and of no other",
             "kept.forget(&floor.database_id());", ""),
            ("the attachment projects the session floor for the private capture",
             "floor.and_then(|floor| floor.basis_for(&database.database_id()))", "None"),
            ("both session paths check their sole durable partition before token issuance",
             "partition.read().require_floor(floor)?;", ""),
            ("only a pending catalog replay retains the minimum requested cap",
             "reopen_cap.map_or(cap, |held| held.min(cap))", "cap"),
            ("private segments layer over the observed base",
             "buffer.snapshot_over(base.snapshot())", "buffer.snapshot()"),
            ("even an empty segment map installs the transaction key and cap",
             "visible.caps.time = Some(tx_key.system_time);", "visible.caps.time = None;"),
            ("the live batch supplies private writes and finishes against its durable claim",
             "basis: base.cut().basis,", "basis: latest.cut().basis,"),
            ("one staged batch supplies the overlay, base observation, clock and claim recorder",
             "let key = read.snapshot().tx_basis()", "let key = other.snapshot().tx_basis()"),
            ("one staged batch supplies the overlay, base observation, clock and claim recorder",
             "claim_reads: Arc::clone(batch.claim_reads())", "claim_reads: Arc::default()"),
            ("one producer supplies the delivery name, attachment and tenure",
             "token: Arc::clone(producer.attachment_generation())", "token: current_generation"),
            ("replay binds the actual log producer and the transaction guard keeps its base",
             "delivery(InflightBasis::of(overlaid.read()))", "delivery(InflightBasis::of(current.read()))"),
            ("replay binds the actual log producer and the transaction guard keeps its base",
             "if !std::ptr::eq(log_capture.attachment.as_ptr(), Arc::as_ptr(held))", "if false"),
            ("the guard is built from the attachment admitted for this replay",
             "Arc::clone(self.catalog()), &held, inflight,", "Arc::clone(self.catalog()), &other, inflight,"),
            ("the mirror applies read admission to the same head that it returns",
             "            Arc::new(mirrored)\n",
             "            self.coalesced_head().await?\n"),
            ("read admission resolves the cut on the same head",
             "self.statement_head(at).await?", "self.coalesced_head().await?"),
            ("read admission resolves the cut on the same head",
             "read_capture::admit(&admission.mask(&head), storage, at).await?",
             "read_capture::admit(&admission.mask(&self.applied_head().await?), storage, at).await?"),
            ("the placed handle uses the holder-confirmed head",
             "self.confirmed_heads.run(false, |_| async {", "self.heads.run(false, |_| async {"),
            ("the placed handle uses the holder-confirmed head",
             "ConfirmedHead::of(&self.writes).await.map_err(not_held)", "self.applied_head().await"),
            ("direct confirmation requires a durable cut and fresh family masks",
             "target: target.0", "target: self.through.0"),
            ("direct confirmation requires a durable cut and fresh family masks",
             "state.transactions.owed_notice().is_some()", "false"),
            ("direct confirmation requires a durable cut and fresh family masks",
             "through: Lsn(through)", "through: Lsn(u64::MAX)"),
            ("direct confirmation requires a durable cut and fresh family masks",
             "self.stand.unknown_seen(), current.fence_seen()", "false, false"),
            ("direct confirmation requires a durable cut and fresh family masks",
             "if !still_live || self.input.is_closed()", "if !still_live"),
            ("direct confirmation requires a durable cut and fresh family masks",
             "snapshot.erasures.confirmed_masks(&chain).await?", "Some(cached)"),
            ("direct confirmation requires a durable cut and fresh family masks",
             "current.decision.mark.generation == snapshot.decision.mark.generation", "true"),
            ("direct confirmation requires a durable cut and fresh family masks",
             "&& prefix.answers(cut, current) == Answers::Now", "&& true"),
            ("the holder confirms the same settled writer head it returns",
             "Ok((head, self.planned(mark)))", "Ok((self.applied_head().await?, self.planned(mark)))"),
            ("the holder confirms the same settled writer head it returns",
             "            None => self.fresh_planned_head().await?,", "            None => (self.applied_head().await?, mark),"),
            ("a leased planned head control confirms the same settled writer head it returns",
             "let Some(read) = seat.confirm_leased().await? else { return Ok(None) };", "let read = seat.last_read();"),
            ("an active query carries the captured head and its admission into its admitted read",
             "let read = self.placed.handle().admit_read(self.placed.files(), at).await?;",
             "let read = self.placed.handle().admit_read(self.placed.files(), ReadSelector::latest()).await?;"),
            ("a session write reads the admitted head and cut with every table resident",
             "admitted.open_read(&tables).await?",
             "admitted.open_read(&[]).await?"),
            ("a query read carries the captured head and its admitted cut",
             "AdmittedCut::from_basis(open(head, storage, selector).await?, selector.cap)",
             "AdmittedCut::from_basis(open(head, storage, selector).await?, None)"),
            ("table residency keeps the captured fold metadata",
             "        let snapshot = self.snapshot().clone().with_trie_catalog(Arc::new(view));\n        Ok(self.clone().with_snapshot(snapshot))",
             "        let snapshot = self.snapshot().clone();\n        Ok(self.clone().with_snapshot(snapshot))"),
            ("The statement binds against the admitted Home cut without loading tables",
             "read_prefix(self.head(), None, self.cut())",
             "read_prefix(self.head(), None, ReadCut::row_fold(self.head(), self.head().cut()))"),
            ("The statement opens its selected stored tables at that same cut",
             "read_prefix(&head, None, self.cut())",
             "read_prefix(&head, None, ReadCut::row_fold(&head, head.cut()))"),
            ("statement residency retains a typed read at the captured cut",
             "&& cap < time",
             "&& cap > time"),
            ("the catalog takes its basis from the admission and only an opened snapshot carries a separate basis",
             "ReadStage::Catalog { admitted, .. } => Some(admitted.basis())", "ReadStage::Catalog { .. } => None"),
            ("the statement gives its typed read to Query",
             "let capture = admitted.open(tables, Arc::clone(&self.storage)).await?;",
             "let capture = admitted.unloaded(Arc::clone(&self.storage))?;"),
            ("the statement gives its typed read to Query",
             "opened.cap_partitions(*reopen_cap)?;",
             "opened.cap_partitions(None)?;"),
            ("the held query opens each admitted database over the stored tables its statement scans",
             "catalog.read_view = Arc::default();",
             ""),
        ):
            self.check_rejected_replacements("view-cache", law, original, (replacement,))

    def test_serving_admits_pending_erasures_and_derives_statement_places(self):
        shell = "sharded-serving"
        for law, original, replacement in (
            ("the read law checks pending erasures before it opens a table",
             "    check_erasure_pending(head, cut.basis, tables).await?;\n", ""),
            ("point access names each iid's place for a table placed by a column, Home for a table placed at home",
             "let places = if home {", "let places = if true {"),
            ("point access names each iid's place for a table placed by a column, Home for a table placed at home",
             "access_step::scan_route(scan.access.points(), rows.class().column())", "access_step::scan_route(scan.access.points(), None)"),
            ("the places of a statement are none where any scanned table's keys are unbounded",
             "Some(PlaceDemand::EveryPlace) => return None,", "Some(PlaceDemand::EveryPlace) => BTreeSet::new(),"),
            ("the places of a statement are none where any scanned table's keys are unbounded",
             "places.extend(keys.places()?.iter().copied());", "places.extend(keys.places().into_iter().flatten());"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_anchored_receipt_read_passes_session_admission(self):
        shell = "view-cache"
        read = "an anchored receipt read decodes its anchor, then is admitted, then reads through the admitted session"
        for law, original, replacement in (
            (read, "let receipt = admitted.tx_status(key, anchor).await", "let receipt = database.tx_status(key, anchor).await"),
            (read, "let anchor = transact::status_anchor(&mut request, call.memory()).map_err(unasked_status)?;\n        let database",
             "let anchor = transact::status_anchor(&mut request, call.memory()).map_err(unasked_status)?;\n        let _place = self.host.node().catalog().database(&call.database).map_err(rtdb_wire::grpc::anomaly)?;\n        let database"),
            ("decoding a receipt anchor reads no database",
             "request.anchor.take().map(|anchor| decode_anchor(anchor, memory)).transpose()",
             "request.anchor.take().map(|anchor| decode_anchor(anchor, memory)).transpose().and_then(resolve_place)"),
            ("an admitted receipt read checks its attachment before and after the read",
             ".tx_status(&key, anchor.as_ref(), ports.cancellation)\n            .await?;\n        self.check_still_attached().map_err(WriteEnd::behind)?;",
             ".tx_status(&key, anchor.as_ref(), ports.cancellation)\n            .await?;"),
            ("the anchor chooses the shard of an unscoped receipt only; a scoped receipt is never anchored",
             "(Self::Scoped { .. }, Some(_)) => Err(", "(Self::Scoped { writer, scope }, Some(_)) => Ok(writer.tx_status_scoped(key, &scope, cancellation).await?).or(Err("),
            ("an anchored receipt is read at the shard owning the anchor's place in the current lineage",
             "self.tx_status_at(key, namespace, place).await", "self.tx_status(key).await"),
            ("the placed attachment reads a native anchored receipt at its anchor",
             "self.handle.tx_status_anchored(key, namespace, anchor).await",
             "self.handle.tx_status_at(key, namespace, rtdb_value::id::Place::Home).await"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_staged_resolution_keeps_every_stop_and_applies_the_whole_intent(self):
        stops = "the staged read reports every stop and only a fresh judgment drops its resolution"
        for law, original, mutant in (
            ("the staged read marker begins clear and is set before capture",
             "Self { staged, read: false }", "Self { staged, read: true }"),
            ("the staged read marker begins clear and is set before capture",
             "self.read = true;", "self.read = false;"),
            (stops, "error.code == rtdb_database::errors::REQUEST_CANCELLED,", "false,"),
            (stops, "error.code == crate::errors::TRANSACTION_ATTACHMENT,", "false,"),
            (stops, "match resolution_basis(settled, came)", "match resolution_basis(false, came)"),
            (stops, "JudgedAt::Kept => resolved,", "JudgedAt::Kept => Ok(FirstAttempt::None),"),
            ("the batch applies every operation in order before sealing its reads",
             "for operation in operations {", "for operation in operations.iter().rev() {"),
            ("only a linearizable read opens an unconditionally confirmed batch",
             "let read = driver.query().write_read(cancellation).await?;",
             "let read = driver.query().write_read_optimistic(cancellation).await?.into_read().0;"),
            ("only a linearizable read opens an unconditionally confirmed batch",
             "Ok(Staged { batch, inflight, visibility, confirmed })",
             "Ok(Staged { batch, inflight, visibility, confirmed: true })"),
            ("the staged write takes its held read from the batch selected by its mode",
             "WriteReadMode::Linearizable => open_batch(", "WriteReadMode::Linearizable => open_batch_optimistic("),
        ):
            self.check_rejected_replacements("view-cache", law, original, (mutant,))

    def test_a_placed_write_keeps_its_admission_and_its_writer(self):
        shell = "view-cache"
        self.check_rejected_replacements(
            shell, "the Multi writer admits ordinary requests and submits them to its database under cancellation",
            "cancellation.run_until_cancelled(self.0.placed.transact(request)).await",
            ("Some(self.0.placed.transact(request).await)",))
        self.check_rejected_replacements(
            shell, "the placed attachment submits the admitted ordinary request to the one writer of its database",
            "self.handle.transact(request).await",
            ("self.handle.transact_at_epoch(request, 0, Timestamp(0)).await",))

    def test_an_owner_fences_its_writes_and_flush_against_the_committed_mask_and_a_purge_claims_before_it_rewrites(self):
        shell = "owner-mask-fence"
        for law, original, mutants in (
            ("the issuer alone skips a claim only if no earlier claim named a family window",
             "let has_claim = !earlier.is_empty() || members.iter().any(|member| member.database != issuer);", ("let has_claim = members.iter().any(|member| member.database != issuer);",)),
            ("the issuer alone skips a claim only if no earlier claim named a family window",
             "let has_claim = !earlier.is_empty() || members.iter().any(|member| member.database != issuer);", ("let has_claim = !earlier.is_empty() || members.iter().all(|member| member.database != issuer);",)),
            ("the family window classifies each member's retained roots and carries forward departed members",
             "if self.retained_may_hold_units(&plan, member, units).await? {", ("if false {",)),
            ("the family window classifies each member's retained roots and carries forward departed members",
             "window.retired = earlier.iter().copied()", ("window.retired = std::iter::empty()",)),
            ("the family window classifies each member's retained roots and carries forward departed members",
             ".filter(|database| erasure_step::departed(window.holding.contains(database), window.clear.contains(database)))", ("",)),
            ("the family window classifies each member's retained roots and carries forward departed members",
             "erasure_step::can_retire(admitted, settled)", ("true", "erasure_step::can_retire(admitted, true)")),
            ("the family window classifies each member's retained roots and carries forward departed members",
             "records.disposal_admitted(member).await?", ("true", "records.disposal_admitted(issuer).await?")),
            ("the family window classifies each member's retained roots and carries forward departed members",
             "file.require_held_unit_evidence(table)?;\n                if units.is_empty() || rtdb_maintenance::unit_purge::may_hold_units",
             ("if units.is_empty() || rtdb_maintenance::unit_purge::may_hold_units",
              "file.require_held_unit_evidence(table)?;\n                if rtdb_maintenance::unit_purge::may_hold_units",
              "file.require_held_unit_evidence(table)?;\n                if units.is_empty() || false && rtdb_maintenance::unit_purge::may_hold_units")),
            ("a member owes a staged part or an unretired unheld payload carrying an erased unit",
             "window.staged = self.staged_holding(issuer, members, units).await?;", ("",)),
            ("a member owes a staged part or an unretired unheld payload carrying an erased unit",
             "if root.carries_units(&reader, &self.storage.options().memory, &closed).await? {", ("if false {",)),
            ("a member owes a staged part or an unretired unheld payload carrying an erased unit",
             "if page.iter().any(|payload| erasure_step::staging_hit(held.contains(&payload.address), payload.units.intersects(&closed))) {",
             ("if false {", "if page.iter().any(|payload| !held.contains(&payload.address)) {",
              "if page.iter().any(|payload| payload.units.intersects(&closed)) {")),
            ("lost predecessors without a current image retain every intersecting payload",
             "erasure_step::staging_hit(false, payload.units.intersects(&closed))",
             ("false", "erasure_step::staging_hit(true, payload.units.intersects(&closed))")),
            ("lost predecessors without a current image retain every intersecting payload",
             "staged.insert(*lost.as_bytes());", ("staged.insert(*issuer.as_bytes());",)),
            ("a protected payload outside the member staging root blocks settlement only on an exact unit intersection",
             "if page.iter().any(|payload| erasure_step::staging_hit(held.contains(&payload.address), payload.units.intersects(&closed))) {",
             ("if page.iter().any(|payload| !held.contains(&payload.address)) {",
              "if page.iter().any(|payload| !held.contains(&payload.address) && !payload.units.intersects(&closed)) {")),
            ("a member owes a staged part or an unretired unheld payload carrying an erased unit",
             "let held = root.protected_payloads(&reader).await?;", ("let held = records_of_every_payload;",)),
            ("a pass whose window found staging holding an erased unit leaves the erase owed and fails retryably, so its timer runs it again (SHARD-v2 R53, R37)",
             "                if !window.staged.is_empty() {\n                    *state = PassState::Blocked(entry.erase_by, crate::errors::ERASE_STAGING_HELD.name);\n                    staged_pending.push(position);\n                }\n", ("",)),
            ("a pass whose window found staging holding an erased unit leaves the erase owed and fails retryably, so its timer runs it again (SHARD-v2 R53, R37)",
             "return Err(Anomaly::from_code(crate::errors::ERASE_STAGING_HELD,", ("let _ = (crate::errors::ERASE_STAGING_HELD,",)),
            ("a staging hold intersects e's units (SHARD-v2 R53, R37): a root holds only where its ordered unit-custody index names a part under one of them",
             "let range = staging_range(&unit.0);", ("let range = staging_range(&[]);",)),
            ("a staging hold intersects e's units (SHARD-v2 R53, R37): a root holds only where its ordered unit-custody index names a part under one of them",
             "if held { return Ok(true); }", ("if !held { return Ok(true); }", "if false { return Ok(true); }")),
            ("a staging hold intersects e's units (SHARD-v2 R53, R37): a root holds only where its ordered unit-custody index names a part under one of them",
             "let Some(custody) = self.unit_custody() else { return Ok(false); };",
             ("let Some(custody) = self.unit_custody() else { return Ok(true); };",)),
            ("custody without units cannot be constructed: the set a custody record carries is non-empty by construction (SHARD-v2 R53, R37)",
             "if units.is_empty() { None } else { Some(Self(units)) }", ("Some(Self(units))",)),
            ("custody without units cannot be constructed: a custody record carries a non-optional ProtectedUnits, and the set is non-empty by construction (SHARD-v2 R53, R37)",
             "    pub units: ProtectedUnits,\n}", ("    pub units: Option<ProtectedUnits>,\n}",)),
            ("custody without units cannot be read back: a record naming none, or one of them twice, is refused (SHARD-v2 R53, R37)",
             "unit_order::canonical(&custody.units)",
             ("true", "custody.units.is_sorted_by(|before, after| before <= after)")),
            ("a staged custody page uses fresh evidence and skips only an object removed since listing",
             "walk.advance(listed.next, Some(&prefix))?;", ("walk.advance(None, Some(&prefix))?;",)),
            ("a staged custody page uses fresh evidence and skips only an object removed since listing",
             "read_object(&entry.key, rtdb_store::ObjectRead::Fresh)", ("read_object(&entry.key, rtdb_store::ObjectRead::Whole)",)),
            ("a staged custody page uses fresh evidence and skips only an object removed since listing",
             "Err(error) => return Err(error.into()),", ("Err(_) => {}",)),
            ("a staged custody page uses fresh evidence and skips only an object removed since listing",
             "Ok(Some(payloads))", ("Ok(None)",)),
            ("a protected body is stored only with its units: the page store takes them with every payload it holds the key of (SHARD-v2 R53, R37) (body)",
             "if let Some(protected) = ProtectedUnits::new(units) {", ("if !units.is_empty() {",)),
            ("a protected body is stored only with its units: the page store takes them with every payload it holds the key of (SHARD-v2 R53, R37) (port)",
             "async fn put_staged_payload(\n        &self, _page: PageDescriptor, _bytes: Bytes, _units: &rtdb_value::unit_digest::ProtectedUnits,",
             ("async fn put_staged_payload(\n        &self, _page: PageDescriptor, _bytes: Bytes,",)),
            ("a departed family member discharges only after exact disposal and regional lease expiry",
             "receipt.lease_deadline.judge(now) == DeadlineVerdict::Past", ("receipt.lease_deadline.judge(now) != DeadlineVerdict::NotYet",)),
            ("a departed family member discharges only after exact disposal and regional lease expiry",
             "records.disposal_settled(database).await? else { return Ok(None) }", ("records.disposal_settled(database).await? else { continue }",)),
            ("a departed family member discharges only after exact disposal and regional lease expiry",
             "self.clear_late_writes(*database, receipt, now).await?", ("Some(receipt.after_the_leases(*database))",)),
            ("a departed family member discharges only after exact disposal and regional lease expiry",
             "self.clear_unread_deadlines(None, unread).await? == EndedCopies::Cleared", ("true",)),
            ("a departed family member discharges only after exact disposal and regional lease expiry",
             "erasure_step::disposal_credit(*database, receipt.end, cleared)",
             ("erasure_step::disposal_credit(*database, 0, cleared)", "erasure_step::disposal_credit(*database, receipt.end, Some(true))")),
            ("a departed family member discharges only after exact disposal and regional lease expiry",
             "covered.insert(member, end);", ("",)),
            ("a retired database's settled disposal is recorded with its coverage, discharging its files in the receipt (SHARD-v2 R53)",
             "progress.write(erased.issuer, erased.position, &EraseProgress::Disposed { db: *database.as_bytes(), end: *through }).await?;", ("",)),
            ("the pass's work record names the pass that claimed (SHARD-v2 R53)",
             "if let Some(swept) = outcome.swept(pass, has_claim) {",
             ("if let Some(swept) = outcome.swept(Uuid::new_v4().into_bytes(), has_claim) {",)),
            ("a claimed pass with no work records completion only if it lost no pages (SHARD-v2 R53)",
             "self.index_sections, has_claim, !self.lost.is_empty(),",
             ("self.index_sections, true, !self.lost.is_empty(),", "self.index_sections, has_claim, false,",
              "self.sketch_pages, has_claim, !self.lost.is_empty(),")),
            ("the pass publishes landed work before the separate settlement and audit (SHARD-v2 R53)",
             ".write(issuer, position, &swept).await?;\n                marks.publish().await?;",
             (".write(issuer, position, &swept).await?;",)),
            ("a pass's work is attributed to the exact owners its own claim named (SHARD-v2 R53)",
             "if let Some(owners) = self.rewrite_claims.get(pass) {", ("if let Some(owners) = self.rewrite_claims.values().next() {",)),
            ("a claim without a work record is an unfinished rewrite (SHARD-v2 R53)",
             "self.swept_by_pass.get(*pass).is_none_or(|work| work.lost)", ("!self.swept_by_pass.contains_key(*pass)",)),
            ("the pass's work record names the pass that claimed (SHARD-v2 R53)",
             "lost: !self.lost.is_empty(),", ("lost: false,",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_the_shard_layer_never_orders_ranked_results_and_applies_a_total_s_overflow_policy_once(self):
        shell = "shard-ranked-merge"
        for law, original, mutants in (
            ("the Fuse order is descending score, then ascending table, place, row id and valid-time start (SHARD-v2 ix-stats, R34)",
             "other.rank(), other.table.as_ref(), &other.id, &other.place", ("other.rank(), None, &other.id, &other.place",)),
            ("the Fuse order is descending score, then ascending table, place, row id and valid-time start (SHARD-v2 ix-stats, R34)",
             "fused_order(other.score, owner, other_place, other_id)", ("fused_order(other.score, owner, other_id, other_place)",)),
            ("the Fuse order is descending score, then ascending table, place, row id and valid-time start (SHARD-v2 ix-stats, R34)",
             "(std::cmp::Reverse(score), table, place, id)",
             ("(std::cmp::Reverse(score), table, id, place)", "(score, table, place, id)",
              "(std::cmp::Reverse(score), place, id)")),
            ("the Fuse order is descending score, then ascending table, place, row id and valid-time start (SHARD-v2 ix-stats, R34)",
             "Self::Fused => fused_order(score.score, table, place, id)",
             ("Self::Fused => fused_order(score.score, table, id, place)",)),
            ("the Fuse order ends at the effective valid-time start (SHARD-v2 ix-stats, R34)",
             "Self::Fused => valid_from.cmp(&other.valid_from),",
             ("Self::Fused => other.valid_from.cmp(&valid_from),", "Self::Fused => Ordering::Equal,")),
            ("a ranked cursor binds both component ranks (SHARD-v2 ix-stats, R34)",
             "let sealed = |ranking| cursor.position.binding(generation, ranking);", ("let sealed = |ranking: [u8; 32]| ranking;",)),
            ("a ranked cursor binds both component ranks (SHARD-v2 ix-stats, R34)",
             "match binding::ranking(cursor.ranking, sealed(ranking),", ("match binding::ranking(sealed(ranking), sealed(ranking),",)),
            ("a ranked cursor binds both component ranks (SHARD-v2 ix-stats, R34)",
             'Ranking::Other => return Err(Anomaly::from_code(crate::errors::INVALID_PREDICATE, "The ranked cursor no longer names this query, staged overlay and ranking")),',
             ('Ranking::Other => return Err(stale("The ranked cursor no longer names this query, staged overlay and ranking")),',)),
            ("a single owner's answer is the partial finished once (SHARD-v2 ix-stats, R35)",
             "finish(partial(read, ranges, window, now, sums), overflow)",
             ("finish(partial(read, ranges, window, now, sums), Overflow::Clamp)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("a wide partial applies no overflow policy; only the final boundary does (SHARD-v2 ix-stats, R35)",
             "    ranges.iter().fold((WideSummary::zero(sums), ContributorDigest::default()), |(total, contributors), range| {",
             ("    let _ = i256::ZERO.to_i128();\n    ranges.iter().fold((WideSummary::zero(sums), ContributorDigest::default()), |(total, contributors), range| {",
              "    let _ = Overflow::Clamp;\n    ranges.iter().fold((WideSummary::zero(sums), ContributorDigest::default()), |(total, contributors), range| {")),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_adapter_erase_cannot_bypass_lifecycle_admission(self):
        self.check_rejected_replacements(
            "view-cache", "adapter erase requires the lifecycle role before calling it",
            "let answered = self.lifecycle()\n            .erase_status(", ("let answered = self.attachment()\n            .erase_status(",),
        )
        self.check_rejected_replacements(
            "view-cache", "a typed erase is submitted only through an attachment with the lifecycle role",
            "the catalog attachment.\nimpl WriteCall {",
            ("the catalog attachment.\nimpl ReadCall {",),
        )
        self.check_rejected_replacements(
            "seal-evidence", "erase records carry the writer seal type",
            "  repeated bytes erasures = 7;", ("",),
        )
        self.check_rejected_replacements(
            "seal-evidence", "erase records carry the writer seal type",
            "  // digest and Exact seal for as long as that cut is retained.\n  SealEvidence sealed = 4;",
            ("  // digest and Exact seal for as long as that cut is retained.\n",),
        )
        self.check_rejected_replacements(
            "view-cache", "only a catalog write call can obtain the required lifecycle port",
            "impl WriteCall {\n    /// The adapter's lifecycle verbs: only a catalog write call obtains them.\n    fn lifecycle",
            ("impl ReadCall {\n    /// The adapter's lifecycle verbs: only a catalog write call obtains them.\n    fn lifecycle",),
        )
        self.check_rejected_replacements(
            "view-cache", "the database crate constructs the adapter lifecycle port, and the underlying lifecycle verbs stay private",
            "pub struct AdapterLifecyclePort<'a>(&'a HostedDatabase);",
            ("pub struct AdapterLifecyclePort<'a>(pub &'a HostedDatabase);",),
        )
        self.check_rejected_replacements(
            "view-cache", "the database crate constructs the adapter lifecycle port, and the underlying lifecycle verbs stay private",
            ("\n"
             "    async fn pin_feed(\n"
             "        &self, name: String,"),
            (("\n"
              "    pub async fn pin_feed(\n"
              "        &self, name: String,"),),
        )
        self.check_rejected_replacements(
            "view-cache", "the database crate constructs the adapter lifecycle port, and the underlying lifecycle verbs stay private",
            "    async fn erase_status(\n        &self, position: u64, ordinal: u32, _cancellation",
            ("    pub async fn erase_status(\n        &self, position: u64, ordinal: u32, _cancellation",),
        )

    def test_statement_result_delivery_cannot_switch_query_cursors(self):
        grant = "let grant = self.0.delivery_grant();"
        self.check_rejected_replacements(
            "view-cache", "the statement result cursor obtains the transport grant from its query cursor",
            grant, (grant.replace("self.0", "other_cursor"),),
        )

    def test_rtdb_v1_query_cannot_open_its_view_inside_the_response_stream(self):
        self.check_rejected_replacements(
            "view-cache", "an rtdb.v1 query finishes opening its first batch before constructing the response stream",
            "let (opened, first) = self.open_first_batch(&call, request).await.map_err(|error| status::page_status(continues, error))?;",
            ("let (opened, first) = (todo!(), todo!());",),
        )
        self.check_forbidden_replacements(
            "view-cache", "an rtdb.v1 query reopens the view inside the response stream",
            "let stream: Output<proto::QueryFrame> = Box::pin(async_stream::try_stream! {\n",
            ("let stream: Output<proto::QueryFrame> = Box::pin(async_stream::try_stream! {\n            let _reopened = service.open_first_batch(&call, proto::QueryRequest::default()).await?;\n",),
        )

    def test_writable_attachment_cannot_omit_its_writer_role(self):
        accessor = "pub fn write(&self) -> WritePort<'_> { WritePort(self) }"
        self.check_rejected_replacements(
            "view-cache", "the attachment provides a concrete write port",
            accessor, ("",),
        )

    def test_replica_delivery_has_no_default(self):
        required = (
            "async fn clear_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<Cleared<()>>;"
        )
        self.check_rejected_replacements(
            "view-cache", "exact replica reads require an explicit erasure check",
            required, (required.removesuffix(";") + " { Ok(Cleared::checked((), served())) }",),
            control_id="view-cache/replica-delivery-has-no-default",
        )

    def test_replica_delivery_must_use_the_query_port(self):
        self.check_rejected_replacements(
            "view-cache", "the replica attachment forwards its erasure check to the placed database",
            "self.placed().clear_erased_since(basis, cancellation).await", ("Ok(Cleared::checked((), served()))",),
            control_id="view-cache/replica-delivery-forwards-to-query-port",
        )

    def test_mirror_rejects_ignoring_either_source_of_drift(self):
        journal = "!live.agrees_through(mirrored.committed_lsn)?"
        ledger = "!mirrored.ledgers_unchanged().await?"
        self.check_rejected_replacements(
            "view-cache", "a mirrored head takes the confirmed path if the journal cannot agree through it",
            f"if {journal} || {ledger} {{", (f"if {journal} {{", f"if {ledger} {{"),
        )

    def test_exact_mirror_rejects_stale_ledger_evidence(self):
        law = "a mirror probe projects the captured masks and keeps their exact evidence"
        for original, mutant in (
            ("ledger().exact_masking(read.mark().clone())", "ledger().exact_masking(LedgerMark::empty())"),
            ("Arc::clone(&masks.erasures)", "masks.reader.reading().unwrap().erasures().clone()"),
            ("masks.mark.clone()", "LedgerMark::empty()"),
            ("head.projected().clone()", "head.applied.clone()"),
        ):
            self.check_rejected_replacements("view-cache", law, original, (mutant,))
        self.check_rejected_replacements(
            "view-cache", "mirror admission rejects an advanced captured ledger",
            "return Ok(!marks.marked_past(&self.mark).await?);", ("return Ok(true);",),
        )
        self.check_rejected_replacements(
            "view-cache", "the mirror checks every captured ledger against its live masking mark",
            "let mut mark = self.read(db).await?;\n            if newest.is_some()",
            ("let mut mark = self.leased(db).await?;\n            if newest.is_some()",
             "let mut mark = MaskingMark { erase: *newest, entries: 0 };\n            if newest.is_some()"),
        )

    def test_replacement_isolates_inflight_reads_and_keeps_the_profile(self):
        for law, original, mutant in (
            ("one root cache cannot rebind its object store", "self.objects.set(store)", "self.objects.replace(store)"),
            ("a second store binding refuses the opener", "parent_roots.read_objects(Arc::clone(&store))?;", "let _ = parent_roots.read_objects(Arc::clone(&store));"),
            ("replacement detaches the old poll and selects the seated verifier", "seat: Some(seat), tail: Arc::default(),", "seat: Some(seat),"),
            ("a cold follower opens under its own log verifier", "replication: own_log.verifier.now().replication(),", "replication: logkeeper_contract::Replication::Standard,"),
            ("the installed writer takes its new log seat", "database.db_log = database.db_log.seated(seat);", "database.db_log = database.db_log.clone();"),
        ):
            self.check_rejected_replacements("view-cache", law, original, (mutant,))
        both = "the opener of a serving node and that of an analytical reader carry the seat profile"
        reader = (
            "keyrings, {}, cache, effects, Some(&incidents))?;\n    opened.units = seat.checking_statements(opened.units);\n"
            "    let ports = runtime.pool_ports(seat.registers, &seat.cell, seat.pool, seat.node, &domain, Arc::clone(opened.units.keys().clock()));\n"
            "    "
        )
        for law, before in (
            (both, "let opener = "),
            ("the follower carries the seat profile into the opener", reader.replace("{}", "memory")),
            (both, reader.replace("{}", "analytical_memory")),
        ):
            original = before + "DatabaseOpener::new(OpenerParts {\n        replication: seat.replication,"
            self.check_rejected_replacements(
                "view-cache", law, original, (original.replace("seat.replication", "logkeeper_contract::Replication::Standard"),),
            )

    def test_residence_rejects_sealing_outside_the_discovered_lineage(self):
        confinement = "units: self.units.clone().confined_to(rtdb_keys::names::LineageId(founder.into_bytes())),"
        self.check_rejected_replacements(
            "view-cache", "the domain opens a residence under its discovered fork family",
            confinement, (confinement.replace("founder", "db_id"),),
        )
        self.check_rejected_replacements(
            "view-cache", "the domain opens a residence under its discovered fork family",
            "let protection = options.record_keys.protection(db_id, founder);",
            ("let protection = options.record_keys.protection(db_id, db_id);",),
        )
        self.check_rejected_replacements(
            "view-cache", "the domain opens a residence under its discovered fork family",
            "WriterCore::open(options, db_log, protection)",
            ("WriterCore::open(options, db_log, unrelated_protection)",),
        )

    def test_residence_rejects_a_buffer_pool_over_another_store(self):
        pool = "let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::with_budget(Arc::clone(&store), Arc::clone(&options.buffer_budget)));"
        self.check_rejected_replacements(
            "view-cache", "the residence makes its buffer pool from its confined unit store",
            pool, (pool.replace("Arc::clone(&store)", "Arc::clone(&options.domain_objects)"),),
        )

    def test_sealed_changes_enforce_hold_floor_masking_and_exact_seals(self):
        for law, original, replacement in (
            ("sealed hold confirmation checks quarantine, disposal, retained end root, settled terminal decision, keeper-witnessed hold deadline, and frozen restorable floor",
             "if rtdb_value::lapse::lapsed(retain_until, Some(now.witnessed_lower())) {", "if rtdb_value::lapse::lapsed(retain_until, Some(WitnessedLower::from_persisted_widened(now.upper()))) {"),
            ("opening a sealed changes reader confirms the hold before opening the closing root",
             "let hold = self.confirm_sealed_hold(reader, pool, database).await?;\n        let database = database.uuid();",
             "let hold = self.confirm_sealed_hold(reader, pool, database).await.ok().unwrap();\n        let database = database.uuid();"),
            ("opening a sealed reader refreshes erase and custody ledgers afresh",
             ("database.seat.opening_root = Some(opening);\n"
              "        database.seat.register"), ("database.seat.opening_root = Some(OpeningRoot { root: opening.root, last_masking: Lsn(0) });\n"
                      "        database.seat.register")),
            ("opening a sealed reader refreshes erase and custody ledgers afresh",
             ("database.install_committed(state, observed).await?;\n"
              "        database.erasure_work().refresh_ledgers_now().await?;"), ("database.install_committed(state, observed).await?;\n"
                      "        database.erasure_work().refresh_ledgers().await?;")),
            ("cursors strictly below the pinned floor expire before reading history",
             "start, seen, floor: min_floor,",
             "start, seen, floor: 0,"),
            ("cursors strictly below the pinned floor expire before reading history",
             "Opening::Unread => return ending",
             "Opening::Unread if after > 0 => return ending"),
            ("a cursor before a retired erase expires",
             "home.floor_version().0, named);", "home.floor_version().0, None);"),
            ("a cursor before a retired erase expires",
             "let asked = |table: &TableRef| follows.follows(table);", "let asked = |_: &TableRef| false;"),
            ("each page of a feed reads the erased rows that its masks left in the ledger before it opens its window",
             "let (owner, _owner_rows) = owner.telling(storage, asked, request.start().first()).await?;", "let owner = std::borrow::Cow::Borrowed(owner);"),
            ("each page of a feed reads the erased rows that its masks left in the ledger before it opens its window",
             "head.telling(storage, |_| true, start.first()).await?;", "head.telling(storage, |_| true, u64::MAX).await?;"),
            ("a cursor before a retired erase expires",
             "floor: min_floor, named, shown", "floor: min_floor, named: None, shown"),
            ("erased puts and deletes are masked before projection and paging",
             "Told::ErasedRemoval => AdapterChange::ErasedRemoval,", "Told::ErasedRemoval => AdapterChange::Delete,"),
            ("erased puts and deletes are masked before projection and paging",
             "Told::ErasedImage => AdapterChange::ErasedImage,", "Told::ErasedImage => AdapterChange::Delete,"),
            ("erased puts and deletes are masked before projection and paging",
             "stored: stored(&event.operation), hidden,", "stored: stored(&event.operation), hidden: false,"),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "self.heads.access.confirm_sealed_hold(reader, &pool, admitted).await.map_err(sealed_error())?;",
             "let _ = (reader, &pool, admitted);"),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "&request, self.sealed.pinned_floor().position)",
             "&request, 0)"),
            ("snapshot evidence opens the exact answered cut and refuses an inherited prefix or an extended frame",
             "sealed.cut_opening(answered)", "sealed.cut_opening(at)"),
            ("snapshot evidence opens the exact answered cut and refuses an inherited prefix or an extended frame",
             "inherited_through: Some(through.0)", "inherited_through: None"),
            ("snapshot evidence opens the exact answered cut and refuses an inherited prefix or an extended frame",
             "if exact.frame.opening.header.requires_extension()", "if false"),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "beyond_terminal(request.after, request.through, terminal)",
             "beyond_terminal(request.after, None, terminal)"),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "self.confirm_reader(id, admitted, &pool, &scope).await?;",
             ""),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "opened_at(&sealed, &cut).await?.attach(&mut page);",
             "let _ = &cut;"),
            ("sealed change page validation requires an Exact seal with inline genesis for positive cuts",
             "through, page.owner_complete_through.is_some(), page.certificate.as_ref().map(|proof| proof.version),",
             "0, page.owner_complete_through.is_some(), page.certificate.as_ref().map(|proof| proof.version),"),
            ("sealed change page validation requires an Exact seal with inline genesis for positive cuts",
             "PageProof::Refuse => Err(invalid_changes_page()),", "PageProof::Refuse => Ok(()),"),
            ("sealed change page validation requires an Exact seal with inline genesis for positive cuts",
             "seal_kind(page.sealed.as_ref(), proto::SealKind::Exact)",
             "seal_kind(page.sealed.as_ref(), proto::SealKind::Covering)"),
            ("production node attaches sealed changes reader from the configured writer storage",
             "pool.clone(), own_log.clone(), databases.opener().clone(),",
             "pool.clone(), own_log.clone(), opener.clone(),"),
            ("production node attaches sealed changes reader from the configured writer storage",
             "sealed_changes_reader: Some(reader),", "sealed_changes_reader: None,"),
        ):
            self.check_rejected_replacements("sealed-changes", law, original, (replacement,))

    def test_indexed_sealed_changes_enforce_the_registry_frontier(self):
        for law, original, replacement in (
            ("read evidence retains its selected database when projected to the wire",
             "if cut.basis.database != database {", "if false {"),
            ("the wire page names its own database before seal lookup and frontier comparison",
             ".filter(|at| at.database == database.0)", ".filter(|_| true)"),
            ("both frontier bounds use database scoped order",
             "after.order(cut.basis).is_none_or(std::cmp::Ordering::is_gt)", "after.position() > cut.basis.position()"),
            ("both frontier bounds use database scoped order",
             "cut.basis.order(self.through.basis).is_none_or(std::cmp::Ordering::is_gt)", "cut.basis.position() > self.through.basis.position()"),
            ("the first changed registry cut stops before advancing the affirmative frontier",
             "changed = Some(snapshot.pin);\n            break;",
             "changed = Some(snapshot.pin);\n            through_cut = snapshot.pin.cut;\n            break;"),
            ("indexed rows are projected only through the affirmed registry prefix",
             "through: Some(window.through.basis.position()),",
             "through: Some(target),"),
            ("a registry terminal immediately follows its affirmed prefix and requires a distinct new pin and Exact seal",
             "follows(at.position, before.position)", "before.position < at.position"),
            ("a registry terminal immediately follows its affirmed prefix and requires a distinct new pin and Exact seal",
             "pin.digest == previous.digest", "false"),
            ("a registry terminal immediately follows its affirmed prefix and requires a distinct new pin and Exact seal",
             "seal_kind(terminal.sealed.as_ref(), proto::SealKind::Exact)", "Ok(())"),
            ("a replacement must follow the same database inside the requested window",
             "same_database && next && fresh && in_range && within_window(at, after, window)",
             "same_database && fresh && in_range && within_window(at, after, window)"),
            ("a replacement pin must be timed and carry a different full digest",
             "    timed && digest == 32 && !same\n}", "    timed && digest == 32\n}"),
            ("embedded indexed sealed changes share the window and project only its affirmative prefix",
             "Some(window.through.basis.position()),",
             "Some(through),"),
            ("hosted registry windows use the retained floor and restore bound before opening the registry",
             "inside: false }, Some(through), min_floor, Follows::Every(&[scope])).await?",
             "inside: false }, Some(through), 0, Follows::Every(&[scope])).await?"),
        ):
            self.check_rejected_replacements("sealed-changes", law, original, (replacement,))

    def test_another_databases_erase_is_told_whatever_its_batch_names(self):
        self.check_rejected_replacements(
            "sealed-changes", "a reader is told of another database's erase without a look at a batch's labels",
            "if line == EraseLine::Own => {", ("=> {",),
        )

    def test_an_invisible_batch_cannot_supply_a_change_cursor(self):
        law = "only a visible batch before the first stop can advance the change page"
        for original, replacement in (
            ("before_stop(stop, batch.cut.basis.position())", "before_stop(None, batch.cut.basis.position())"),
            ("group_step(writes.len(), *scope == ReaderScope::Unrestricted", "group_step(batch.writes.len(), true"),
            ("GroupStep::Omit => continue,", "GroupStep::Omit => break,"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))

    def test_no_reader_passes_an_erase_whose_rows_lie_in_the_ledger_alone(self):
        for shell, law, original, replacement in (
            ("change-feed", "a page that tells of an erase refuses masks that left its rows in the ledger", "self.order.left_erase_since(left, self.from)", "false"),
            ("change-feed", "the ordinary feed reads the erased rows that its masks left in the ledger",
             "change_step::asked((!tables.is_empty()).then(|| tables.contains(table)))", "tables.contains(table)"),
            ("change-feed", "an empty reader learns only a readable drop following a put of that table",
             "change_step::before_drop(batch.cut.basis.position(), at)", "batch.cut.basis.position() <= at"),
            ("change-feed", "an empty reader learns only a readable drop following a put of that table",
             "change_step::put_for_table(write.table == *table,", "change_step::put_for_table(true,"),
            ("authz-firing-gate", "no reaction fires for a row whose erase left its rows in the ledger",
             "let head = whole.as_deref().unwrap_or(&head);", "let head = &head;"),
            ("erased-units", "a claim over rows that the masks left in the ledger counts as changed",
             "named_after(left.issuer, left.position)) else { return true };", "named_after(left.issuer, left.position)) else { return false };"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_series_feed_does_not_pass_an_erased_sample(self):
        self.check_rejected_replacements(
            "sealed-changes", "the feed of an instant series ends at an erase of a sample the reader may hold",
            "marks.newest_within(after, request.after_event.is_some(), through)",
            ("marks.newest_within(after, false, through)",
             "Some(marks.newest()).filter(|at| (after + 1..=through).contains(at))"),
        )

    def test_a_reader_of_labels_is_not_told_why_its_feed_ended(self):
        for original, replacement in (
            ("=> request.scope == ReaderScope::Unrestricted,", "=> request.scope != ReaderScope::PublicOnly,"),
            ("scopes.iter().all(|scope| **scope", "scopes.iter().any(|scope| **scope"),
            ("AdapterChanges::Expired { end, time: None, restores", "AdapterChanges::Expired { end, time: Some(time(end.at()).await?), restores"),
        ):
            self.check_rejected_replacements(
                "sealed-changes", "only a reader of every row is told why its feed ended, and a reader of labels gets what the cursor and the head say",
                original, (replacement,),
            )

    def test_a_feed_opened_empty_passes_no_later_erase(self):
        for original, replacement in (
            ("holds_nothing_of(self.after, self.after_event.is_some(), self.holds_nothing_at, at)", "holds_nothing_of(self.after, self.after_event.is_some(), self.holds_nothing_at, 0)"),
            ("matches!(self, Follows::Rows(request) if request.holds_nothing_at.is_some_and(|opened| at <= opened))",
             "matches!(self, Follows::Rows(request) if request.holds_nothing_at.is_some())"),
            ("Follows::Rows(request) => request.holds_nothing_at, Follows::Every(_) => None", "_ => None"),
        ):
            self.check_rejected_replacements(
                "sealed-changes", "a feed opened empty passes the erases up to its opening head alone, and reads no older head",
                original, (replacement,),
            )

    def test_no_marker_passes_a_restore_whose_erases_were_not_judged(self):
        for original, replacement in (
            ("past_restore(owner, home.fold(), storage, start, mark, follows, cells).await?",
             "PastRestore::inside(u64::MAX, mark.position, mark.at)"),
            ("let starts_empty = start.is_empty();", "let starts_empty = start.after == 0;"),
            ("(cap + 1..=mark.at).contains(at)", "*at > mark.at"),
            ("Ok(IntervalErases::whole(cap, mark.at, erases))",
             "Ok(IntervalErases::whole(cap, mark.at, Vec::new()))"),
            ("marks.newest_within(cap, false, mark.at)", "Some(marks.newest()).filter(|at| (cap + 1..=mark.at).contains(at))"),
        ):
            self.check_rejected_replacements(
                "sealed-changes", "a restore's marker is given only where the erases of its interval were judged",
                original, (replacement,),
            )

    def test_every_feed_refuses_a_cursor_by_the_one_contracted_rule(self):
        for original, replacement in (
            ("if cursor_is_expired(home, storage, start, seen, min_floor, after_time, floor_time).await? {",
             "if after != 0 && after_time < floor_time {"),
            ("home, owner, cells, storage, request.start(), request.through, complete, min_floor, Follows::Rows(request), &time,",
             "home, owner, cells, storage, request.start(), request.through, complete, 0, Follows::Rows(request), &time,"),
            ("open_window(head, head, None, storage, start, through, current.basis.position(), min_floor, follows, &time)",
             "open_window(head, head, None, storage, start, through, current.basis.position(), 0, follows, &time)"),
            ("rtdb_typed::changes::expired(start.after, min_floor, after_time.0, floor_time.0, dropped)",
             "dropped"),
            ("if !home.state().holds_full_history() { return Ok(shows(start, seen, seen)); }",
             ""),
            ("if storage.recorded_time(home, below).await?.is_none() { return Ok(false); }",
             "if below == 0 { return Ok(false); }"),
            ("floor_time.following_or_last()", "floor_time"),
            ("last_passed(later, home.cut().basis.position())", "home.cut().basis.position()"),
        ):
            self.check_rejected_replacements(
                "sealed-changes",
                "every feed refuses a cursor by the one contracted rule, which asks whether the time floor passed a version",
                original, (replacement,),
            )

    def test_terminal_seals_require_a_parked_head_with_merged_history(self):
        for law, original, mutants in (
            ("a terminal seal certifies merged home history at the parked version it seals",
             "self.seats.require_parked_home_history(db, expected_version).await?;",
             ("let _ = expected_version;", "self.seats.require_parked_home_history(db, expected_version + 1).await?;")),
            ("terminal certification checks the exact Cold head and refuses any outside history",
             "terminal_step::parked_revision(matches!(&head.value, Head::Cold(_)), head.version.0, version)",
             ("terminal_step::parked_revision(true, head.version.0, version)",
              "terminal_step::parked_revision(matches!(&head.value, Head::Cold(_)), version, version)")),
            ("terminal certification checks the exact Cold head and refuses any outside history",
             "if !folded.holds_full_history {",
             ("if false {",)),
            ("terminal certification checks the exact Cold head and refuses any outside history",
             "folded.holds_full_history",
             ("true",)),
        ):
            self.check_rejected_replacements("sealed-changes", law, original, mutants)

    def test_placed_indexed_sealed_changes_certify_home_history(self):
        self.check_rejected_replacements(
            "sealed-changes", "Indexed sealed changes check that Home holds the complete history",
            "    certify_home_history(head)?;\n    let (head, _rows)", ("    let (head, _rows)",),
        )
        self.check_rejected_replacements(
            "sealed-changes", "every registry cut of a sealed window is read from home's sections after home's history is certified",
            "    super::adapter_changes::certify_home_history(head)?;\n", ("",),
        )
        self.check_rejected_replacements(
            "sealed-changes", "an aligned head holds the full history without a retired admission",
            "!self.meta.placed()", ("true",),
        )

    def test_sorted_run_stops_only_when_the_bound_cutoff_says_its_prefix_precedes_the_bound(self):
        decision = "Ok(bound_cutoff::precedes(direction.descending, order, row_iid, bound_iid))"
        self.check_rejected_replacements(
            "sort-cutoff", "a sorted run stops only when the bound cutoff says its prefix precedes the bound",
            decision, (
                "Ok(bound.precedes(&key, Iid::MIN))",
                "Ok(order == rtdb_value::truth::Order::Less || row_iid.is_some())",
                "Ok(true)",
            ),
        )
        self.check_forbidden_replacements(
            "sort-cutoff", "a cutoff decision outside the bound cutoff",
            decision, (
                "Ok(bound.precedes(&key, Iid::from_slice(&[0; 16])?))",
                "Ok(direction.compare_key(&key, bound.key()).is_le())",
            ),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "the run consults its cutoff row only when the bound cutoff admits it",
            "if !bound_cutoff::consults(", ("if false && !bound_cutoff::consults(", "if !consults("),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "only an _iid tail the bound cutoff accepts breaks key ties",
            "if !bound_cutoff::iid_tie(direction.descending, tie.descending, is_iid) {",
            ("if !is_iid {", "if !bound_cutoff::iid_tie(direction.descending, direction.descending, is_iid) {"),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "a sorted run stops early only when its prefix precedes the remaining bound",
            "&& candidates.prefix_precedes(&self.plan, &self.key_columns, self.shape, limit, &bound)?",
            ("&& !candidates.positions.is_empty()", "&& (limit > 0 || candidates.prefix_precedes(&self.plan, &self.key_columns, self.shape, limit, &bound)?)"),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "ordered text bounds use the admitted scorer and the signed posting's frequency and length",
            "total: rank.term_score(offset, frequency, length),",
            ("total: rank.term_score(offset, 1, length),", "total: rank.term_score(offset, frequency, 1),"),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "ordered text bounds use the admitted scorer and the signed posting's frequency and length",
            "partition.text_scorer.filter(|scorer| !scorer.query().has_patterns())",
            ("partition.text_scorer",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "each version reuses its score and each term contributes once",
            "posting_of(self.last_term, self.frequency, self.length, offset, frequency, length)", ("Posting::New",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "each version reuses its score and each term contributes once",
            "scores.get(&document.version)", ("scores.remove(&document.version)",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "posting lengths use the scalar length grid",
            "stored_length(u32::from_be_bytes(*length) as usize)", ("u32::from_be_bytes(*length)",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "the stored length uses the full grid and untruncated token count",
            "super::counts::floor_length(&LENGTHS, tokens)",
            ("super::counts::floor_length(&LENGTHS[1..], tokens)", "super::counts::floor_length(&LENGTHS, tokens as u32 as usize)"),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "the scalar folds the same term contributions in query order",
            "self.term_score(term, frequency, length)", ("self.term_score(term, 1, length)",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "the scalar folds the same term contributions in query order",
            "score_terms(frequencies, self.idfs.len(), length, 0.0,",
            ("score_terms(frequencies, 1, length, 0.0,", "score_terms(frequencies, self.idfs.len(), 0, 0.0,"),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "the scalar folds the same term contributions in query order",
            "total + self.term_score(term, frequency, length)", ("self.term_score(term, frequency, length)",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "the full heap uses its worst surviving occurrence",
            "let cutoff = self.heap.first()?;", ("let cutoff = self.heap.last()?;",),
        )

        self.check_rejected_replacements(
            "sort-cutoff", "a position projection cannot certify a source IID",
            "primary_only(bound.key, bound.iid, bound.direction)", ("(bound.key, bound.iid, bound.direction)",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "a position projection cannot certify a source IID",
            "bound_source(order, input)?.remaining()?", ("input.remaining()?",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "queued residuals withhold the input bound",
            "if self.pending.is_empty() { self.input.remaining() } else { None }",
            ("self.input.remaining()",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "expression projection also drops the IID",
            "crate::cursors::projected_bound(self.input.as_ref(), self.order)",
            ("self.input.remaining()",),
        )

    def test_unavailable_pages_keep_the_store_refusal_and_decoder_context(self):
        for law, original, mutant in (
            ("only shared decoder codes are relabeled and their context survives",
             "is(rtdb_columnar::errors::RTDB_INVALID_ARROW)", "is(READ_FAILED)"),
            ("only shared decoder codes are relabeled and their context survives",
             "damage.context.extend(context);", ""),
            ("the typed refusal and the original EOF bit reach the read decision",
             "error.downcast::<Anomaly>(), ended_early", "Err(error), ended_early"),
            ("the typed refusal and the original EOF bit reach the read decision",
             "error.kind() == std::io::ErrorKind::UnexpectedEof", "true"),
        ):
            self.check_rejected_replacements("page-exclusion", law, original, (mutant,))

    def test_a_page_is_skipped_only_when_no_row_can_satisfy_the_predicate(self):
        for law, original, mutants in (
            ("an absent kind excludes and an unknown bound does not", "overlaps(match self", ("!overlaps(match self",)),
            ("an absent kind excludes and an unknown bound does not", "Self::Unbounded => Held::Unbounded,", ("Self::Unbounded => Held::Absent,",)),
            ("only a proven separation excludes", "Limit::Included(high.partial_cmp(&least))",
             ("Limit::Excluded(high.partial_cmp(&least))", "Limit::Included(low.partial_cmp(&least))")),
            ("only a proven separation excludes", "Limit::Included(low.partial_cmp(&greatest))",
             ("Limit::Included(high.partial_cmp(&greatest))", "Limit::Excluded(low.partial_cmp(&greatest))")),
            ("only a proven separation excludes", "Held::Within(upper, lower)", ("Held::Within(lower, upper)",)),
            ("what a page says of a kind is the verified rule over the facts of its summary",
             "self.any_kind(|_| true),", ("true,",)),
            ("redaction presence comes from the actual operation tags", "op.type_ids().contains(&id)", ("true",)),
            ("the system clock records redaction only after its times are enclosed", "marks_redaction(role, has_redacted)",
             ("marks_redaction(role, true)", "marks_redaction(role, false)")),
            ("the system clock records redaction only after its times are enclosed", "summary_index(column, base)",
             ("summary_index(column, 0)",)),
            ("the system clock records redaction only after its times are enclosed", "if !summary.encloses(times.values())",
             ("if !summary.encloses(&[])",)),
            ("the system clock records redaction only after its times are enclosed", "Err(_) if optional_summary(role) => {}",
             ("Err(_) => {}",)),
            ("the root IID and requested columns receive their Bloom",
             'statistics_step::needs_bloom(blooms.all, root, field.name() == "_iid")',
             ('statistics_step::needs_bloom(blooms.all, true, field.name() == "_iid")',)),
            ("the stored layout and parent validity select the presence reader",
             "statistics_step::count_by(field.data_type() == array.data_type(), reader.uses_parent_validity(), ends)",
             ("statistics_step::count_by(true, reader.uses_parent_validity(), ends)",
              "statistics_step::count_by(field.data_type() == array.data_type(), true, ends)")),
            ("only selected runs of present values count", "statistics_step::add_present(count, selected)",
             ("statistics_step::add_present(count, 1)",)),
            ("the run summary uses the same selection as the count", "statistics_step::selected_run(mask.count_in(span))",
             ("statistics_step::selected_run(span.len())",)),
            ("every byte cell of a page reaches its bounds", "byte_cell(&cells, row)?.map(Some).ok_or_else(|| invalid(\"Metadata array and field disagree\"))",
             ("byte_cell(&cells, row)",)),
            ("every number of a page reaches its bounds", "crate::page_bounds::number_bounds(*bounds, span.start, span.end, cell)?",
             ("crate::page_bounds::number_bounds(None, span.start, span.end, cell)?",)),
            ("the ends of a page's numbers are recorded as the proved step gives them", "Flavour::Bounds(least, most));",
             ("Flavour::Bounds(least.filter(|end| end.is_finite()), most.filter(|end| end.is_finite())));",)),
            ("an ordering keeps a page that holds another kind", "(root, *ordering && holds_beside(flavour))", ("(root, false)",)),
            ("a page is skipped for a predicate by the verified rule", "may_match(self, |test| test.seen(columns), |test, column| test.meets(column))", ("Ok(true)",)),
            ("a placed date-time is compared beyond every zone offset", "if placed { rounding + ZONE_SLACK } else { rounding }",
             ("rounding", "if placed { ZONE_SLACK } else { 0.0 }")),
            ("bytes of two kinds have no stored order", "is_byte_backed(leg) && !same_byte_kind(leg, &value)", ("false",)),
            ("a spelling of a URI excludes nothing", "Value::Uri(_) => Self::Always,", ("",)),
            ("unsummarized pages always survive join pruning", "summarized_fields(columns.is_empty(), schema)",
             ("summarized_fields(false, schema)",)),
            ("resolved system columns bypass stored join statistics", "SystemColumn::from_name(&field.name).is_some_and",
             ("SystemColumn::from_name(\"payload\").is_some_and",)),
            ("a join key filter excludes only pages its Bloom covers", 'column.holds_only("bytes"), column.bloom()',
             ("true, column.bloom()", "!rtdb_columnar::may_have_date64(&field.data_type), column.bloom()")),
            ("a join key filter excludes only pages its Bloom covers", "page_eligible(bloom.seed == seed, resolve)",
             ("page_eligible(true, resolve)", "page_eligible(bloom.seed == seed, false)")),
            ("a join key filter excludes only pages its Bloom covers", "PageProbe::Unconstrained => continue,",
             ("PageProbe::Unconstrained => return Ok(false),",)),
            ("a bound of another family narrows nothing", "atom.family() == Some(*family) && ", ("",)),
            ("a join on a URI builds no Bloom filter", "holds_uri(&expression.data_type()), holds_uri(&field.data_type),",
             ("false, false,", 'holds_uri(&expression.data_type()), field.name == "_id",')),
            ("a join on a URI builds no Bloom filter", "blooms, iids.is_some(), rows,",
             ("context.stats_seed(context.default_database()), iids.is_some(), rows,",)),
            ("a range holds exactly the leading values that answer", "compared_range(&place, *op, atom.borrowed().scalar())", ("prefix_range(place.clone())",)),
            ("a range holds exactly the leading values that answer", ".reduce(intersection)", (".next()",)),
            ("SQL atoms use the shared writer and advance only past a decoded field",
             "(atom::read_wide(field), rest)", ("(atom::read_wide(field), key)",)),
            ("SQL atoms use the shared writer and advance only past a decoded field",
             "atom::read_shared(field, float_order).ok_or_else(malformed)?", ("atom::read_shared(field, float_order).unwrap_or(Scalar::Null)",)),
            ("each scalar leg agrees with the family so far", "step::agrees(family, next)", ("step::agrees(None, next)",)),
            ("each scalar leg agrees with the family so far", "LogicalType::Null => continue,", ("LogicalType::Null => return None,",)),
            ("timestamp keys check both the stored unit and the zone", "declared::instant(*unit, timezone.is_some())",
             ("declared::instant(*unit, true)", "declared::instant(TimeUnit::Microsecond, timezone.is_some())")),
            ("an unsigned value is keyed at the width SQL reads", "Self::Integer((*value as i64).into())", ("Self::Integer(i128::from(*value))",)),
            ("a named id reaches every id SQL finds equal to it", "Some(ids.into_iter().flat_map(|id| equal_ids(id, &column.data_type)).collect())", ("Some(ids)",)),
            ("both zeros and every spelling of a URI share a join hash", "Word::Number(bits) => number(NumberWord::double(bits)),", ("Word::Number(_) => 0,",)),
            ("a key hash reads the double nearest to a number, a double as itself", "OrderKey::Int(value) => *value as f64,", ("OrderKey::Int(value) => *value as i64 as f64,",)),
            ("a table hashes the keys that it keeps and those that it is asked for by its one key hash", "let hash = key.hash(self.hashing)?;",
             ("let hash = key.hash(KeyHash::join(context.timezone()))?;",)),
            ("both sides of a join hash by its one key hash", "&self.probe_keys, self.shape[1], self.hash, bytes_written)",
             ("&self.probe_keys, self.shape[1], KeyHash::group(context.timezone()), bytes_written)",)),
            ("both zeros and every spelling of a URI share a join hash", "fnv(uri.form())", ("fnv(text)",)),
            ("both zeros and every spelling of a URI share a join hash", "rtdb_columnar::xxhash32(bytes, 0)",
             ("rtdb_columnar::xxhash32(bytes, 1)",)),
            ("a date-time hashes as the instant the session zone places it at", "self.placed(|zone| OrderKey::from_value(value, zone)),",
             ("rtdb_columnar::hash_value(value, 0)? as u32,",)),
            ("a date-time hashes the normal form that decides its equality", "map_or(TEMPORAL_HASH, |key| self.key(&key))", ("map_or(TEMPORAL_HASH, |_| TEMPORAL_HASH)",)),
            ("a cell and a value hash by the word of the key that equality reads", "match key.word(nearest) {", ("match key.raw_word() {",)),
            ("a cell and a value hash by the word of the key that equality reads", "Word::Absent | Word::Members => 0,",
             ("Word::Absent | Word::Members => 17,",)),
            ("a cell and a value hash by the word of the key that equality reads", "equality_step::truth_hash(truth)",
             ("equality_step::truth_hash(!truth)",)),
            ("a cell and a value hash by the word of the key that equality reads",
             "equality_step::skipped_hash(fold_member(integer(equality_step::signed_count(seconds)), nanos))",
             ("fold_member(integer(equality_step::signed_count(seconds)), nanos)",)),
            ("a cell and a value hash by the word of the key that equality reads", "integer(equality_step::signed_count(count))",
             ("integer(0)",)),
            ("a cell and a value hash by the word of the key that equality reads", "fold_member(integer(first), integer(second))",
             ("fold_member(integer(second), integer(first))",)),
            ("a cell and a value hash by the word of the key that equality reads",
             "interval_hash(integer(first.into()), integer(second.into()), integer(third))",
             ("interval_hash(integer(first.into()), integer(first.into()), integer(third))",)),
            ("a group hashes a date-time as a join does", "Self { purpose: KeyPurpose::Group, ..Self::join(timezone) }", ("Self { purpose: KeyPurpose::Group, zone: None }",)),
            ("a set, map or struct hashes its members in any order", "list(node, 0, equality_step::member_count(node.holds()))",
             ("list(node, 1, equality_step::member_count(node.holds()))",)),
            ("a set, map or struct hashes its members in any order", "self.level(&parent.child(*at)?)",
             ("self.level(&parent.child(0)?)",)),
            ("a set, map or struct hashes its members in any order", "equality_step::pair_at(at, *key, *value)",
             ("equality_step::pair_at(at, *value, *key)",)),
            ("a set, map or struct hashes its members in any order", "equality_step::pair_at(at, Keyed::Name(name),",
             ("equality_step::pair_at(0, Keyed::Name(name),",)),
            ("a set, map or struct hashes its members in any order", "Keyed::Entry(..) | Keyed::Field(..) => Gather::Fold,",
             ("Keyed::Entry(..) | Keyed::Field(..) => Gather::Sum,",)),
            ("a set, map or struct hashes its members in any order", "add_member(sum, combine_equality_hash(0, member))",
             ("combine_equality_hash(sum, member)",)),
            ("a set, map or struct hashes its members in any order", "Value::Struct(_) => Gather::Sum,", ("Value::Struct(_) => Gather::Fold,",)),
            ("every NaN shares a key hash", "Value::Decimal(value) => number(NumberWord::double(rtdb_columnar::decimal_double(value)?.to_bits())),", ("",)),
            ("DISTINCT, set operations and groups key by the group hash", "Self::with_hash(context, KeyHash::group(context.timezone()), true)",
             ("Self::with_hash(context, KeyHash::join(context.timezone()), true)",)),
            ("DISTINCT, set operations and groups key by the group hash", "Self::with_hash(context, KeyHash::group(context.timezone()), false)",
             ("Self::with_hash(context, KeyHash::join(context.timezone()), false)",)),
            ("an index compares by the equality its hash follows", "self.equal_at(&right, index, hashing.equality(), context, None)?",
             ("self.equal_at(&right, index, NullEquality::Unknown, context, None)?",)),
            ("a group keeps a zoned timestamp apart from a local one", "if nulls == NullEquality::Grouped && left.zoned != right.zoned => Some(Some(false)),",
             ("if nulls == NullEquality::Grouped => Some(Some(false)),", "if left.zoned != right.zoned => Some(Some(false)),")),
            ("only grouped equality groups absent decoded keys", "NullEquality::Grouped => true,", ("NullEquality::Grouped => false,",)),
            ("a decoded key compares by the one group relation", "if purpose::groups_absent(equality) {", ("if true {",)),
            ("a decoded key compares by the one group relation", "return rtdb_lang::same_group_in_timezone(left, right, self.timezone()).map(Some);", ("",)),
            ("SQL equality treats only NULL apart", "node::equal(left, right, nulls, |left, right| left.place(right).into())",
             ("node::equal(left, right, nulls, |left, right| if left.is_nan() { truth::Order::Less } else { left.place(right).into() })",)),
            ("a group is SQL equality among values of one kind", "self.not_distinct(other) && self.same_kind(other)",
             ("self.not_distinct(other)", "self.sql_eq(other) == Some(true) && self.same_kind(other)")),
            ("a group is SQL equality among values of one kind", "self.equality(other, truth::NullEquality::Grouped) == Some(true)",
             ("self.equality(other, truth::NullEquality::Unknown) == Some(true)",)),
            ("a list or struct compares its members by the null rule of the whole", "node::equal(left, right, nulls,",
             ("node::equal(left, right, truth::NullEquality::Unknown,",)),
            ("a group is SQL equality among values of one kind",
             "matching::of_one_kind(&KeyNode::Key(self), &KeyNode::Key(other), nodes_tie, node::kinds)",
             ("matching::of_one_kind(&KeyNode::Key(self), &KeyNode::Key(other), |_, _| true, node::kinds)",)),
            ("two members of a set tie where they stand at one place", "matches!(order, truth::Order::Equal)",
             ("{ let _ = order; true }", "!matches!(order, truth::Order::Greater)")),
            ("a vector filter compares floats as SQL equality does", "double_admitted(admits, cell.to_bits(), literal)",
             ("cell.to_bits() == literal", "double_admitted(admits, literal, cell.to_bits())")),
            ("a vector filter compares floats as SQL equality does", "double_admitted(admits, left.to_bits(), right.to_bits())",
             ("left == right",)),
            ("a vector IN list matches floats as SQL equality does", "float_bits::numeric(value.to_bits())", ("value.to_bits()",)),
            ("a direct reader hashes a date-time as its value does", "Self::Date(days) => hashing.placed(|zone| OrderKey::from_day(days, zone)),",
             ("Self::Date(days) => hashing.scalar(ScalarKey::Signed(days * 86_400)),",)),
            ("two dates or two local timestamps are equal as stored", "=> Some(Some(left == right)),", ("=> (left == right).then_some(Some(true)),",)),
            ("two dates or two local timestamps are equal as stored", "Some(Some(left.value == right.value)),",
             ("(left.zoned || left.value == right.value).then_some(Some(left.value == right.value)),",)),
            ("a list equals a fixed-size list of the same elements", "(ListNode::Cell(..), _) | (_, ListNode::Cell(..)) => Some(Some(false)),\n        (ListNode::List(..), ListNode::List(..)) => None,",
             ("(ListNode::Cell(..), _) | (_, ListNode::Cell(..)) => Some(Some(false)),\n        (ListNode::List(..), ListNode::List(..)) => Some(Some(false)),",)),
            ("two float lists compare only their elements", "Some(lists_equal(&ListReader::Floats(left), &ListReader::Floats(right), nulls)),",
             ("(left.width == right.width).then(|| lists_equal(&ListReader::Floats(left), &ListReader::Floats(right), nulls)),",)),
            ("a list equals a fixed-size list of the same elements", "list_node::list(self, rows.start, rows.end)",
             ("list_node::list(self, 0, rows.end)", "list_node::list(self, rows.start, rows.start)")),
            ("a list equals a fixed-size list of the same elements", "element(reader.read_cell(*row))",
             ("element(reader.read_cell(0))",)),
            ("a float list compares elements as SQL equality does", "list.children.read(row)", ("list.children.read(0)",)),
            ("a float list compares elements as SQL equality does", "vector.float_component(row).map_or(ScalarKey::Null, ScalarKey::Float)",
             ("vector.float_component(0).map_or(ScalarKey::Null, ScalarKey::Float)",
              "vector.float_component(row).map_or(ScalarKey::Float(0.0), ScalarKey::Float)")),
            ("a float list compares elements as SQL equality does", "(a.read_cell(*i), b.read_cell(*j))",
             ("(a.read_cell(*i), a.read_cell(*j))", "(a.read_cell(*i), b.read_cell(*i))")),
            ("a float list compares elements as SQL equality does", "None => left.equal(right),", ("None => Some(left == right),",)),
            ("SQL equality of lists ignores the list type and refuses a set",
             "if let (Value::List(left) | Value::FixedSizeList(left), Value::List(right) | Value::FixedSizeList(right)) = (left, right) {",
             ("if let (Some(left), Some(right)) = (left.list_view(), right.list_view()) {",)),
            ("two dates or local timestamps order by their stored readings", "instants(a.reading(), b.reading())", ("instants(a.instant(), b.instant())",)),
            ("two dates or local timestamps order by their stored readings", "(OrderKey::Day(day), OrderKey::Local(local)) => day_instant(*day, local.reading()),",
             ("(OrderKey::Day(day), OrderKey::Local(local)) => day_instant(*day, local.instant()),",)),
            ("only a zoned timestamp meets a local one at an instant", "(OrderKey::Local(local), OrderKey::Instant(instant)) => local.cmp_instant(*instant),",
             ("(OrderKey::Local(local), OrderKey::Instant(instant)) => instants(local.reading(), *instant),",)),
            ("a predicate and the total order ask the settled order first", "Ok(first(left, right)?.map(truth::Order::from))", ("Ok(None)",)),
            ("a membership index keys by the join hash", "Self::with_hash(context, KeyHash::join(context.timezone()), false)",
             ("Self::with_hash(context, KeyHash::group(context.timezone()), false)",)),
            ("every join keys its table by the join hash", "let hash = KeyHash::join(work.timezone());", ('let hash = KeyHash::join("UTC");',)),
            ("a join comparison of numbers is the exact one", "TotalF64::new(left).cmp(&TotalF64::new(right)).into(),", ("left.total_cmp(&right).into(),",)),
            ("the greatest instant leaves an expiry range open", "Compare::Le => (None, next(at)),", ("Compare::Le => (None, Some(at.saturating_add(1))),",)),
            ("the greatest instant leaves an expiry range open", "Compare::Eq => (Some(at), next(at)),", ("Compare::Eq => (Some(at), Some(at.saturating_add(1))),",)),
            ("no selection starts where an index marks an open end", "if !def.instant_series() && self.valid.section_window().width() == 0 {", ("if false {",)),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("page-exclusion", law, original, mutants)

    def test_a_coercion_refused_at_one_door_is_refused_at_all(self):
        for law, original, mutant in (
            ("a cell of a client's batch is refused by the one judge", "match entering_cell(cell).and_then(judged) {",
             "match entering_cell(cell).and_then(judged).filter(|_| false) {"),
            ("an Arrow batch is asked about its local times too", "ColumnKind::of(data_type).is_some_and(is_judged)",
             "ColumnKind::of(data_type).and_then(signed_kind).is_some()"),
            ("a client's parameter is refused by the one judge", "match first_refused(parameter) {",
             "match first_refused(parameter).filter(|_| false) {"),
            ("a door gives the code of the refusal", "Anomaly::from_code(self.why.code(), match self.entering {",
             "Anomaly::from_code(crate::errors::UNSIGNED_RANGE, match self.entering {"),
            ("a computed local time is judged where it is made", "if timezone.is_none() && let Some(refused) = refusal(Entering::LocalTime { ticks: value, unit }) { return Err(refused.into()); }",
             "if false { return Err(crate::coercion::Refusal::OutsideCalendar.into()); }"),
            ("a timestamp is made after its judge", "judge_local(value, unit, timezone.as_deref())?;\n        Ok(Self::Timestamp { value, unit, timezone })",
             "Ok(Self::Timestamp { value, unit, timezone })"),
            ("a timestamp is received after its judge", "judge_local(value, unit, timezone.as_deref()).map_err(serde::de::Error::custom)?;",
             ""),
            ("another crate cannot build a timestamp by hand", "#[non_exhaustive]\n    #[serde(deserialize_with = \"timestamp_fields\")]\n    Timestamp {",
             "Timestamp {"),
            ("the local times of a list are judged", "judge_local_times(array.as_ref())?;",
             ""),
            ("a cell is judged where it is read", "Value::timestamp(value, *unit, timezone.clone())",
             "Ok(Value::instant(value, *unit, timezone.clone().unwrap_or_default()))"),
            ("a cast of a column narrows by the one judge", "narrowed(v.into(), $width).map(|v| v as $native).map_err(Anomaly::from)",
             "<$native>::try_from(v).map_err(|_| cast_err(\"Cannot cast value to integer\"))"),
            ("a cast to a timestamp makes it at the judged door", "Value::timestamp(ticks, unit, target_tz.map(ToOwned::to_owned))",
             "Ok(Value::Timestamp { value: ticks, unit, timezone: target_tz.map(ToOwned::to_owned) })"),
            ("a shifted timestamp is made at the judged door", "Value::timestamp(ticks.ok_or_else(overflow)?, output, timezone)",
             "Ok(Value::Timestamp { value: ticks.ok_or_else(overflow)?, unit: output, timezone })"),
            ("an element of a series is made at the judged door", "Value::timestamp(value, *unit, timezone.clone())?",
             "Value::Timestamp { value, unit: *unit, timezone: timezone.clone() }"),
            ("a cast of a value narrows by the one judge", "narrowed(value, Width::W64)?",
             "value as i64"),
            ("an overflow of a number has one code", "fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::OVERFLOW_ERROR,",
             "fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::NUMBER_FORMAT,"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("one-refusal", law, original, (mutant,))

    def test_a_sum_is_judged_at_its_total(self):
        for law, original, mutant in (
            ("a decimal is added to the exact sum", "state.add_decimal(rtdb_lang::decimal_term(decimal_value(value)?, *scale)?)",
             "state.add_decimal(rtdb_lang::decimal_term(decimal_value(value)?, 0)?)"),
            ("no partial sum is judged", "sum.add(coefficient);\n        self.accumulator = ScalarState::DecimalSum(sum);",
             "sum.add(coefficient);\n        sum.integer().ok_or_else(overflow)?;\n        self.accumulator = ScalarState::DecimalSum(sum);"),
            ("no partial sum of durations is judged", "sum.add_integer(value);\n        self.accumulator = ScalarState::Duration(sum, output);",
             "sum.add_integer(value);\n        sum.integer().ok_or_else(overflow)?;\n        self.accumulator = ScalarState::Duration(sum, output);"),
            ("the total is judged at the end", "rtdb_lang::decimal_total(sum.narrowed().ok_or_else(overflow)?, precision, scale, bit_width)?",
             "rtdb_lang::decimal_total(sum.narrowed().unwrap_or_default(), precision, scale, bit_width)?"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("judged-totals", law, original, (mutant,))

    def test_an_interval_and_its_text_are_cut_by_one_function(self):
        for law, original, mutant in (
            ("the text of an interval goes where the interval goes", "normalize(read, qualifier)?", "read"),
            ("the text of an interval goes where the interval goes", "qualifier.validate_source(&source)?;", ""),
            ("the text of an interval goes where the interval goes", "qualifier.result_unit(&source)", "IntervalResultUnit::MonthDayNano"),
            ("the text of an interval goes where the interval goes", "interval_parts(value)", "Some((0, 0, 0))"),
            ("an interval is cut toward zero", "duration_nanos(unit.nanos(*value), micros)", "duration_nanos(unit.nanos(*value), false)"),
            ("an interval is cut toward zero", "matches!(target, IntervalResultUnit::MonthDayMicro)", "false"),
            ("the text of an interval goes where the interval goes", "interval_text(qualifier.start, qualifier.end)",
             "interval_text(qualifier.start, None)"),
            ("the text of an interval goes where the interval goes", "IntervalText::Whole(field) => whole_text(text, field)?",
             "IntervalText::Whole(_) => seconds_text(text)?"),
            ("wide integers reach the interval unit before narrowing", "integer_interval(value, qualifier.start)",
             "integer_interval(value as i64 as i128, qualifier.start)"),
            ("full days are carried by the one function", "carried(parts.days, parts.nanos, tick).ok_or_else(overflow)?",
             "(parts.days, parts.nanos)"),
            ("an interval is cut toward zero", "cut_tick(parts.nanos, tick, Cut::TowardZero)",
             "cut_tick(parts.nanos, tick, Cut::Before)"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("interval-cut", law, original, (mutant,))

    def test_embedded_submit_dispatches_authenticated_census_premises(self):
        law = "the embedded Submit judge recognizes the authenticated place census premise (R77)"
        for original in (
            "witness.check_context(self.db.id, self.db.state.incarnation, self.scope).map_err(|_| WitnessError::Invalid)?;",
            "return self.judge_place_census(&witness, premise).map_err(|_| WitnessError::Invalid);",
            "return self.judge_place_census_range(&witness, premise).map_err(|_| WitnessError::Invalid);",
        ):
            self.check_rejected_replacements("place-census", law, original, ("return Ok(None);",))

    def test_held_answer_lifetime_and_authentication(self):
        self.check_rejected_replacements(
            "view-cache", "the cell captures the buffer pool of the same residence as the writer",
            "let buffers = writes.buffers();", ("let buffers = another_residence();",),
        )
        for law, original, mutants in (
            ("reservation precedes fence validation and the only fill uses its tag",
             "let fence = end.map_err(ended_read)?;", ("let fence = admission.fence;",)),
            ("reservation precedes fence validation and the only fill uses its tag",
             "Wanted { admitted: admission.fence, minimum, total: handles.len() }", ("Wanted { admitted: admission.fence, minimum, total: 0 }",)),
            ("reservation precedes fence validation and the only fill uses its tag",
             "return Ok(reserve_run::Told::Fence(self.fence(admission.database).await?)),",
             ("return Ok(reserve_run::Told::Fence(admission.fence)),",)),
            ("reservation precedes fence validation and the only fill uses its tag",
             "Ok(ReplaceOutcome::Conflict) => hold_run::Told::Changed,", ("Ok(ReplaceOutcome::Conflict) => hold_run::Told::Filled,",)),
            ("reservation precedes fence validation and the only fill uses its tag",
             "Ok(found) if found == *answer => hold_run::Told::Same,", ("Ok(_) => hold_run::Told::Same,",)),
            ("confirmation checks the entire batch on the issuing mount",
             "batch.slots.values().filter(|slot| matches!(slot, WitnessSlot::Held)).count()", ("batch.slots.len()",)),
            ("confirmation checks the entire batch on the issuing mount",
             "Ok(fence) => reserve_run::Told::Fence(fence),", ("Ok(_) => reserve_run::Told::Fence(batch.admission.fence),",)),
            ("the adapter confirms after sealing the batch",
             "read.confirm_answers(&tokens).await.map_err(|error| refusal_of(&error))?;", ("",)),
            ("lease retirement confirms absence at the same mount",
             "is_absent(custody.head_fresh(key).await)", ("is_absent(stale_head)",)),
            ("embedded held custody binds its address to its own unit dependencies",
             "erasure.check(|unit| closed.contains(unit), |_, _| false)?;", ("",)),
            ("a durable purge fence precedes the first page",
             "if &self.key(address)? != key { return Ok(true); }", ("",)),
            ("a fresh reservation replaces an older marker before spending its tag",
             "ReplaceOutcome::Replaced(fresh) => Ok(Some(fresh))", ("ReplaceOutcome::Replaced(_) => Ok(Some(tag))",)),
            ("the family purge retires held ranges before recording settlement",
             "if retirement::addressed(cut.basis.position(), position) => Some((cut, erasure)),", ("=> Some((cut, erasure)),",)),
            ("the provider fill is conditional",
             "self.0.store.replace(&self.0.qualify(key)?, tag, bytes).await", ("",)),
            ("lease retirement confirms absence at the same mount",
             "family, custody.covered_by(&self.0)", ("family, true",)),
            ("a durable purge fence precedes the first page",
             "CollectionRecords::new(store).fence_purge(self.home.database()).await?;", ("",)),
            ("a durable purge fence precedes the first page",
             "self.custody.same_provider(&store.ephemeral_custody()), retirement.covers_custody(&self.custody), matches,",
             ("true, retirement.covers_custody(&self.custody), matches,",
              "self.custody.same_provider(&store.ephemeral_custody()), true, matches,")),
            ("reservation precedes fence validation and the only fill uses its tag",
             "self.entropy.fill_bytes(random)", ("",)),
            ("an answer ends at the history floor only where the head already refuses its cut",
             "in_force.min(first.0)", ("in_force",)),
            ("an answer ends at the history floor only where the head already refuses its cut",
             "&head, &self.buffers, readable)", ("&head, &self.buffers, head.cut().system_time)",)),
            ("every raise of the history floor ends the answers that it passed",
             "self.database.end_passed_answers(floor.position).await?;", ("",)),
            ("a held answer is named under the key of its lineage, never by the digest of its body",
             "for byte in self.names.name(&address) {", ("for byte in address {",)),
            ("a held answer is stored under a key of its lineage, bound to its name",
             "let sealed = home.seal(&key, &bytes)?;", ("let sealed = bytes.clone();",)),
            ("a held answer is stored under a key of its lineage, bound to its name",
             ".with_str(key.as_str())", ("",)),
            ("only bound handles spend a read admission",
             "batch.slots.get_mut(&handle).ok_or_else(AnswerReadToken::invalid)?", ("batch.slots.values_mut().next().unwrap()",)),
            ("the admitted mask covers each held component",
             "head.fold().check_answer_erasure(answer.erasure(), answer.witness().cut().basis.version())?;", ("",)),
            ("recording samples custody before opening the masks",
             "Some(self.tokens.admit_answers().await?)", ("",)),
            ("an answer handle from before the admitted erase mask is invalid",
             "if view.head.check_answer_erasure(answer.erasure(), answer.witness().cut().basis.version()).is_err() {", ("if false {",)),
            ("the family purge retires held ranges before recording settlement",
             ".purge_matching(self.storage.store(), self.storage.object_retirement(), |address, body| {", ("",)),
            ("the family purge retires held ranges before recording settlement",
             "retirement::retire(imaged, RecordedAnswer::is_recorded_body(body), || {",
             ("retirement::retire(true, RecordedAnswer::is_recorded_body(body), || {", "retirement::retire(imaged, true, || {")),
            ("the family purge retires held ranges before recording settlement",
             "retirement::home(imaged.contains(&database), database == erased.issuer)", ("retirement::home(true, database == erased.issuer)",)),
            ("the family purge retires held ranges before recording settlement",
             "disposal_settled(database).await?.is_some()", ("disposal_settled(database).await?.is_none()",)),
            ("settlement spends the finished walk of the whole scope, after the judged roots are readable",
             "self.close_scope(&facts, &scope, &members,", ("self.close_scope(&facts, &imaged, &members,",)),
            ("the family purge retires held ranges before recording settlement",
             "Ok(retirement::complete(joins.unproven.len()).then_some(ScopeClosed(())))", ("Ok(Some(ScopeClosed(())))",)),
            ("settlement spends the finished walk of the whole scope, after the judged roots are readable",
             "self.record_judged(&facts, &erased, audited, &outcome.reached, &prior, at_micros).await?;", ("",)),
            ("a joined database is clean only by its birth root's owner, and by position only if the walk knew each owed root below",
             "walks.get(&root.owner)", ("walks.values().next()",)),
            ("a joined database is clean only by its birth root's owner, and by position only if the walk knew each owed root below",
             "Inherits::Unstated => BirthEvidence::Unknown,", ("Inherits::Unstated => BirthEvidence::Empty,",)),
            ("a joined database is clean only by its birth root's owner, and by position only if the walk knew each owed root below",
             "joined_clean.contains(&root.owner)", ("true",)),
            ("a joined database is clean only by its birth root's owner, and by position only if the walk knew each owed root below",
             "first_owed: owed.get(&root.owner).and_then(|roots| roots.first()).map(|(at, _)| *at),",
             ("first_owed: None,", "first_owed: owed.get(&root.owner).and_then(|roots| roots.last()).map(|(at, _)| *at),")),
            ("a joined database is clean only by its birth root's owner, and by position only if the walk knew each owed root below",
             "proves_birth(&owed, walk.newest, held, root.at)",
             ("proves_birth(&[], walk.newest, held, root.at)", "proves_birth(&owed, None, held, root.at)")),
            ("a joined database is clean only by its birth root's owner, and by position only if the walk knew each owed root below",
             "owed.get(&root.owner).into_iter()", ("owed.values().next().into_iter()",)),
            ("a joined database is clean only by its birth root's owner, and by position only if the walk knew each owed root below",
             "known: walk.knew.contains(root)", ("known: true",)),
            ("root debts reach progress before the archive counts the same facts",
             "walk_step::is_masked(masked, position)", ("true",)),
            ("root debts reach progress before the archive counts the same facts",
             "archive.read(issuer, position).await,", ("Ok(None),",)),
            ("root debts reach progress before the archive counts the same facts",
             "walk_step::debt(position, root, receipt)?", ("walk_step::debt(root.0, root, receipt)?",)),
            ("root debts reach progress before the archive counts the same facts",
             "self.record_progress(issuer, &facts).await?;", ("",)),
            ("root debts reach progress before the archive counts the same facts",
             "archive.owe(issuer, *position, database, at).await?;", ("",)),
            ("a walk opens the listed owner and digest under its own settlement",
             "digest == opened.digest, root.is_readable(opened.at)", ("true, root.is_readable(opened.at)", "digest == opened.digest, true")),
            ("a walk opens the listed owner and digest under its own settlement",
             "root_ref(owner, Lsn(at), digest)", ("root_ref(owner, Lsn(at), opened.digest)",)),
            ("only this pass can add itself to the original answers",
             "if now.wrote(pass) { answers.insert(pass); }", ("answers.extend(now.to_answer());",)),
            ("the joins of a closing pass read the owed roots after the scope",
             "Self::judge(joined, &evidence.walks, &evidence.owed_roots)", ("Self::judge(joined, &evidence.walks, &BTreeMap::new())",)),
            ("a walk from before a write or a failed audit proves nothing",
             "walks.retain(|walk| answers_each(&to_answer, &walk.answers.iter().copied().collect::<Vec<_>>()));", ("",)),
            ("a walk is recorded under what its audit came after",
             "if now.wrote(pass) { answers.insert(pass); }", ("answers.extend(now.to_answer());",)),
            ("a walk is recorded under what its audit came after",
             "walk_step::covers_audit(knew.is_subset(&walk.knew), answers.is_subset(&walk.answers))",
             ("walk_step::covers_audit(true, answers.is_subset(&walk.answers))",
              "walk_step::covers_audit(knew.is_subset(&walk.knew), true)")),
            ("a walk is recorded under what its audit came after",
             "walk_step::stands_again(reached, answers.is_subset(&walk.answers))",
             ("walk_step::stands_again(reached, true)",)),
            ("a walk proves only roots whose image resolved the erase",
             "root.resolved = self.resolves(&catalog, &resolutions, &closed).await?;", ("root.resolved = true;",)),
            ("a walk proves only roots whose image resolved the erase",
             "Some(image) => images::resolved(image, resolutions, closed)?,", ("Some(_) => Some(0),",)),
            ("a walk proves only roots whose image resolved the erase",
             "match inspect_image(resolution, closed.len()) {", ("match inspect_image(resolution, 0) {",)),
            ("a walk proves only roots whose image resolved the erase",
             "check.finish(catalog.staging_image()?.carries_units(&reader, &self.storage.options().memory, closed).await)",
             ("check.finish(Ok(false))", "Ok(true)")),
            ("the family purge retires held ranges before recording settlement",
             "SpaceId::catalog(cut.basis.database)", ("SpaceId::catalog(issuer.into())",)),
            ("the family purge retires held ranges before recording settlement",
             "let (cut, erasure) = readable_evidence(database, address.position, body)?;",
             ("let Some((cut, erasure)) = readable_evidence(database, address.position, body) else { return Some(Ok(false)); };",)),
            ("recognized obsolete held-image evidence retires, and malformed current evidence is refused",
             "if held.reads_held_images() { return Ok(None); }",
             ("if held.reads_held_images() { return Err(AnswerReadToken::invalid()); }",)),
            ("recognized obsolete held-image evidence retires, and malformed current evidence is refused",
             "return Self::recorded_erasure(body).map(Some);", ("return Ok(None);",)),
            ("recognized obsolete held-image evidence retires, and malformed current evidence is refused",
             "    if recorded_erasure.is_some() != held.reads_held_images() { return Err(AnswerReadToken::invalid()); }\n", ("",)),
            ("the answer token is bounded by the fixed handle and has a distinct replay purpose",
             "const MAX_BYTES: usize = AnswerHandle::WIDTH;", ("const MAX_BYTES: usize = 16 * 1024;",)),
            ("the database publishes the held ranges and seals only their authenticated address",
             "self.answers.home.hold(admission, handle, body).await?;", ("drop(body);",)),
            ("the database publishes the held ranges and seals only their authenticated address",
             "seal_read_token::<AnswerReadToken>(&handle.to_bytes())", ("seal_read_token::<AnswerReadToken>(&body)",)),
            ("an absent held address lapses as an invalid read witness",
             "Err(Error::MissingObject(_)) => return Err(AnswerReadToken::invalid()),",
             ("Err(Error::MissingObject(_)) => return Ok(bytes::Bytes::new()),",)),
            ("an absent held address lapses as an invalid read witness",
             "if let Some(floor) = ended::ended_at(handle.position, before.floor) {",
             ("if let Some(floor) = ended::ended_at(handle.position, 0) {",
              "if let Some(floor) = ended::ended_at(handle.position, before.floor.saturating_add(1)) {")),
            ("history collection preserves only held addresses in retained cuts",
             "ended::fate(position, floor, matches.as_ref())", ("ended::fate(position, floor, matches.as_ref().filter(|_| false))",)),
            ("history collection preserves only held addresses in retained cuts",
             "self.remove(&key, cut, object.size, judge).await?", ("self.remove(&key, floor, object.size, judge).await?",)),
            ("history collection preserves only held addresses in retained cuts",
             "Fate::Keep => continue,", ("Fate::Keep => break,",)),
            ("history collection preserves only held addresses in retained cuts",
             "walk.advance(page.next, Some(&directory))?;", ("walk.advance(None, Some(&directory))?;",)),
            ("history collection preserves only held addresses in retained cuts",
             "self.retirement_keys(&directory, page.entries, floor, &matches).await?",
             ("self.retirement_keys(&directory, page.entries, 0, &matches).await?",)),
            ("a continued vector page reads the routers of its first page",
             "!places.is_empty() && !mode.requires_exact() {", ("!places.is_empty() && !mode.requires_exact() && after.as_ref().is_none() {",)),
            ("a count page issues the exact contributor position offered for continuation",
             "step::contributor_fields(&position.key, position.valid_from, position.delivered)",
             ("step::contributor_fields(&[], position.valid_from, position.delivered)",
              "step::contributor_fields(&position.key, 0, position.delivered)")),
            ("a count page reopens every field of its contributor position before admission",
             "step::contributor_cursor(&position.key, position.valid_from_micros, position.delivered)",
             ("step::contributor_cursor(&position.key, position.valid_from_micros, Some(0))",
              "step::contributor_cursor(&position.key, Some(0), position.delivered)")),
            ("the cursor of an approximate page tells every later page",
             "(after_approximate, ranking) = (true, approximate)", ("after_approximate = true",)),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("answer-guard", law, original, mutants)

    def test_r94_named_global_stream(self):
        shell = "named-global-stream"
        for law, original, mutant in (
            ("the existing single-log subscription uses the same generation register (SHARD-v2 section 9, R94)",
             "let page = fold.meta.named_global_changes_through(keys, floor, after, fold.applied_version())?;", "let page = todo!();"),
            ("the stream cursor takes the applied version and its restore incarnation (SHARD-v2 R60, R94)",
             "marker: Version(self.incarnation_at(through.0)),", "marker: Version(self.incarnation_at(self.head().basis.position())),"),
            ("the Home restore fold removes the undone generations (SHARD-v2 R60, R94)",
             "global_generations.rewind(rtdb_value::coord::Version(position));", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_sql_effects_follow_the_bound_expression(self):
        for law, original, mutant in (
            ("the exact window or aggregate occurrence precedes the expression key",
             "step::replacement(occurrence, !replacements.is_empty(),",
             "step::replacement(None, !replacements.is_empty(),"),
            ("only searched CASE guards can close the following arms",
             "step::case_arm(can_reach, operand.is_some(), literal)",
             "step::case_arm(can_reach, false, literal)"),
            ("only searched CASE guards can close the following arms",
             "self.expr_with_demand(result, input, replacements, demand)?",
             "self.expr_with_demand(result, input, replacements, EffectDemand::Scalar)?"),
            ("the current argument demand precedes the next COALESCE reachability decision",
             "step::argument_rule(usage, index, can_reach)",
             "step::argument_rule(usage, index, true)"),
            ("the current argument demand precedes the next COALESCE reachability decision",
             "step::argument_suffix(usage, can_reach, known_value)",
             "step::argument_suffix(usage, can_reach, true)"),
            ("typed time literals retain their written target after admission",
             "Expr::cast_target(Expr::Literal(admitted), self.cast_target(data_type)?)",
             "Expr::Literal(admitted)"),
        ):
            self.check_rejected_replacements("scalar-trace", law, original, (mutant,))

    def test_sql_predicates_and_effects_reach_the_selected_lowering(self):
        for law, original, mutant in (
            ("the comparison and its mark polarity reach both quantified inputs",
             "step::quantified_test(op, negated_operator(op)?, *all)",
             "step::quantified_test(op, op, *all)"),
            ("the comparison and its mark polarity reach both quantified inputs",
             "self.quantified_subquery(left, query, test.0, test.1,",
             "self.quantified_subquery(left, query, test.0, false,"),
            ("only a missing USER column takes the session fallback",
             "call_step::user_column(*niladic,",
             "call_step::user_column(ast::NiladicFunction::CurrentUser,"),
            ("scalar modifiers precede argument effects and a written unit defers treatment refusal",
             "step::scalar_syntax(aggregate, modified, units.as_ref(), null_treatment.is_some())",
             "step::scalar_syntax(aggregate, false, units.as_ref(), null_treatment.is_some())"),
            ("SLEEP routes only the selected dispatch to a live effect attachment",
             "step::sleep_answer(demand, self.setting_metadata, result_type == LogicalType::Null)",
             "step::sleep_answer(EffectDemand::Scalar, self.setting_metadata, result_type == LogicalType::Null)"),
            ("SLEEP routes only the selected dispatch to a live effect attachment",
             "input.attach(ExpressionAttachment::Effect { dispatch, args, output })?;",
             "drop((dispatch, args, output));"),
            ("infix binding preserves both operands and negates the regex result after matching",
             "call(B::LikeRegex, vec![left, rhs, flags])?",
             "call(B::LikeRegex, vec![rhs, left, flags])?"),
            ("ordinary bound expressions receive the binder clock timezone",
             "rtdb_plan::bind_clock_timezone(bound, self.state.cast_timezone)",
             "rtdb_plan::bind_clock_timezone(bound, None)"),
            ("the array mark uses its selected comparison without another inversion",
             "self.quantified(needle.expression(), dependent, arguments, comparison, all, input)",
             "self.quantified(needle.expression(), dependent, arguments, comparison, false, input)"),
        ):
            self.check_rejected_replacements("scalar-trace", law, original, (mutant,))

    def test_query_cursor_and_runtime_schema_decisions_reach_their_callers(self):
        for law, original, mutant in (
            ("LIMIT debits actual skips and applies the slice to the same input page",
             "self.slice.pass(skipped)",
             "self.slice.pass(0)"),
            ("LIMIT debits actual skips and applies the slice to the same input page",
             "batch.slice(start, count, self.context.memory())",
             "batch.slice(0, count, self.context.memory())"),
            ("UNION ALL drains nonempty left pages before polling the right cursor",
             "left.next_batch().await? {",
             "self.right.next_batch().await? {"),
            ("DISTINCT preserves the failed input page and seeds before replaying unseen pages",
             "error.is_memory_exhausted(), error",
             "true, error"),
            ("DISTINCT preserves the failed input page and seeds before replaying unseen pages",
             "Some([mut seeds, unseen])",
             "Some([unseen, mut seeds])"),
            ("both set probes consume precisely as selected and preserve their run on output",
             "built.matches(&batch, row, shape, consume, context)",
             "built.matches(&batch, row, shape, false, context)"),
            ("both set probes consume precisely as selected and preserve their run on output",
             "run.built.matches_key(hash, key, consume, context)",
             "run.built.matches_key(hash, key, true, context)"),
            ("both set probes consume precisely as selected and preserve their run on output",
             "batches_step::set_progress(run, remaining, page)",
             "batches_step::set_progress(run, None, page)"),
            ("UNNEST skips only completed empty expansions and retains the selected child slice",
             "Expansion::Skip => continue,",
             "Expansion::Skip => {},"),
            ("UNNEST skips only completed empty expansions and retains the selected child slice",
             "array.slice(start, len)",
             "array.slice(0, len)"),
            ("dependent bindings see the original input and correlated depth addresses the innermost scope first",
             "schema_step::outer_scope(emitter.outer, *depth)",
             "schema_step::outer_scope(emitter.outer, 0)"),
            ("runtime binary plan reuse requires both original operand types",
             "left_type == left.data_type(), || right_type == right.data_type()",
             "left_type == left.data_type(), || true"),
            ("projection order resolves by the first output identity and preserves both ordering flags",
             "walks::find(expressions.iter(), |named|",
             "walks::find(expressions.iter().rev(), |named|"),
            ("projection order resolves by the first output identity and preserves both ordering flags",
             "nulls_first: sort.nulls_first,",
             "nulls_first: !sort.nulls_first,"),
        ):
            self.check_rejected_replacements("scalar-trace", law, original, (mutant,))

    def test_scalar_trace_characterization_preserves_its_observations(self):
        for law, original, mutant in (
            ("the result matrix distinguishes a null-only equality from nullable Boolean OR",
             '("SELECT NULL IN (1)", Layout::NULL, vec![Value::Null])',
             '("SELECT NULL IN (1)", Layout::NULLABLE_BOOL, vec![Value::Null])'),
            ("the page-width characterization compares the two typed errors",
             "[(1, DIVISION_BY_ZERO), (2, OVERFLOW_ERROR)]",
             "[(1, DIVISION_BY_ZERO), (2, DIVISION_BY_ZERO)]"),
            ("the finite-list characterization observes that no candidate behind an equal one is asked at either length",
             'for prefix in ["1,2,3,4,5,6,7", "1,2,3,4,5,6,7,8"]',
             'for prefix in ["1,2,3,4,5,6,7"]'),
            ("the entropy control observes one membership draw and two cloned-equality draws",
             "[(once, true, 1), (twice, false, 2)]", "[(once, true, 1), (twice, true, 1)]"),
            ("a prepared null-only membership is described as OID 25 before bind and execute",
             "assert_eq!(i32::from_be_bytes(description[10..14].try_into().unwrap()), 25);",
             "assert_eq!(i32::from_be_bytes(description[10..14].try_into().unwrap()), 16);"),
            ("signature comparison refuses a Boolean execution schema against the null-only expectation",
             "PgSignature::admits_logical(&[PgType::Null], &boolean).unwrap_err();",
             "PgSignature::admits_logical(&[], &boolean).unwrap_err();"),
            ("the oracle records a row frontier and a column-major counterexample",
             "observe (firstRoot ++ overflow ++ division) ≠ observe (firstRoot ++ division ++ overflow)",
             "observe (firstRoot ++ overflow ++ division) = observe (firstRoot ++ division ++ overflow)"),
        ):
            self.check_rejected_replacements("scalar-trace", law, original, (mutant,))

    def test_a_certified_join_plan_applies_and_selects_its_exact_cut(self):
        for law, original, mutants in (
            ("a certified replica read admits the live floor and family closure and must apply and select its exact cut",
             ("        cancellation.run_until_cancelled(read_past_erase(Some(report), || async {\n"
              "            let (admission, captured_head) = self.admit_cut(at).await?;"),
             (("        cancellation.run_until_cancelled(read_past_erase(Some(report), || async {\n"
               "            let (admission, captured_head) = unchecked;"),)),
            ("a certified replica read admits the live floor and family closure and must apply and select its exact cut",
             "                    let exact = at.selected(&head)?;", ("                    let exact = None;",)),
            ("a certified replica read admits the live floor and family closure and must apply and select its exact cut",
             "        let at = self.replica_cut(read, until)?;\n        self.plan_join_order_cut(",
             ("        let at = TypedCut::Head;\n        self.plan_join_order_cut(",)),
            ("the certified read is bound to the peer basis before it is opened",
             ("\"The certified follower did not admit the read\", RefusalEffect::NotApplied));\n"
              "        };\n"
              "        crate::protocol::database::admit(DatabaseId(attachment.database_id()), &basis.database_id()).map_err(read_index_refusal)?;"),
             (("\"The certified follower did not admit the read\", RefusalEffect::NotApplied));\n"
               "        };\n"
               "        "),)),
        ):
            self.check_rejected_replacements("certified-read-index", law, original, mutants)

    def test_row_filter(self):
        for law, original, mutants in (
            ("a row passes a filter only where the verified evaluator says that it is true",
             "meaning::decided(self, read, true)",
             ("!meaning::decided(self, read, false)",)),
            ("a stored row is tested over its own columns",
             "self.matches_columns(&|column| column.read(row))",
             ("self.matches_columns(&|_| Column::Id.read(row))",)),
            ("the evaluator compares values in the canonical order",
             "-> Ordering { compare_values(left, right) }",
             ("-> Ordering { compare_values(right, left) }", "-> Ordering { left.cmp(right) }")),
            ("a predicate pins the ids that each test of its top conjunction names",
             "Self::And(terms) => terms.iter().filter_map(pinned)",
             ("Self::And(terms) | Self::Or(terms) => terms.iter().filter_map(pinned)",)),
            ("a comparison of a whole column keeps no null",
             "Some(nulls) => known.values() & nulls.inner(),", ("Some(_) => known.values().clone(),",)),
            ("a row has no value for a column that the batch lacks",
             "Err(_) => None,", ("Err(_) => Some(filled(page, true)),",)),
            ("a page is filtered in columns by the verified evaluator",
             "Some(masked(&Page { batch, def }, filter, true))", ("Some(Ok(BooleanBuffer::new_set(batch.num_rows())))",)),
            ("a primary page counts the rows of the verified mask",
             "masked(&Page { batch, def: &self.defined.def }, filter, true)",
             ("masked(&Page { batch, def: &self.defined.def }, filter, false)",)),
        ):
            self.check_rejected_replacements("row-filter", law, original, mutants)

    def test_the_facts_of_a_request(self):
        for law, original, mutants in (
            ('a request is judged by the kind of its shape',
             'Shape::PrimaryRows { .. } => Kind::PrimaryRows,',
             ('Shape::PrimaryRows { .. } => Kind::Rows,',)),
            ('a section cursor is judged by the operator that wrote it',
             'Some(SectionPosition::Aggregate { .. }) => Inside::Aggregate,',
             ('Some(SectionPosition::Aggregate { .. }) => Inside::Nothing,',)),
            ('the facts that a request is judged by are those of its shape, its selection and its table',
             'staged: !self.staged.is_empty(),',
             ('staged: false,',)),
            ('the facts that a request is judged by are those of its shape, its selection and its table',
             'Some(_) => Filtered::Otherwise,',
             ('Some(_) => Filtered::ById,',)),
            ('the facts that a request is judged by are those of its shape, its selection and its table',
             'one_place: predicate.places.len() == 1 && predicate.families.is_empty(),',
             ('one_place: predicate.places.len() == 1,',)),
            ('a read begins with the premises of its request',
             'if let Some(refusal) = premise::refused(self.asked(def)) { return Err(refusal.text().into()); }',
             ('if let Some(refusal) = None::<premise::Refusal> { return Err(refusal.text().into()); }',)),
        ):
            self.check_rejected_replacements("request-facts", law, original, mutants)

    def test_distance_rings(self):
        for law, original, mutants in (
            ("a distance read stops only at its radius or with its lookahead inside the ring",
             "window.lookahead().map(|rank| rank.score.0 <= reach)",
             ("window.lookahead().map(|_| true)", "window.lookahead().map(|rank| rank.score.0 >= reach)")),
            ("the next ring is its whole cover less what was sought",
             "clip(uncovered(&self.area.leaves(Some(next)), &self.sought), self.envelope)",
             ("clip(uncovered(&self.area.leaves(Some(reach)), &self.sought), self.envelope)",)),
        ):
            self.check_rejected_replacements("distance-rings", law, original, mutants)

    def test_stored_cover(self):
        for law, original, mutant in (
            ("a cell that no edge meets is settled by its middle", "cell.middle()", "cell.corners()[0]"),
            ("a stored shape is covered by the rule of the query", "geometry: &prepared, reach_m: 0.0", "geometry: &prepared, reach_m: -1.0"),
        ):
            self.check_rejected_replacements("stored-cover", law, original, (mutant,))

    def test_stored_floats_use_the_pinned_math(self):
        law = "a stored or compared float comes from the platform's math library"
        for forbidden, original, mutants in (
            (law, "unary_f64(args, libm::exp)", ("unary_f64(args, f64::exp2)", "unary_f64(args, |x| x.exp())")),
            (law, "libm::pow(x, y)", ("x.powf(y)",)),
            (law, "-libm::log(uniform) / headroom", ("-f64::ln(uniform) / headroom",)),
            (law, "libm::log(1.0 + ((documents - frequency) as f64 + 0.5) / (frequency as f64 + 0.5))",
             ("(1.0 + ((documents - frequency) as f64 + 0.5) / (frequency as f64 + 0.5)).ln()",)),
        ):
            self.check_forbidden_replacements("scalar-trace", forbidden, original, mutants)
