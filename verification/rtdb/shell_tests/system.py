"""Mutation controls for the workspace-wide shells (spec/rtdb.allium): values, wire schemas, manifests and releases."""

from pathlib import Path
import tempfile

from gate import ROOT
from shell_gate import REPOSITORY, RULES, SourceTree, check_shell
from shell_tests.base import ShellCase


class SystemShellTests(ShellCase):
    def test_rendezvous_frames_each_identity_with_its_own_byte_count(self):
        for original, mutant in (
            ("length_prefix(domain.len())", "length_prefix(0)"),
            ("hasher.update(domain);", "hasher.update(key.as_bytes());"),
            ("length_prefix(key.len())", "length_prefix(key.chars().count())"),
            ("hasher.update(key.as_bytes());", "hasher.update(worker.as_bytes());"),
            ("length_prefix(worker.len())", "length_prefix(key.len())"),
            ("hasher.update(worker.as_bytes());", ""),
        ):
            self.check_rejected_replacements(
                "domain-rendezvous", "the score frames the complete domain, key and worker by byte length in that order",
                original, (mutant,),
            )

    def test_rendezvous_preserves_the_preference_and_all_workers(self):
        for law, original, mutant in (
            ("the comparator projects both scores and worker identities in order",
             "other.worker.as_bytes()", "self.worker.as_bytes()"),
            ("the comparator projects both scores and worker identities in order",
             "Relation::Before => Ordering::Less", "Relation::Before => Ordering::Greater"),
            ("partial comparison agrees with total comparison",
             "Some(self.cmp(other))", "Some(other.cmp(self))"),
            ("every worker is sorted by its own score and identifier",
             "workers.iter().collect()", "workers.iter().skip(1).collect()"),
            ("every worker is sorted by its own score and identifier",
             "score(domain, key, id(worker))", "score(domain, key, key)"),
            ("every worker is sorted by its own score and identifier",
             "worker: id(worker).to_owned()", "worker: key.to_owned()"),
        ):
            self.check_rejected_replacements("domain-rendezvous", law, original, (mutant,))

    def test_stored_token_case_and_neighboring_characters(self):
        for law, original, mutant in (
            ("token characters use the ASCII classes and the pinned alphanumeric ranges",
             "ascii_alphanumeric(code)", "ascii_letter(code)"),
            ("token characters use the ASCII classes and the pinned alphanumeric ranges",
             "in_ranges(tables::ALPHANUMERIC, code)", "in_ranges(tables::CASED, code)"),
            ("a lowercase mapping emits both characters in order from the pinned pairs",
             "lower_pair(character, tables::LOWERCASE)", "lower_pair(character, &[])"),
            ("a lowercase mapping emits both characters in order from the pinned pairs",
             "std::iter::once(first).chain(second)", "std::iter::once(first)"),
            ("sigma receives the nearest context on either side excluding itself",
             "meets_cased(before.chars().rev())", "meets_cased(before.chars())"),
            ("sigma receives the nearest context on either side excluding itself",
             "meets_cased(from.chars().skip(1))", "meets_cased(from.chars())"),
            ("the first character outside the ignored class decides context",
             "!is_case_ignorable(*character)", "is_case_ignorable(*character)"),
            ("case context uses ASCII letters and the pinned cased ranges",
             "in_ranges(tables::CASED, code)", "in_ranges(tables::ALPHANUMERIC, code)"),
            ("case context skips only the ASCII exceptions and pinned ignorable ranges",
             "in_ranges(tables::CASE_IGNORABLE, code)", "in_ranges(tables::CASED, code)"),
        ):
            self.check_rejected_replacements("search-declaration", law, original, (mutant,))

    def test_search_declarations_bind_the_analyzer_and_history(self):
        for law, original, mutant in (
            ("each analyzer name fits the catalog length byte",
             "assert!(names[at].0.len() <= u8::MAX as usize);", ""),
            ("a named declaration retains the admitted analyzer and flag",
             "Analyzer::require(analyzer)?, history", "Analyzer::default(), history"),
            ("the catalog writer receives the selected name and history",
             "write_header(self.history,", "write_header(false,"),
            ("only a complete header and a UTF-8 name reach analyzer admission",
             "Self::named(name, history)", "Self::named(name, false)"),
            ("only a complete header and a UTF-8 name reach analyzer admission",
             "std::str::from_utf8(name)", "std::str::from_utf8(bytes)"),
        ):
            self.check_rejected_replacements("search-declaration", law, original, (mutant,))

    def test_decimal_spelling_delivers_the_selected_layout(self):
        for law, original, mutant in (
            ("scale is taken from the validated spelling",
             "Ok(decimal_spelling(text)?.scale())", "Ok(0)"),
            ("invalid syntax keeps its typed refusal",
             'rtdb_value::errors::INVALID_DECIMAL, "Invalid decimal text or scale"', 'rtdb_value::errors::BASIS_ENCODING, "Invalid decimal text or scale"'),
            ("the parser consumes the complete normalized spelling",
             "spelling.ascii().parse::<bigdecimal::BigDecimal>().map_err(|_| invalid())?;\n    Ok(value)",
             "text.parse::<bigdecimal::BigDecimal>().map_err(|_| invalid())?;\n    Ok(value)"),
            ("canonical text uses the normalized coefficient and the original validated scale",
             "spelling.ascii().parse::<bigdecimal::BigDecimal>().map_err(|_| invalid())?;\n    let (coefficient, _) = value.as_bigint_and_exponent();",
             "text.parse::<bigdecimal::BigDecimal>().map_err(|_| invalid())?;\n    let (coefficient, _) = value.as_bigint_and_exponent();"),
            ("canonical text uses the normalized coefficient and the original validated scale",
             "decimal_parts_text(&coefficient, spelling.scale())", "decimal_parts_text(&coefficient, 0)"),
            ("unscaled bytes are signed big endian and keep their scale",
             "from_signed_bytes_be(&value.unscaled), value.scale", "from_signed_bytes_le(&value.unscaled), value.scale"),
            ("the writer emits the sign and exactly the decimal layout selected for these digits",
             "if negative { result.write_char('-')?; }", "if !negative { result.write_char('-')?; }"),
            ("the writer emits the sign and exactly the decimal layout selected for these digits",
             "digits.split_at_checked(point)", "digits.split_at_checked(1)"),
            ("the writer emits the sign and exactly the decimal layout selected for these digits",
             "for _ in 0..zeros", "for _ in 0..=zeros"),
            ("the writer emits the sign and exactly the decimal layout selected for these digits",
             "write_scientific(result, digits, power)", "write_scientific(result, digits, 0)"),
            ("the scalar keeps the validated metadata and the checked coefficient",
             "ScalarType::Decimal { precision, scale, bit_width }.validate()?;", ""),
            ("the scalar keeps the validated metadata and the checked coefficient",
             "!decimal_text_step::fits_width(unscaled.len(), bit_width)", "false"),
        ):
            self.check_rejected_replacements("decimal-spelling", law, original, (mutant,))

    def test_canonical_outputs_keep_the_decision_and_its_units(self):
        for law, original, mutant in (
            ("failed measurements report the canonical size refusal",
             "rtdb_value::errors::CANONICAL_SIZE_OVERFLOW", "rtdb_value::errors::BASIS_ENCODING"),
            ("the depth decision propagates its refusal",
             "size_step::child_depth(depth).ok_or_else(overflow)", "Ok(depth)"),
            ("the byte total and delta reach the checked addition",
             "size_step::grown(total, delta)", "size_step::grown(total, 0)"),
            ("an absent period endpoint is null and a present one retains UTC microseconds",
             "size_step::bound(value, open)", "size_step::bound(value, value)"),
            ("an absent period endpoint is null and a present one retains UTC microseconds",
             'timestamp_text(micros, TimeUnit::Microsecond, Some("UTC")', 'timestamp_text(micros, TimeUnit::Millisecond, Some("UTC")'),
            ("only floats without a JSON number use the special spelling",
             "serde_json::Number::from_f64(value)", "serde_json::Number::from_f64(0.0)"),
            ("special spellings preserve NaN and the sign of infinity",
             'NoNumber::NegativeInfinity => "-Infinity"', 'NoNumber::NegativeInfinity => "Infinity"'),
            ("version displays its own number",
             "impl fmt::Display for Version {\n    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }",
             "impl fmt::Display for Version {\n    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { 0u64.fmt(f) }"),
            ("log position displays its own number",
             "impl fmt::Display for Lsn {\n    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }",
             "impl fmt::Display for Lsn {\n    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { 0u64.fmt(f) }"),
            ("database text and display use the same simple UUID",
             "self.uuid().simple().to_string()", "self.uuid().to_string()"),
            ("database text and display use the same simple UUID",
             "self.uuid().simple().fmt(formatter)", "self.uuid().fmt(formatter)"),
            ("the log identity keeps every byte",
             "-> Self { Self(bytes) }", "-> Self { Self([0; 32]) }"),
            ("a basis uses the exact database and version returned by the decoder",
             "Ok(Self::new(database, version))", "Ok(Self::new(database, 0))"),
            ("an invalid basis retains its refusal kind",
             "rtdb_value::errors::BASIS_ENCODING", "rtdb_value::errors::CANONICAL_SIZE_OVERFLOW"),
        ):
            self.check_rejected_replacements("canonical-outputs", law, original, (mutant,))

    def test_operator_names_preserve_admission_and_display(self):
        for law, original, mutant in (
            ("cell names keep their own admission result and display the stored text",
             "Self::admitted(name) }\n}\n\nimpl From<CellName>", "Ok(Self(name)) }\n}\n\nimpl From<CellName>"),
            ("data pool names keep the reserved name check and display the stored text",
             "Self::admitted(name) }\n}\n\nimpl From<PoolName>", "Ok(Self(name)) }\n}\n\nimpl From<PoolName>"),
            ("domain names keep their own admission result and display the stored text",
             "Self::admitted(name) }\n}\n\nimpl From<DomainName>", "Self::admitted(name.to_lowercase()) }\n}\n\nimpl From<DomainName>"),
            ("root ids keep their own admission result and display the stored text",
             "self.0.fmt(formatter) }\n}\n\nimpl Deref for RootId", "self.0.to_lowercase().fmt(formatter) }\n}\n\nimpl Deref for RootId"),
            ("a node wraps the tested UUID or returns the typed refusal",
             "!names_step::names_node(id.as_u128())", "names_step::names_node(id.as_u128())"),
            ("a node wraps the tested UUID or returns the typed refusal",
             "rtdb_value::errors::INVALID_NODE_ID", "rtdb_value::errors::INVALID_CELL_NAME"),
            ("a node wraps the tested UUID or returns the typed refusal",
             "Ok(Self(id))", "Ok(Self(Uuid::nil()))"),
            ("node deserialization keeps the checked conversion and display uses the stored UUID",
             "Self::new(id)", "Ok(Self(id))"),
            ("node deserialization keeps the checked conversion and display uses the stored UUID",
             "        self.0.fmt(formatter)\n", "        Uuid::nil().fmt(formatter)\n"),
        ):
            self.check_rejected_replacements("operator-names", law, original, (mutant,))

    def test_diagnostic_form_adapters(self):
        for law, original, mutant in (
            ("a column exposes the original form as JSON",
             "{ Ok(type_json(form)) }", "{ Ok(Value::Null) }"),
            ("a vector tags the same JSON form as a type",
             '"tag": "rtdb/type"', '"tag": "set"'),
            ("EDN rendering propagates an unsupported type before formatting",
             "self.type_form()?.to_string()", "self.type_head()"),
            ("the display formatter keeps keyword text and collection kinds distinct",
             "write_sequence(elements, true, f)", "write_sequence(elements, false, f)"),
            ("the display formatter keeps keyword text and collection kinds distinct",
             "quoted(value, f)", "f.write_str(value)"),
            ("the EDN map writes the key before the value and separates successive entries",
             '"{key} {value}"', '"{value} {key}"'),
            ("the EDN map writes the key before the value and separates successive entries",
             'step::separator(index) { f.write_str(", ")?;', 'step::separator(0) { f.write_str(", ")?;'),
            ("the EDN sequence writes its own delimiters and marks only sets",
             "step::delimiters(set)", "step::delimiters(!set)"),
            ("the EDN sequence writes its own delimiters and marks only sets",
             'if set { f.write_str("#")?; }', 'f.write_str("#")?;'),
            ("the anomaly uses its own category code message and counted context",
             "step::include_context(error.context.len())", "step::include_context(0)"),
            ("the anomaly uses its own category code message and counted context",
             "message: error.message.as_deref()", "message: None"),
            ("the inclusion decision receives the length of the code being returned",
             "step::include_code(code.len())", "step::include_code(1)"),
            ("a checked map pair keeps the first and last values in order",
             "step::entry_size(pair.len())", "step::entry_size(2)"),
            ("a checked map pair keeps the first and last values in order",
             "pair.first()?, pair.last()?", "pair.last()?, pair.first()?"),
            ("only the key of a checked pair is converted to text",
             "map_key(key)?, value", "map_key(value)?, key"),
            ("the serializer forwards every text entry at the supplied depth",
             "map.serialize_entry(key, &JsonValue { value, depth })?;\n    }",
             "map.serialize_entry(key, &JsonValue { value, depth: 0 })?;\n    }"),
            ("the rendering probe discards every span without failing",
             "_: &str) -> fmt::Result { Ok(()) }", "_: &str) -> fmt::Result { Err(fmt::Error) }"),
            ("a vector type starts at depth zero after the type marker",
             "write_type(self.0, f, 0)", "write_type(self.0, f, 1)"),
            ("a displayed map forwards the child depth to both key and value",
             "write_type(key, output, child)?;", "write_type(key, output, 0)?;"),
            ("a displayed map forwards the child depth to both key and value",
             "write_type(value, output, child)?;", "write_type(key, output, child)?;"),
            ("a displayed sequence keeps its framing and depth across all elements",
             "write_type(value, output, depth)?;", "write_type(value, output, 0)?;"),
            ("a displayed sequence keeps its framing and depth across all elements",
             "output.write_str(close)", "output.write_str(open)"),
        ):
            self.check_rejected_replacements("diagnostic-forms", law, original, (mutant,))

    def test_spatial_evaluation_adapters(self):
        for law, original, mutant in (
            ("borrowing preserves the operand and both circle fields",
             "radius_m: *radius_m,", "radius_m: 0.0,"),
            ("borrowing preserves the operand and both circle fields",
             "Self::Position(value) => Operand::Position(value)", "Self::Position(_) => Operand::Absent"),
            ("only objects supply their actual number of fields",
             "{ Some(fields.len()) } else { None }", "{ Some(fields.len()) } else { Some(0) }"),
            ("the wire result preserves booleans optional distances and classification names",
             "SpatialResult::Distance(value) => serde_json::json!(value)",
             "SpatialResult::Distance(value) => serde_json::json!(value.unwrap_or(0.0))"),
            ("both value and refusal replies include the recorded usage",
             '"value":value,"usage":usage', '"value":value'),
            ("both value and refusal replies include the recorded usage",
             '}, "usage":usage}', '}}'),
            ("both value and refusal replies include the recorded usage",
             '"limit": bound.limit', '"limit": 0'),
            ("the arity check compares the actual count with the operation declaration",
             "step::arity(count, operation.arity())", "step::arity(count, count)"),
            ("a supplied allowance sets steps and allocation in that order",
             "limits.steps as usize, limits.allocated_bytes as usize",
             "limits.allocated_bytes as usize, limits.steps as usize"),
            ("the unknown decision receives the operand kind and reported accuracy",
             "position.accuracy_m.is_some()", "position.accuracy_m.is_none()"),
            ("the unknown decision receives the operand kind and reported accuracy",
             "step::Subject::Region,", "step::Subject::Absent,"),
        ):
            self.check_rejected_replacements("geometry-evaluation", law, original, (mutant,))

    def test_standardized_heights_follow_the_sorted_points(self):
        for law, original, mutant in (
            ("each incoming point consumes one vertex in traversal order",
             ".map(|point| vertex(point, heights))", ".rev().map(|point| vertex(point, heights))"),
            ("each sorted vertex emits its position in that same order",
             ".map(|point| position(point, heights))", ".rev().map(|point| position(point, heights))"),
            ("the third ordinate follows its two coordinates into the optional height stream",
             "heights.push(point[2]);", "heights.push(point[1]);"),
            ("the third ordinate follows its two coordinates into the optional height stream",
             "    [point[0], point[1]]\n}", "    [point[1], point[0]]\n}"),
        ):
            self.check_rejected_replacements("geometry-heights", law, original, (mutant,))

    def test_signed_float_handoffs(self):
        for law in (
            "the exact sum forwards the original float, signed weight and bit conversion",
            "the linear sum forwards the original float, signed weight and bit conversion",
        ):
            self.check_rejected_replacements(
                "exact-sum-output", law, "self.add_float_by(value, weight, f64::to_bits);",
                ("self.add_float_by(value, 1, f64::to_bits);", "self.add_float_by(value, weight, |_| 0);"),
                occurrences=2,
            )

    def test_exact_sum_output(self):
        for law, original, mutant in (
            ("the coefficient is widened once on input and narrowed once on output",
             "let words = sum_step::wide_integer(value);", "let words = sum_step::wide_integer(0);"),
            ("the coefficient is widened once on input and narrowed once on output",
             "self.add(words);", "self.add([0; 4]);"),
            ("the coefficient is widened once on input and narrowed once on output",
             "sum_step::read_integer(self.narrowed()?)", "sum_step::read_integer([0; 4])"),
            ("only the contributor count determines whether a decimal is empty",
             "sum_step::no_contributors(self.contributors)", "sum_step::no_contributors(self.limbs[0])"),
            ("the special text preserves the sign of infinity and the NaN case",
             'SpecialText::NegativeInfinite => "-inf",', 'SpecialText::NegativeInfinite => "inf",'),
            ("the special text preserves the sign of infinity and the NaN case",
             "sum_step::special_text(special.is_nan(), special > 0.0)", "sum_step::special_text(false, special > 0.0)"),
            ("the chosen total retains its kind and exact value",
             "Chosen::Empty => Total::Empty,", "Chosen::Empty => Total::Integer(0),"),
            ("the chosen total retains its kind and exact value",
             "Chosen::Exact(sum) => Total::Float(sum.value()),", "Chosen::Exact(sum) => Total::Float(0.0),"),
            ("the average reads exactly the bits of the rounded mean",
             "self.mean_bits().map(f64::from_bits)", "self.mean_bits().map(|bits| bits as f64)"),
        ):
            self.check_rejected_replacements("exact-sum-output", law, original, (mutant,))

    def test_scalar_list_reads(self):
        for law, original, mutant in (
            ("only a dense union with no unreadable leg reaches plain mixture admission",
             "Self::leaf_type(leg).is_none().then_some(tag)", "Self::leaf_type(leg).is_some().then_some(tag)"),
            ("only a dense union with no unreadable leg reaches plain mixture admission",
             "UnionMode::Dense) = field.data_type() else", "UnionMode::Sparse) = field.data_type() else"),
            ("only timestamp columns ask the scalar judge about local seconds",
             "matches!(data_type, DataType::Timestamp(..))", "true"),
            ("the first local leg in a dense union calls for a row walk",
             "counts_local_seconds(leg.data_type()).then_some(tag)", "counts_local_seconds(data_type).then_some(tag)"),
            ("the ordered walk passes every selected row to the judge and propagates the first refusal",
             "0..array.len(), |_, index| judge_local_time(array, index)", "1..array.len(), |_, index| judge_local_time(array, index)"),
            ("the ordered walk passes every selected row to the judge and propagates the first refusal",
             "union.child(union.type_id(index)).as_ref(), union.value_offset(index)", "union.child(union.type_id(index)).as_ref(), index"),
            ("the ordered walk passes every selected row to the judge and propagates the first refusal",
             "0..union.len(), |_, index|", "0..union.len().saturating_sub(1), |_, index|"),
            ("list selection passes the declared extension to the column reader before filtering",
             "column_scalar(field, extension)", "column_scalar(field, None)"),
            ("list selection passes the declared extension to the column reader before filtering",
             "Some(ExtensionType::from_name(name)?)", "ExtensionType::from_name(name)"),
            ("list selection passes the declared extension to the column reader before filtering",
             ".filter(crate::scalar_table::list_reader)", ""),
            ("the list stores the original array only after storage admission and local time checks",
             "judge_local_times(array.as_ref())?;", "let _ = judge_local_times(array.as_ref());"),
            ("the list stores the original array only after storage admission and local time checks",
             "takes_storage(field.data_type() == array.data_type(),", "takes_storage(true,"),
            ("a leaf uses only the scalar numeric reader even for a rejected nested field",
             "numeric_list::supported_scalar(field, true)", "numeric_list::numeric_input(field)"),
            ("a leaf uses only the scalar numeric reader even for a rejected nested field",
             "leaf_storage(Self::supported_type(field), nested,", "leaf_storage(Self::supported_type(field), false,"),
            ("a slice preserves the field and the scalar reader",
             "self.array.slice(offset, len)", "self.array.slice(0, len)"),
            ("a union reads the field and child for one tag at the corresponding offset",
             "let offset = union.value_offset(index);", "let offset = index;"),
            ("a union reads the field and child for one tag at the corresponding offset",
             "let tag = union.type_id(index);", "let tag = union.type_id(0);"),
            ("text is lent only from the validated UTF8 row",
             "array.as_string::<i32>().value(row)", "array.as_string::<i32>().value(index)"),
            ("bytes are lent only from the validated binary row",
             "array.as_binary::<i32>().value(row)", "array.as_binary::<i32>().value(index)"),
            ("a valid local second is checked at its own row and carries the refusal",
             "judges_row(counts_local_seconds(array.data_type()), array.is_valid(index))",
             "judges_row(counts_local_seconds(array.data_type()), false)"),
            ("a valid local second is checked at its own row and carries the refusal",
             "refusal(Entering::LocalTime { ticks, unit: TimeUnit::Second })",
             "refusal(Entering::LocalTime { ticks, unit: TimeUnit::Millisecond })"),
        ):
            self.check_rejected_replacements("scalar-list-reads", law, original, (mutant,))

    def test_key_range_constructors(self):
        for law, original, mutant in (
            ("new forwards both endpoints and maps only a failed check to invalid key range",
             "Self::checked(start, end)", "Self::checked(start, None)"),
            ("new forwards both endpoints and maps only a failed check to invalid key range",
             "rtdb_value::errors::INVALID_KEY_RANGE", "rtdb_value::errors::INVALID_VALUE"),
            ("bounded preserves the supplied end even when empty",
             "Self::new(start, Some(end))", "Self::new(start, None)"),
            ("the wire representation must pass through the same range constructor",
             'try_from = "KeyRangeFields"', 'from = "KeyRangeFields"'),
            ("the wire representation must pass through the same range constructor",
             "Self::new(fields.start, fields.end)", "Self::new(fields.start, None)"),
        ):
            self.check_rejected_replacements("key-range", law, original, (mutant,))

    def test_decimal_carrier_and_digit_handoffs(self):
        for law, original, mutant in (
            ("decimal storage reads both parameters and the physical width through dictionaries",
             "DataType::Dictionary(_, value) => decimal_parameters(value)", "DataType::Dictionary(_, _) => None"),
            ("decimal storage reads both parameters and the physical width through dictionaries",
             "Some((*p, *s, 256))", "Some((*p, *s, 128))"),
            ("decimal annotations are read against their own physical carrier before projecting scale",
             "annotated(precision, i32::from(stored_precision), step::fits_precision)",
             "annotated(precision, i32::from(stored_precision), step::fits_scale)"),
            ("decimal annotations are read against their own physical carrier before projecting scale",
             "map(|parameters| parameters.scale)", "map(|parameters| parameters.precision)"),
            ("a decimal annotation must parse in full and settle with its original spelling",
             "value.parse::<i32>()", "value.trim().parse::<i32>()"),
            ("a decimal annotation must parse in full and settle with its original spelling",
             "step::is_canonical(value.as_bytes(), parsed == 0)", "true"),
            ("decimal writes validate width and replace both reserved annotations without clearing other metadata",
             "metadata.remove(INTERNAL_DECIMAL_SCALE_KEY);", ""),
            ("decimal writes validate width and replace both reserved annotations without clearing other metadata",
             "precision, scale, parameters.bit_width)", "precision, scale, 128)"),
            ("decimal metadata failures retain their typed refusal and message",
             "rtdb_value::errors::DECIMAL_METADATA, message", "rtdb_value::errors::INVALID_VALUE, message"),
            ("decimal display passes the original sign and scale with the full written suffix",
             "write_decimal_digits(out, digits, negative, self.scale)", "write_decimal_digits(out, digits, false, self.scale)"),
            ("the next magnitude is written before the previous suffix and only the leading chunk is unpadded",
             "step::spell_chunk(digits, start, chunk, last)", "step::spell_chunk(digits, start, chunk, true)"),
            ("the next magnitude is written before the previous suffix and only the leading chunk is unpadded",
             "let divisor = arrow_buffer::i256::from(1_000_000_000_000_000_000i64);",
             "let divisor = arrow_buffer::i256::from(1_000_000_000i64);"),
        ):
            self.check_rejected_replacements("value-fields", law, original, (mutant,))

    def test_value_field_adapters(self):
        for law, original, mutant in (
            ("field names lend their UTF8 bytes and values expose their own head",
             "Self::Name(name) => Held::Utf8(name.as_bytes())", "Self::Name(name) => Held::Binary(name.as_bytes())"),
            ("owning an Arrow member keeps its kind and its contents",
             "Entry::Name(Cow::Owned(name.into_owned()))", "Entry::Name(Cow::Owned(String::new()))"),
            ("lists and sets count single members while maps and records count pairs",
             "pairs::members(fields.len())", "fields.len()"),
            ("a member uses the requested position and each field name precedes its child",
             "pairs::member(entries, at)", "pairs::member(entries, 0)"),
            ("a member uses the requested position and each field name precedes its child",
             "fields.get_index(field)", "fields.get_index(at)"),
            ("the traversal starts once on the borrowed value in a fresh table",
             "flat.push(Entry::Value(Cow::Borrowed(value)));", ""),
            ("each parent receives all its children and the root selects the last projected node",
             "opened_step::append_entry(&mut self.entries, entry, children)",
             "opened_step::append_entry(&mut self.entries, entry, Vec::new())"),
            ("each parent receives all its children and the root selects the last projected node",
             "members: children.clone()", "members: Vec::new()"),
            ("each parent receives all its children and the root selects the last projected node",
             "opened_step::root(nodes.len())", "opened_step::root(0)"),
            ("physical date admission preserves the day and the unit of both representations",
             "physical::encode(date.date().epoch_day(), date.unit())", "physical::encode(0, date.unit())"),
            ("physical date admission preserves the day and the unit of both representations",
             "Some(Value::DateMilli(millis))", "Some(Value::DateMilli(0))"),
            ("physical date admission preserves the day and the unit of both representations",
             "Some(Value::DateDay(days))", "Some(Value::DateDay(0))"),
            ("object admission reports the original date on range failure",
             "Anomaly::from_code(rtdb_value::errors::DATE_OUT_OF_RANGE,", "Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR,"),
            ("expression admission maps range failure to overflow",
             "Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR,", "Anomaly::from_code(rtdb_value::errors::DATE_OUT_OF_RANGE,"),
            ("require the original field under the record diagnostic", "step::required(field)", "step::required(None)"),
            ("the width check consumes exactly the supplied bytes", "fixed::<N>(bytes.as_ref())", "fixed::<N>(&[])"),
            ("uniqueness uses the original insertion verdict", "step::once(new)", "step::once(!new)"),
            ("record faults preserve the record code", "Anomaly::from_code(self.code.clone(),", "Anomaly::from_code(other,"),
            ("the publication prefix uses both origin and attempt", "self.attempt.as_bytes()", "Self::ARCHIVE.attempt.as_bytes()"),
            ("every database and partition uses the same ceiling and seconds then nanos",
             "position_step::cap(time.map(keyed), ceiling)", "position_step::cap(None, ceiling)"),
            ("both position displays forward the inner value",
             "impl fmt::Display for TxId {\n    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }",
             "impl fmt::Display for TxId {\n    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { 0.fmt(f) }"),
            ("lookup borrows the key assembled from this prefix and row",
             "row_key_into(prefix, id, key)", "row_key_into(id, prefix, key)"),
            ("binary32 parses the signed decimal directly once", "decimal_float_step::exponent(scale)", "scale"),
            ("binary64 preserves big endian signed bytes and scale",
             "BigInt::from_signed_bytes_be(coefficient), scale", "BigInt::from_signed_bytes_le(coefficient), scale"),
            ("binary64 widens the original fixed coefficient and scale", "BigInt::from(unscaled)", "BigInt::from(0)"),
        ):
            self.check_rejected_replacements("value-fields", law, original, (mutant,))

    def test_exact_sum_wide_adapters(self):
        for law, original, mutant in (
            ("bit length comes from the original number", "n.bits()", "n.bits() + 1"),
            ("shift by the requested number of bits", "n << by", "n >> by"),
            ("comparison includes equality and keeps operand order", "left >= right", "left > right"),
            ("narrow the quotient with its full digit count and lowest limb", "let whole = n / by;", "let whole = by / n;"),
            ("narrow the quotient with its full digit count and lowest limb", "limbs.len()", "1"),
            ("narrow the quotient with its full digit count and lowest limb", "limbs.next()", "limbs.nth(1)"),
            ("remainder keeps dividend and divisor in order", "n % by", "by % n"),
            ("BigUint reads all supplied digits in order", "BigUint::from_slice(halves)", "BigUint::from_slice(&halves[1..])"),
            ("the u128 constructor forwards the original four digits", "wide_step::halves(n)", "wide_step::halves(n >> 32)"),
        ):
            self.check_rejected_replacements("value-wide", law, original, (mutant,))

    def test_each_keyed_adapter_inherits_the_module_gate(self):
        law = "the collection adapters share one module gate and only the views are ghost gated"
        for method in (
            "fn get(&self, key: &K) -> Option<&V> { super::map_probe(self, key) }",
            "fn first_where<'a, T: Fn(&K, &V) -> bool>(&'a self, after: Option<&K>, through: Option<&K>, test: T) -> Option<(&'a K, &'a V)> {",
            "fn get(&self, key: &K) -> Option<&V> { super::lookup_named::<S, _, _, _>(key, |k| imbl::OrdMap::get(self, k)) }",
            "fn set(&mut self, key: K, made: V) { super::replace_named(key, made, |name, value| self.insert(name, value)); }",
            "fn take(&mut self, key: &K) -> Option<V> {",
            "fn holds(&self, item: &T) -> bool { super::probe_named(item, |k| super::holds_named(self, item, k)) }",
            "fn enter(&mut self, item: T) -> bool { super::enter_named(self, item) }",
            "fn leave(&mut self, item: &T) -> bool { super::probe_named(item, |k| super::leave_named(self, item, k)) }",
            "fn enter(&mut self, item: T) -> bool { super::enter_persistent(item, |name| self.insert(name)) }",
            "fn leave(&mut self, item: &T) -> bool { super::leave_persistent(item, |name| self.remove(name)) }",
            "fn none() -> Self { imbl::OrdSet::new() }",
            "fn is_none(&self) -> bool { self.is_empty() }",
        ):
            with self.subTest(method=method):
                self.check_rejected_replacements("keyed-adapters", law, method, (
                    f"#[cfg(not(verus_keep_ghost))]\n        {method}",
                    f"#[cfg(verus_keep_ghost)]\n        {method}",
                ))

    def test_keyed_adapter_forwarding(self):
        for law, original, mutant in (
            ("map lookup returns the held value at the requested key",
             "#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Tables<K, V>: Shown<K, V> {",
             "#[cfg(test)]\n#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Tables<K, V>: Shown<K, V> {"),
            ("replacement frames every other key",
             "#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Edited<K, V>: Tables<K, V> {",
             "#[cfg(test)]\n#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Edited<K, V>: Tables<K, V> {"),
            ("removal returns the old entry and frames every other key",
             "#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Rows<K, V>: Edited<K, V> {",
             "#[cfg(test)]\n#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Rows<K, V>: Edited<K, V> {"),
            ("a scan returns an eligible entry and rules out every earlier match",
             "#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Ascending<K: Ordered, V>: Tables<K, V> {",
             "#[cfg(test)]\n#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Ascending<K: Ordered, V>: Tables<K, V> {"),
            ("membership reports the queried item",
             "#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Asked<T>: Contained<T> {",
             "#[cfg(test)]\n#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Asked<T>: Contained<T> {"),
            ("set edits report displacement and preserve other members",
             "#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Members<T>: Contained<T> {",
             "#[cfg(test)]\n#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait Members<T>: Contained<T> {"),
            ("a new group is empty and nonempty groups witness a member",
             "#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait EmptyGroup<T>: Contained<T> + Sized {",
             "#[cfg(test)]\n#[cfg_attr(verus_keep_ghost, verus_verify)]\npub trait EmptyGroup<T>: Contained<T> + Sized {"),
            ("the adapters import the reviewed collection traits and range constructor",
             '/// alone and not of the maps that share its nodes.',
             '/// alone and not of the maps that share its nodes.\n#[cfg(test)]'),
            ("the collection adapters share one module gate and only the views are ghost gated",
             'vstd::prelude::verus! {', '#[cfg(test)]\n    vstd::prelude::verus! {'),
            ("the collection adapters share one module gate and only the views are ghost gated",
             'open spec fn held(&self, _key: K) -> Option<V> { None }',
             'open spec fn held(&self, _key: K) -> Option<V> { None }\n            fn get(&self, _: &K) -> Option<&V> { None }'),
            ("the collection adapters share one module gate and only the views are ghost gated",
             'fn get(&self, key: &K) -> Option<&V> { super::map_probe(self, key) }',
             'fn get(&self, key: &K) -> Option<&V> { super::map_probe(self, key) }\n        fn contains(&self, _: &K) -> bool { false }'),
            ("the collection adapters share one module gate and only the views are ghost gated",
             'fn is_none(&self) -> bool { self.is_empty() }',
             'fn is_none(&self) -> bool { self.is_empty() }\n        fn size(&self) -> usize { 0 }'),
            ("the collection adapters share one module gate and only the views are ghost gated",
             'impl<K: Ord, V> Tables<K, V> for BTreeMap<K, V> {',
             '#[cfg(verus_keep_ghost)]\n    impl<K: Ord, V> Tables<K, V> for BTreeMap<K, V> {'),
            ("the collection adapters share one module gate and only the views are ghost gated",
             'fn is_none(&self) -> bool { self.is_empty() }\n    }',
             'fn is_none(&self) -> bool { self.is_empty() }\n    }\n    use crate::other as imbl;'),
            ("the collection adapters share one module gate and only the views are ghost gated",
             'fn is_none(&self) -> bool { self.is_empty() }\n    }',
             'fn is_none(&self) -> bool { self.is_empty() }\n    }\n    impl<K, V> Tables<K, V> for Other<K, V> { fn get(&self, _: &K) -> Option<&V> { None } }'),
            ("lookup preserves absence and the borrowed payload",
             "Some(value) => Some(*value), None => None",
             "Some(value) => None, None => None"),
            ("the scan excludes the lower cut and includes the upper cut",
             "after matches Some(after) ==> after.below(&key)",
             "after matches Some(after) ==> after.below(&key) || key == *after"),
            ("the scan excludes the lower cut and includes the upper cut",
             "through matches Some(through) ==> key.below(through) || key == *through",
             "through matches Some(through) ==> key.below(through)"),
            ("a map edit changes only the named entry",
             "if other == table { made } else { held }",
             "if other == table { made } else { None }"),
            ("a member edit preserves unrelated probes",
             "(same && !removing) || (!same && prior)",
             "same && !removing"),
            ("the change bit compares prior and resulting membership",
             "current == !removing && changed == (prior != current)",
             "current == !removing && changed == current"),
            ("map lookup returns the held value at the requested key",
             "owned(out) == self.held(*key)", "true"),
            ("replacement frames every other key",
             "== (other == key && old(self).held(key) != Some(made)),", "== (other != key && old(self).held(key) != Some(made)),"),
            ("replacement frames every other key",
             "defined_entry(key, other, old(self).held(other), Some(made))", "None"),
            ("removal returns the old entry and frames every other key",
             "== (other == *key && out is Some),", "== (other != *key && out is Some),"),
            ("removal returns the old entry and frames every other key",
             "out == old(self).held(*key),", "true,"),
            ("removal returns the old entry and frames every other key",
             "defined_entry(*key, other, old(self).held(other), None)", "None"),
            ("a scan returns an eligible entry and rules out every earlier match",
             "&& between(after, through, *key) && test.ensures((key, value), true)", "&& true"),
            ("a scan returns an eligible entry and rules out every earlier match",
             "self.held(other) is Some && between(after, through, other) && other.below(key)",
             "self.held(other) is Some && between(after, through, other) && false"),
            ("a scan returns an eligible entry and rules out every earlier match",
             "None => forall|other: K| #[trigger] self.held(other) is Some && between(after, through, other)",
             "None => forall|other: K| #[trigger] self.held(other) is Some && false"),
            ("membership reports the queried item",
             "out == self.has(*item)", "true"),
            ("set edits report displacement and preserve other members",
             "== (other == *item && out),", "== (other != *item && out),"),
            ("set edits report displacement and preserve other members",
             "== (other == item && out),", "== (other != item && out),"),
            ("set edits report displacement and preserve other members",
             "out == !old(self).has(item),", "true,"),
            ("set edits report displacement and preserve other members",
             "out == old(self).has(*item),", "true,"),
            ("set edits report displacement and preserve other members",
             "edited_member(other == item, old(self).has(other), false)", "true"),
            ("set edits report displacement and preserve other members",
             "edited_member(other == *item, old(self).has(other), true)", "true"),
            ("a new group is empty and nonempty groups witness a member",
             "forall|item: T| !#[trigger] out.has(item)", "true"),
            ("a new group is empty and nonempty groups witness a member",
             "!out ==> exists|item: T| self.has(item),", "true,"),
            ("only the three proved key forms receive the erased marker",
             'impl<K: Ord, V> Shown<K, V> for super::BTreeMap<K, V> {}', 'impl<K: Ord, S, V> Shown<K, V> for super::BTreeMap<S, V> {}'),
            ("only the three proved key forms receive the erased marker",
             'impl<S, K, V> Shown<K, V> for imbl::OrdMap<S, V> {}', 'impl<K, V> Shown<K, V> for imbl::OrdMap<K, V> {}'),
            ("only the three proved key forms receive the erased marker",
             'impl<S: Ord, T: Stored<S>> Contained<T> for super::BTreeSet<S> {}', 'impl<S: Ord, T> Contained<T> for super::BTreeSet<S> {}'),
            ("only the three proved key forms receive the erased marker",
             'impl<S, T> Contained<T> for imbl::OrdSet<S> {}', 'impl<T> Contained<T> for imbl::OrdSet<T> {}'),
            ("only the three proved key forms receive the erased marker",
             'impl<A: Ordered, B: Ordered> Ordered for (A, B) {}', 'impl<A: Ordered, B> Ordered for (A, B) {}'),
            ("the adapters import the reviewed collection traits and range constructor",
             '#[path = "keyed/conversion.rs"]', '#[path = "keyed/other.rs"]'),
            ("the adapters import the reviewed collection traits and range constructor",
             '#[path = "keyed_step.rs"]', '#[path = "other_step.rs"]'),
            ("only the three proved key forms receive the erased marker",
             "ensures exists|item: Self| #[trigger] <Self as Stored<S>>::stored(item) == key;",
             "ensures true;"),
            ("only the three proved key forms receive the erased marker",
             "(<Self as Stored<S>>::stored(left) == <Self as Stored<S>>::stored(right)) == (left == right);",
             "left == right ==> <Self as Stored<S>>::stored(left) == <Self as Stored<S>>::stored(right);"),
            ("only the three proved key forms receive the erased marker",
             "forall|name: S| #[trigger] <T as Lent<S>>::lent(item, name) ==> name == <T as Stored<S>>::stored(item)",
             "false"),
            ("the adapters import the reviewed collection traits and range constructor",
             "pub type SharedMap<K, V> = imbl::OrdMap<K, V>;",
             "pub type SharedMap<K, V> = BTreeMap<K, V>;"),
            ("only the three proved key forms receive the erased marker",
             "pub trait Stored<S>: Sized + StoredForm<S> {}", "pub trait Stored<S>: Sized {}"),
            ("only the three proved key forms receive the erased marker",
             "pub trait Stored<S>: Sized + StoredForm<S> {}", "pub trait Stored<S>: StoredForm<S> {}"),
            ("only the three proved key forms receive the erased marker",
             "pub trait Stored<S>: Sized {", "pub trait Stored<S> {"),
            ("only the three proved key forms receive the erased marker",
             "impl<T: Clone> LentForm<T> for &T {}", "impl<T> LentForm<T> for &T {}"),
            ("only the three proved key forms receive the erased marker",
             "impl<A, T: Clone> LentForm<(A, T)> for (A, &T) {}", "impl<A, T> LentForm<(A, T)> for (A, &T) {}"),
            ("only the three proved key forms receive the erased marker",
             "pub trait Lent<S>: Stored<S> + LentForm<S> {}", "pub trait Lent<S>: Stored<S> {}"),
            ("only the three proved key forms receive the erased marker",
             "impl<S, T: LentForm<S>> Lent<S> for T {}", "impl<S, T: Stored<S>> Lent<S> for T {}"),
            ("only the three proved key forms receive the erased marker",
             "impl<T: Clone> Lent<T> for &T {", "impl<T> Lent<T> for &T {"),
            ("only the three proved key forms receive the erased marker",
             "impl<A, T: Clone> Lent<(A, T)> for (A, &T) {", "impl<A, T> Lent<(A, T)> for (A, &T) {"),
            ("only the three proved key forms receive the erased marker",
             "name.0 == self.0 && cloned::<T>(*self.1, name.1)", "cloned::<T>(*self.1, name.1)"),
            ("only the three proved key forms receive the erased marker",
             "pub use erased::{Contained, Lent, Ordered, Shown, Stored};", "pub use erased::{Contained, Lent, LentForm, Ordered, Shown, Stored};"),
            ("only the three proved key forms receive the erased marker",
             "pub use erased::{Contained, Lent, Ordered, Shown, Stored};", "pub use erased::{Contained, Lent, Ordered, Shown, Stored, StoredForm};"),
            ("key conversion stays private and requires a form that can be lent",
             "trait KeyOf<S>: Lent<S> {", "pub trait KeyOf<S>: Lent<S> {"),
            ("key conversion stays private and requires a form that can be lent",
             "trait KeyOf<S>: Lent<S> {", "trait KeyOf<S> {"),
            ("a borrowed key is lent directly and cloned only for storage", "{ f(*self) }", "{ f(&T::clone(*self)) }"),
            ("the borrowed key is cloned once", "{ T::clone(key) }", "{ T::clone(other) }"),
            ("a borrowed key is lent directly and cloned only for storage", "{ stored_key(self) }", "{ stored_key(other) }"),
            ("both pair conversions preserve the prefix and clone the same suffix",
             "f(&stored_pair(*self))", "f(&stored_pair(*other))"),
            ("both pair conversions preserve the prefix and clone the same suffix",
             "{ stored_pair(self) }", "{ stored_pair(other) }"),
            ("a pair preserves the prefix and clones only the suffix",
             "(key.0, stored_key(key.1))", "(other.0, stored_key(key.1))"),
            ("a pair preserves the prefix and clones only the suffix",
             "(key.0, stored_key(key.1))", "(key.0, stored_key(other.1))"),
            ("a crossed interval stops before opening the standard map range",
             "search_edges(after, through)?", "search_edges(None, through)?"),
            ("a crossed interval stops before opening the standard map range",
             "search_edges(after, through)?", "search_edges(after, None)?"),
            ("a crossed interval stops before opening the standard map range",
             "Some((bound(lower), bound(upper)))", "Some((bound(upper), bound(lower)))"),
            ("the lower edge excludes and the upper edge includes", "Bound::Excluded(key)", "Bound::Included(key)"),
            ("the lower edge excludes and the upper edge includes", "Bound::Included(key)", "Bound::Excluded(key)"),
            ("an owned key is lent and stored unchanged", "fn into_stored(self) -> T { self }", "fn into_stored(self) -> T { loop {} }"),
            ("an owned key is lent and stored unchanged", "{ f(self) }", "{ loop {} }"),
            ("the adapters import the reviewed collection traits and range constructor",
             "use keyed_step::bounds;", "use other_step::bounds;"),
            ("the adapters import the reviewed collection traits and range constructor",
             "use std::collections::{BTreeMap, BTreeSet};", "use other::{BTreeMap, BTreeSet};"),
            ("the adapters import the reviewed collection traits and range constructor",
             'verifier::external)]\nmod believed {', 'verifier::external)]\n#[cfg(test)]\nmod believed {'),
            ("the adapters import the reviewed collection traits and range constructor",
             "Ordered, Rows, Tables, bounds};", "Ordered, Rows, OtherTables as Tables, bounds};"),
            ("standard map reads and scans share the exact entry view",
             "if self@.contains_key(key) { Some(self@[key]) } else { None }", "None"),
            ("standard membership and edits use the stored name",
             "self@.contains(<T as Stored<S>>::stored(item))", "!self@.contains(<T as Stored<S>>::stored(item))"),
            ("the first passing entry is sought in ascending order",
             "impl<K: Ord + Ordered, V> Ascending<K, V> for BTreeMap<K, V> {",
             "#[cfg(test)]\n    impl<K: Ord + Ordered, V> Ascending<K, V> for BTreeMap<K, V> {"),
            ("the standard map reads exactly the requested key",
             "impl<K: Ord, V> Tables<K, V> for BTreeMap<K, V> {",
             "#[cfg(test)]\n    impl<K: Ord, V> Tables<K, V> for BTreeMap<K, V> {"),
            ("the persistent map borrows for lookup and owns the inserted key",
             "impl<S, K, V> Tables<K, V> for imbl::OrdMap<S, V>",
             "#[cfg(test)]\n    impl<S, K, V> Tables<K, V> for imbl::OrdMap<S, V>"),
            ("taking a persistent entry removes it and returns its value",
             "impl<K: Ord + Clone, V: Clone> Rows<K, V> for imbl::OrdMap<K, V> {",
             "#[cfg(test)]\n    impl<K: Ord + Clone, V: Clone> Rows<K, V> for imbl::OrdMap<K, V> {"),
            ("standard membership returns the result of the requested operation",
             "impl<S, T> Asked<T> for BTreeSet<S>",
             "#[cfg(test)]\n    impl<S, T> Asked<T> for BTreeSet<S>"),
            ("persistent membership distinguishes replacement from first insertion",
             "impl<S, T> Members<T> for imbl::OrdSet<S>",
             "#[cfg(test)]\n    impl<S, T> Members<T> for imbl::OrdSet<S>"),
            ("persistent group creation and emptiness use the same set",
             "impl<S, T> EmptyGroup<T> for imbl::OrdSet<S>",
             "#[cfg(test)]\n    impl<S, T> EmptyGroup<T> for imbl::OrdSet<S>"),
            ("the first passing entry is sought in ascending order",
             "first_in_bounds(bounds(after, through)", "first_in_bounds(bounds(through, after)"),
            ("the first passing entry is sought in ascending order",
             "range::<K, _>(range), test", "range::<K, _>(range).rev(), test"),
            ("the first passing entry is sought in ascending order",
             "range::<K, _>(range), test", "range::<K, _>(range), |_, _| true"),
            ("the first passing entry is sought in ascending order",
             "|range| self.range::<K, _>(range)", "|_| self.iter()"),
            ("the standard map reads exactly the requested key",
             "super::map_probe(self, key)", "self.range(..=key).next_back().map(|(_, v)| v)"),
            ("the standard map reads exactly the requested key", "super::map_probe(self, key)", "None"),
            ("the persistent map borrows for lookup and owns the inserted key", "imbl::OrdMap::get(self, k)", "None"),
            ("the persistent map borrows for lookup and owns the inserted key",
             "imbl::OrdMap::get(self, k)", "imbl::OrdMap::get(self, k).or_else(|| self.iter().next().map(|(_, v)| v))"),
            ("the persistent map borrows for lookup and owns the inserted key",
             "|name, value| self.insert(name, value)", "|name, value| self.clone().insert(name, value)"),
            ("the persistent map borrows for lookup and owns the inserted key", "super::replace_named(key, made, |name, value| self.insert(name, value));", ""),
            ("taking a persistent entry removes it and returns its value",
             "imbl::OrdMap::remove(self, k)", "imbl::OrdMap::remove(&mut self.clone(), k)"),
            ("taking a persistent entry removes it and returns its value",
             "imbl::OrdMap::remove(self, k)", "imbl::OrdMap::get(self, k).cloned()"),
            ("taking a persistent entry removes it and returns its value",
             "super::lookup_named::<K, K, _, _>(key, |k| imbl::OrdMap::remove(self, k))",
             "self.remove(key); None"),
            ("standard membership returns the result of the requested operation",
             "super::holds_named(self, item, k)", "!super::holds_named(self, item, k)"),
            ("standard membership returns the result of the requested operation",
             "super::holds_named(self, item, k)", "self.range(k..).next().is_some()"),
            ("standard membership returns the result of the requested operation",
             "super::enter_named(self, item)", "super::enter_named(self, item); !self.is_empty()"),
            ("standard membership returns the result of the requested operation",
             "super::leave_named(self, item, k)", "{ super::leave_named(self, item, k); self.is_empty() }"),
            ("standard membership returns the result of the requested operation",
             "super::enter_named(self, item)", "!super::enter_named(self, item)"),
            ("standard membership returns the result of the requested operation",
             "super::leave_named(self, item, k)", "super::holds_named(self, item, k)"),
            ("persistent group creation and emptiness use the same set",
             "where S: Ord + Clone, T: KeyOf<S> {\n        fn none() -> Self { imbl::OrdSet::new() }",
             "where S: Ord + Clone + Default, T: KeyOf<S> {\n        fn none() -> Self { imbl::OrdSet::unit(S::default()) }"),
            ("persistent membership distinguishes replacement from first insertion",
             "super::enter_persistent(item, |name| self.insert(name))", "!super::enter_persistent(item, |name| self.insert(name))"),
            ("persistent membership distinguishes replacement from first insertion",
             "super::leave_persistent(item, |name| self.remove(name))", "!super::leave_persistent(item, |name| self.remove(name))"),
            ("persistent membership distinguishes replacement from first insertion",
             "super::enter_persistent(item, |name| self.insert(name))",
             "super::enter_persistent(item, |name| self.clone().insert(name))"),
            ("persistent membership distinguishes replacement from first insertion",
             "super::leave_persistent(item, |name| self.remove(name))",
             "super::leave_persistent(item, |name| self.clone().remove(name))"),
            ("persistent group creation and emptiness use the same set",
             "fn none() -> Self { imbl::OrdSet::new() }", "fn none() -> Self { <Self as EmptyGroup<T>>::none() }"),
            ("persistent group creation and emptiness use the same set",
             "fn is_none(&self) -> bool { self.is_empty() }", "fn is_none(&self) -> bool { self.len() <= 1 }"),
            ("persistent group creation and emptiness use the same set",
             "fn is_none(&self) -> bool { self.is_empty() }", "fn is_none(&self) -> bool { true }"),
            ("map samples preserve both endpoints, the middle payload and the extent",
             "map.get(&1).copied(), map.get(&u32::MAX).copied()), map.len()",
             "map.get(&1).copied(), map.get(&1).copied()), map.len()"),
            ("map samples preserve both endpoints, the middle payload and the extent",
             "map.get(&u32::MAX).copied()), map.len(),",
             "map.get(&u32::MAX).copied()), 0,"),
            ("standard and persistent samples independently record all three members and the extent",
             "let tree_sample = |set: &BTreeSet<u32>| (\n            (set.contains(&0),",
             "let tree_sample = |set: &BTreeSet<u32>| (\n            (set.contains(&1),"),
            ("standard and persistent samples independently record all three members and the extent",
             "let sample = |set: &imbl::OrdSet<u32>| (\n            (set.contains(&0),",
             "let sample = |set: &imbl::OrdSet<u32>| (\n            (set.contains(&u32::MAX),"),
            ("the persistent write samples both sides of the owned replay",
             "for original in oracle::slot_cases() {\n            let entries = oracle::slot_keys().into_iter().filter_map(|k| oracle::ordered_seed(original, k));",
             "for original in oracle::slot_cases().into_iter().take(0) {\n            let entries = oracle::slot_keys().into_iter().filter_map(|k| oracle::ordered_seed(original, k));"),
            ("the persistent write samples both sides of the owned replay",
             "for value in [None, Some(0), Some(u32::MAX), None, None]", "for value in [None, None]"),
            ("the persistent write samples both sides of the owned replay",
             "tree.insert(key, v);", "tree.insert(key, 0);"),
            ("persistent removal observes a separate replay",
             "tree.remove(&key);\n                    }\n                    rows = oracle::slot_edit(rows, key, value);", "tree.remove(&key);\n                    }\n                    rows = original;"),
            ("the tree lookup samples the Tables adapter",
             "for probe in [0, 1, 2, u32::MAX] {\n                        assert!(oracle::tree_get_call", "for probe in oracle::slot_keys() {\n                        assert!(oracle::tree_get_call"),
            ("the scan reports the actual hit and predicate visit count",
             "for odd in [false, true] {\n                                assert!(oracle::first_where_call", "for odd in [false] {\n                                assert!(oracle::first_where_call"),
            ("the scan reports the actual hit and predicate visit count",
             "for through in oracle::slot_cuts() {\n                            for odd", "for through in [None] {\n                            for odd"),
            ("fresh persistent groups are created through both EmptyGroup implementations",
             "for original in oracle::slot_cases() {\n            let mut saved = <imbl::OrdSet", "for original in oracle::slot_cases().into_iter().take(0) {\n            let mut saved = <imbl::OrdSet"),
            ("both sets replay borrowed removal under the owned name",
             "for removing in [true, false, true]", "for removing in [true, true]"),
            ("both sets replay borrowed removal under the owned name",
             "if removing {\n                        assert!(oracle::leave_call", "if !removing {\n                        assert!(oracle::leave_call"),
            ("both sets replay borrowed insertion under the owned name",
             "} else {\n                        assert!(oracle::enter_call", "} else if item != 0 {\n                        assert!(oracle::enter_call"),
            ("standard membership probes both forms of the same item",
             "rows = oracle::slot_member_plan(rows, item, removing).0;\n                    for probe", "rows = oracle::slot_member_plan(original, item, removing).0;\n                    for probe"),
            ("the tree lookup samples the Tables adapter",
             "Tables::get(&tree, &k).copied(), tree.len()", "tree.get(&k).copied(), tree.len()"),
            ("persistent reads probe owned and borrowed names on both versions",
             "Tables::get(&live, &&k).copied(),", "Tables::get(&live, &k).copied(),"),
            ("both sets replay borrowed removal under the owned name",
             "(first.0, first.1, live.leave(&k), sample(&live)),\n                                (checkpoint, sample(&saved))",
             "(first.0, first.1, live.leave(&k), sample(&live)),\n                                (checkpoint, checkpoint)"),
            ("both sets replay borrowed insertion under the owned name",
             "(first.0, first.1, live.enter(k), sample(&live)),\n                                (checkpoint, sample(&saved))",
             "(first.0, first.1, live.enter(k), sample(&live)),\n                                (checkpoint, checkpoint)"),
            ("persistent removal observes a separate replay",
             "(taken, first, (checkpoint, sample(&saved)), replay, sample(&live))",
             "(taken, first, (checkpoint, checkpoint), replay, sample(&live))"),
            ("the persistent write samples both sides of the owned replay",
             "(first, (checkpoint, sample(&saved)), sample(&live))",
             "(first, (checkpoint, checkpoint), sample(&live))"),
            ("the persistent write samples both sides of the owned replay",
             "Edited::set(&mut live, k, made);", "Edited::set(&mut live, &k, made);"),
            ("persistent removal observes a separate replay",
             "let replay = Rows::take(&mut live, &k);", "let replay = taken;"),
            ("the scan reports the actual hit and predicate visit count",
             "(oracle::copy_hit(hit), visits.get())", "(oracle::copy_hit(hit), 0)"),
            ("standard membership probes both forms of the same item",
             "local.holds(&k), local.holds(&&k), local.len()", "local.holds(&k), local.holds(&k), local.len()"),
            ("both sets replay borrowed insertion under the owned name",
             "local.enter(k), tree_sample(&local)", "false, tree_sample(&local)"),
            ("both sets replay borrowed insertion under the owned name",
             "live.enter(&k), sample(&live)", "live.enter(k), sample(&live)"),
            ("both sets replay borrowed removal under the owned name",
             "local.leave(&&k), tree_sample(&local)", "local.leave(&k), tree_sample(&local)"),
            ("both sets replay borrowed removal under the owned name",
             "live.leave(&k), sample(&live)", "false, sample(&live)"),
            ("fresh persistent groups are created through both EmptyGroup implementations",
             "sample(&<imbl::OrdSet<u32> as EmptyGroup<u32>>::none())", "sample(&saved)"),
            ("emptiness is inspected independently on the live and saved groups",
             "EmptyGroup::<&u32>::is_none(&saved), EmptyGroup::<u32>::is_none(&saved)", "EmptyGroup::<&u32>::is_none(&live), EmptyGroup::<u32>::is_none(&live)"),
            ("map samples preserve both endpoints, the middle payload and the extent",
             "#[test]\n    fn adapter_calls_follow",
             "#[ignore]\n    #[test]\n    fn adapter_calls_follow"),
            ("standard and persistent samples independently record all three members and the extent",
             "#[test]\n    fn borrowed_member_calls",
             "#[ignore]\n    #[test]\n    fn borrowed_member_calls"),
            ("the tree lookup samples the Tables adapter",
             "rows = oracle::slot_edit(rows, key, value);\n                    for probe",
             "rows = oracle::slot_edit(rows, key, value);\n                    continue;\n                    for probe"),
            ("persistent reads probe owned and borrowed names on both versions",
             "assert!(oracle::shared_get_call(rows, original, probe",
             "break;\n                        assert!(oracle::shared_get_call(rows, original, probe"),
            ("persistent removal observes a separate replay",
             "tree.insert(key, v);\n                    } else {\n                        assert!(oracle::shared_take_call",
             "tree.insert(key, v);\n                        continue;\n                    } else {\n                        assert!(oracle::shared_take_call"),
            ("the scan reports the actual hit and predicate visit count",
             "for after in oracle::slot_cuts() {\n                        for through in oracle::slot_cuts() {\n                            for odd in [false, true] {",
             "continue;\n                    for after in oracle::slot_cuts() {\n                        for through in oracle::slot_cuts() {\n                            for odd in [false, true] {"),
            ("both sets replay borrowed removal under the owned name",
             "saved.insert(item);\n                    local.insert(item);",
             "saved.insert(item);\n                    local.insert(0);"),
            ("emptiness is inspected independently on the live and saved groups",
             "assert!(oracle::is_none_call(rows, original, || (",
             "continue;\n                    assert!(oracle::is_none_call(rows, original, || ("),
            ("standard membership probes both forms of the same item",
             "}).0);\n                    }\n                    rows = oracle::slot_member_plan(rows, item, removing).0;",
             "}).0);\n                        continue;\n                    }\n                    rows = oracle::slot_member_plan(rows, item, removing).0;"),
            ("both sets replay borrowed insertion under the owned name",
             "}).0);\n                    } else {\n                        assert!(oracle::enter_call",
             "}).0);\n                        continue;\n                    } else {\n                        assert!(oracle::enter_call"),
            ("the persistent write samples both sides of the owned replay",
             "oracle::ordered_seed(original, k)", "oracle::ordered_seed(original, 0)"),
            ("fresh persistent groups are created through both EmptyGroup implementations",
             "let mut saved = <imbl::OrdSet<u32> as EmptyGroup<&u32>>::none();\n            assert!(oracle::none_call",
             "let mut saved = <imbl::OrdSet<u32> as EmptyGroup<u32>>::none();\n            assert!(oracle::none_call"),
        ):
            self.check_rejected_replacements("keyed-adapters", law, original, (mutant,))

    def test_pinned_futures_and_request_leases(self):
        for law, original, mutant in (
            ("a future is made once and pinned without polling", "Box::pin(make())", "Box::new(make())"),
            ("the given receiver is passed directly to the pinned future", "Box::pin(make(receiver))", "Box::pin(make(other))"),
            ("a request leases exactly the database admitted by the governor", "self.slots().take(database)", "self.slots().take(other)"),
            ("a request leases exactly the database admitted by the governor", "Err(refusal(refused, database))", "Err(refusal(Refused::Full, database))"),
            ("dropping a request returns its own database slot once", "self.governor.slots().give_back(self.database);", ""),
            ("slot exhaustion reports the connections overload and preserves the refusal reason",
             "Anomaly::overloaded(Overload::Connections, match refused", "Anomaly::overloaded(Overload::IoLane, match refused"),
        ):
            self.check_rejected_replacements("budget-counters", law, original, (mutant,))

    def test_arena_chunk_placement_and_retry(self):
        for law, original, mutant in (
            ("initialization exposes exactly the array reserved by the arena",
             "Layout::array::<T>(count)", "Layout::array::<T>(1)"),
            ("initialization exposes exactly the array reserved by the arena",
             "self.alloc_layout(layout)?", "self.alloc_layout(Layout::new::<T>())?"),
            ("initialization exposes exactly the array reserved by the arena",
             "NonNull::slice_from_raw_parts(ptr, count)", "NonNull::slice_from_raw_parts(ptr, layout.size())"),
            ("initialization exposes exactly the array reserved by the arena",
             "#[forbid(unsafe_code)]\n            let mut range", "let mut range"),
            ("initialization exposes exactly the array reserved by the arena",
             "init(slots)", "init(&mut slots[..0])"),
            ("only the checked empty address bypasses the newest chunk",
             "arena_step::empty_address(layout.size(), layout.align())", "arena_step::empty_address(0, layout.align())"),
            ("only the checked empty address bypasses the newest chunk",
             "std::ptr::without_provenance_mut(address)", "std::ptr::without_provenance_mut(1)"),
            ("only the checked empty address bypasses the newest chunk",
             "state.bump(layout)", "None"),
            ("an existing chunk counts the payload only after placement succeeds",
             "arena_step::counted(self.allocated_bytes, layout.size())", "arena_step::counted(self.allocated_bytes, layout.align())"),
            ("a new chunk counts its actual capacity and advances the plan only after insertion",
             "let bytes = chunk.layout.size();", "let bytes = self.next_chunk_bytes;"),
            ("a new chunk counts its actual capacity and advances the plan only after insertion",
             "try_push(&mut self.chunks, chunk)?;", "let _ = try_push(&mut self.chunks, chunk);"),
            ("chunk placement commits the checked end and returns the checked offset",
             "self.used = end;", "self.used = offset;"),
            ("chunk placement commits the checked end and returns the checked offset",
             "self.ptr.as_ptr().wrapping_add(offset)", "self.ptr.as_ptr().wrapping_add(end)"),
            ("the arena installs a new chunk before counting its first value",
             "state.add(chunk)?;", "drop(chunk);"),
            ("chunk retry keeps the layout and credit and takes only the approved size",
             "chunk.is_err(), wanted, needed", "chunk.is_ok(), wanted, needed"),
            ("chunk retry keeps the layout and credit and takes only the approved size",
             "Chunk::new(retry, layout.align(),", "Chunk::new(wanted, layout.align(),"),
            ("chunk retry keeps the layout and credit and takes only the approved size",
             "Chunk::new(retry, layout.align(),", "Chunk::new(retry, 1,"),
        ):
            self.check_rejected_replacements("budget-counters", law, original, (mutant,))

    def test_allocation_scope_debt(self):
        for law, original, mutant in (
            ("a fresh scope opens a credit on the supplied budget",
             "Credit::new(memory)", "Credit::new(other)"),
            ("a sized scope forwards its entire chunk",
             "Credit::with_chunk(memory, chunk_bytes)", "Credit::with_chunk(memory, 0)"),
            ("a funded arena draws on the same credit",
             "FundedArena::from_scope(self)", "FundedArena::from_scope(other)"),
            ("a funded arena draws on the same credit",
             "Self::new(scope.credit().clone())", "Self::new(other)"),
            ("scratch uses a separate credit on the same budget and chunk size",
             "Credit::with_chunk(self.credit.budget(), self.credit.chunk_bytes())", "self.credit.clone()"),
            ("transfer consumes the debt before handing the credit to its next owner",
             "credit.into_or_split_reservation(direct)?", "credit.into_or_split_reservation(0)?"),
            ("reset releases the taken amount before flushing unused credit",
             "self.credit.release(released);", ""),
            ("the handoff installs the remaining debt under the same lock", "*direct = left;", "*direct = taken;"),
            ("the handoff installs the remaining debt under the same lock", "Ok(taken)", "Ok(left)"),
            ("only a successful charge updates the checked debt",
             "step::owed_with(*direct, bytes)", "step::owed_with(0, bytes)"),
            ("only a successful charge updates the checked debt",
             "self.credit.charge(bytes)?;\n        *direct = next;", "*direct = next;\n        self.credit.charge(bytes)?;"),
            ("dropping a scope releases only the debt still owed",
             "if step::owes_release(direct)", "if !step::owes_release(direct)"),
            ("a poisoned scope names the scope error",
             "crate::errors::ALLOCATION_SCOPE", "crate::errors::ALLOCATION_OVERFLOW"),
            ("a size overflow names the address space error",
             "crate::errors::ALLOCATION_OVERFLOW", "crate::errors::ALLOCATION_SCOPE"),
            ("the checked sum forwards both sizes and the overflow refusal", ".plus(right)", ".plus(left)"),
            ("the checked product forwards the size and factor and the overflow refusal", ".times(factor)", ".plus(factor)"),
        ):
            self.check_rejected_replacements("budget-counters", law, original, (mutant,))

    def test_owner_need_and_disclosure(self):
        for law, original, mutant in (
            ("a refusal reports the demand of its own reservation",
             "self.owner_need(refusal, held)", "self.owner_need(refusal, 0)"),
            ("the walk supplies only exclusive read balances at each level",
             "current.state.one_read.then(|| current.used_bytes())", "Some(current.used_bytes())"),
            ("the walk supplies only exclusive read balances at each level",
             "current.limit, read, refusal.bytes", "current.limit, read, 0"),
            ("the shortfall report adds both sizes only above the ceiling",
             "!memory_step::exceeds_ceiling(needed, allowed)", "false"),
            ("the two unsigned size fields are read together in demand order",
             "size(NEEDED).zip(size(ALLOWED))", "size(ALLOWED).zip(size(NEEDED))"),
            ("a write keeps its prior use status and publishes no sizes", "ended.in_place_of(&error)", "ended"),
            ("only a detailed read refusal formats or attaches sizes",
             "sizes(&error), sees_every_row)", "sizes(&error), true)"),
            ("only a detailed read refusal formats or attaches sizes",
             "ReadRefusal::Scoped => Anomaly::from_code(READ_OVER_MEMORY,",
             "ReadRefusal::Scoped => Anomaly::from_code(MEMORY_BUDGET_EXCEEDED,"),
        ):
            self.check_rejected_replacements("budget-counters", law, original, (mutant,))

    def test_traffic_gate_permits(self):
        for law, original, mutant in (
            ("the three lowercase lane names have the widths used by the parser law",
             'pub const BULK: &str = "bulk";', 'pub const BULK: &str = "Bulk";'),
            ("lane parsing preserves every raw byte and the order of the three wire labels",
             "lanes::parse_label(raw.as_bytes(),", "lanes::parse_label(raw.trim().as_bytes(),"),
            ("lane parsing preserves every raw byte and the order of the three wire labels",
             "INTERACTIVE.as_bytes(), BULK.as_bytes()", "BULK.as_bytes(), INTERACTIVE.as_bytes()"),
            ("the displayed lane uses the same canonical spelling",
             "Self::Bulk => BULK,", "Self::Bulk => INTERACTIVE,"),
            ("the displayed lane uses the same canonical spelling",
             "f.write_str(self.as_str())", "f.write_str(BULK)"),
            ("a lane permit belongs to the gate and lane admitted under the lock",
             "self.lanes().take(lane)", "self.lanes().take(TrafficLane::Interactive)"),
            ("a lane permit belongs to the gate and lane admitted under the lock",
             "LanePermit { gate: Arc::clone(self), lane }", "LanePermit { gate: Arc::clone(self), lane: TrafficLane::Bulk }"),
            ("a lane permit belongs to the gate and lane admitted under the lock",
             'Exhausted::Gate => format!("The {lane} concurrency budget is exhausted")',
             'Exhausted::Gate => format!("The {lane} traffic lane concurrency budget is exhausted")'),
            ("dropping a permit returns exactly its lane to its gate",
             "self.gate.lanes().give_back(self.lane);", "self.gate.lanes().give_back(TrafficLane::Bulk);"),
            ("the snapshot reads all lanes from one guard",
             "{ self.lanes().used() }", "{ self.lanes().used(); self.lanes().used() }"),
        ):
            self.check_rejected_replacements("budget-counters", law, original, (mutant,))

    def test_cache_charges_stay_with_their_keys(self):
        for law, original, mutant in (
            ("compaction applies the ascending rank to the same entry in both indexes",
             "compact_to(self.next, self.order.len())", "compact_to(self.next, 0)"),
            ("compaction applies the ascending rank to the same entry in both indexes",
             "into_values().enumerate()", "into_values().rev().enumerate()"),
            ("compaction applies the ascending rank to the same entry in both indexes",
             "*age = next_age(rank as u128);", "*age = next_age(base);"),
            ("compaction applies the ascending rank to the same entry in both indexes",
             "self.next = base;", "self.next = 0;"),
            ("a hit moves the requested entry from its own age to the next available one",
             "self.compact_ages();\n        let (value, age, _)", "let (value, age, _)"),
            ("a hit moves the requested entry from its own age to the next available one",
             "self.order.remove(age)?", "self.order.remove(&self.next)?"),
            ("a hit moves the requested entry from its own age to the next available one",
             "*age = self.next;", "*age = 0;"),
            ("cache eviction checks the admitted weight and removes the oldest entry",
             "self.remove(&key);", ""),
            ("cache insertion records the same charge it adds to the total",
             "self.compact_ages();\n        self.next = next_age(self.next);", "self.next = next_age(self.next);"),
            ("cache removal releases the age and charge stored with that key",
             "self.order.remove(&age);", "self.order.remove(&self.next);"),
            ("cache retention releases exactly the rejected entries and their ages",
             "used_without(self.used, *weight)", "used_without(self.used, 0)"),
            ("cache retention releases exactly the rejected entries and their ages",
             "if keep(key, value)", "if !keep(key, value)"),
            ("cache eviction checks the admitted weight and removes the oldest entry",
             "self.order.pop_first()", "self.order.pop_last()"),
            ("cache eviction checks the admitted weight and removes the oldest entry",
             "insertion(self.used, weight, self.capacity)", "insertion(self.used, 0, self.capacity)"),
            ("cache eviction checks the admitted weight and removes the oldest entry",
             "insertion(self.used, weight, self.capacity)", "insertion(0, weight, self.capacity)"),
            ("cache eviction checks the admitted weight and removes the oldest entry",
             "used_without(self.used, removed)", "used_without(self.used, weight)"),
            ("cache eviction checks the admitted weight and removes the oldest entry",
             "Insertion::TooHeavy => return,", "Insertion::TooHeavy => continue,"),
            ("cache insertion records the same charge it adds to the total",
             "break (charged, total)", "break (weight, total)"),
            ("cache insertion records the same charge it adds to the total",
             "(value, self.next, charged)", "(value, self.next, weight)"),
            ("cache insertion records the same charge it adds to the total",
             "self.used = total;", "self.used = 0;"),
        ):
            self.check_rejected_replacements("budget-counters", law, original, (mutant,))

    def test_budget_holder_places(self):
        for law, original, mutant in (
            ("shared and sole holders start empty with their own limit", "each: holder_limit(total)", "each: total"),
            ("shared and sole holders start empty with their own limit", "each: total }", "each: holder_limit(total) }"),
            ("only a granted place updates the holder under the lock",
             "take_place(used.get(&holder).copied(), self.each)?", "take_place(None, self.each)?"),
            ("only a granted place updates the holder under the lock", "used.insert(holder.clone(), next);", ""),
            ("dropping a place applies the returned count to its own holder", "*held = left,", "*held = *held,"),
            ("dropping a place applies the returned count to its own holder", "used.remove(&self.holder);", ""),
        ):
            self.check_rejected_replacements("budget-counters", law, original, (mutant,))

    def test_reservation_balances_reach_the_counter_chain(self):
        for law, original, mutant in (
            ("counter reads start from the requested level's current usage",
             "level.state.used_bytes.load(Ordering::Relaxed)", "level.state.peak_bytes.load(Ordering::Relaxed)"),
            ("each account passes its own balance to the counter chain",
             "levels::account(self, journal(), held)", "levels::account(self, journal(), 0)"),
            ("reservation admission starts empty and returns that same charged balance",
             "held.extend(bytes, &mut self.account(0))", "held.extend(0, &mut self.account(0))"),
            ("reservation admission starts empty and returns that same charged balance",
             "Ok(MemoryReservation { budget: Arc::clone(self), held,", "Ok(MemoryReservation { budget: Arc::clone(self), held: Held::nothing(),"),
            ("reserve reports a failed lease with no prior balance",
             "self.lease(bytes).map(Arc::new).map_err(|refusal| self.refused(refusal, 0))",
             "self.lease(bytes).map(Arc::new).map_err(|refusal| self.refused(refusal, bytes))"),
            ("optional admission discards only the failure of the requested lease",
             "self.lease(bytes).map(Arc::new).ok()", "self.lease(0).map(Arc::new).ok()"),
            ("a backed lease includes all pointer slots and retains the original backing",
             "combined_backing_bytes(bytes, backing.len(),", "combined_backing_bytes(bytes, 0,"),
            ("a backed lease includes all pointer slots and retains the original backing",
             "lease.backing = backing.collect();", "lease.backing = backing.skip(1).collect();"),
            ("a split keeps the same budget and carries only the independent charge",
             "let held = self.held.split(bytes)", "let held = self.held.split(0)"),
            ("a split keeps the same budget and carries only the independent charge",
             "budget: Arc::clone(&self.budget), held, backing: Box::default()",
             "budget: self.budget.scope(), held, backing: Box::default()"),
            ("absorption checks the source backing and budget identity before moving the charge to the receiver",
             "Arc::ptr_eq(&self.budget, &other.budget)", "Arc::ptr_eq(&self.budget, &self.budget)"),
            ("absorption checks the source backing and budget identity before moving the charge to the receiver",
             "other.backing.is_empty()", "self.backing.is_empty()"),
            ("absorption checks the source backing and budget identity before moving the charge to the receiver",
             "transfer::move_charge(&mut self.held, &mut other.held,", "transfer::move_charge(&mut other.held, &mut self.held,"),
            ("absorption checks the source backing and budget identity before moving the charge to the receiver",
             "crate::errors::RESERVATION_BACKING,", "crate::errors::RESERVATION_BUDGET,"),
            ("extension adds the request to the current reservation on its own budget",
             "self.held.extend(more, &mut self.budget.account(self.held.bytes()))",
             "self.held.extend(more, &mut self.budget.account(0))"),
            ("coverage passes the minimum and existing balance without shrinking",
             "self.held.cover(bytes,", "self.held.settle(bytes,"),
            ("settlement uses an exact target and the reservation's actual prior balance",
             "self.held.settle(bytes,", "self.held.cover(bytes,"),
            ("a dropped reservation returns its entire remaining charge to its budget",
             "self.keep(0);", "self.keep(self.held.bytes());"),
            ("a dropped prepaid region returns its final funding to the payer once",
             "self.payer.account(bytes).give_back(bytes);", "self.payer.account(bytes).give_back(0);"),
        ):
            self.check_rejected_replacements("budget-counters", law, original, (mutant,))

    def test_budget_counter_forwarding(self):
        for law, original, mutant in (
            ("journal exchange uses the two reported counts",
             "self.io.raise(level, from, to)?;", "self.io.raise(level, to, from)?;"),
            ("journal subtraction reads the full release",
             "let before = self.io.lower(level, bytes);", "let before = self.io.lower(level, 0);"),
            ("journal tenant admission uses the full charge",
             "let granted = self.io.grant(level, share, bytes);", "let granted = self.io.grant(level, share, 0);"),
            ("journal tenant release returns the full charge",
             "self.io.give_share(level, share, bytes);", "self.io.give_share(level, share, 0);"),
            ("journal overdraft admission uses the full charge",
             "self.io.hold(level, excess, bytes)?;", "self.io.hold(level, excess, 0)?;"),
            ("journal overdraft repayment uses the full release",
             "let paid = self.io.repay(level, excess, bytes);", "let paid = self.io.repay(level, excess, 0);"),
            ("journal lease inspection forwards the settlement request",
             "let opened = self.io.lease_of(level, lease, settle);", "let opened = self.io.lease_of(level, lease, false);"),
            ("journal lease update forwards the new funding",
             "self.io.set_lease(level, lease, bytes);", "self.io.set_lease(level, lease, 0);"),
            ("raise propagates a failed exchange before updating the peak",
             "compare_exchange_weak(from, to, Ordering::AcqRel, Ordering::Relaxed)?;",
             "compare_exchange_weak(from, from, Ordering::AcqRel, Ordering::Relaxed)?;"),
            ("lower returns the count before subtracting the requested bytes",
             "used_bytes.fetch_sub(bytes, Ordering::AcqRel)", "used_bytes.fetch_sub(0, Ordering::AcqRel)"),
            ("share admission and release forward the same quantity", "share.admit(bytes)", "share.admit(0)"),
            ("share admission and release forward the same quantity", "share.release(bytes)", "share.release(0)"),
            ("overdraft waits for a turn before charging the locked excess",
             "Err(overdraft::Refused::Lent) => Err(Denied::Lent { level, bytes })", "Err(overdraft::Refused::Lent) => Ok(())"),
            ("overdraft waits for a turn before charging the locked excess",
             "overdraft::needs_turn(*balance, bytes, turn.is_some())", "overdraft::needs_turn(0, bytes, turn.is_some())"),
            ("overdraft waits for a turn before charging the locked excess",
             "overdraft::hold(balance, bytes, turn, acquired)", "overdraft::hold(balance, 0, turn, acquired)"),
            ("overdraft waits for a turn before charging the locked excess",
             "Err(overdraft::Refused::TooLarge) => Err(Denied::TooLarge { level, bytes })",
             "Err(overdraft::Refused::TooLarge) => Err(Denied::Lent { level, bytes })"),
            ("repayment takes only the excess and checks the turn on the remaining balance",
             "overdraft::repay(balance, bytes, turn, *keeps_turn)", "overdraft::repay(balance, bytes, turn, false)"),
            ("lease inspection returns the open guard and updates use that guard", "lease.open(settle)", "lease.open(false)"),
            ("lease inspection returns the open guard and updates use that guard", "lease.record(bytes)", "lease.record(0)"),
            ("available memory reads settlement without settling the grant", "lease.open(false).0", "lease.open(true).0"),
            ("a fixed grant supplies only its bytes and a reclaimable grant returns the inspected lock",
             "(Opened::Fixed, lease.bytes())", "(Opened::Fixed, 0)"),
            ("a fixed grant supplies only its bytes and a reclaimable grant returns the inspected lock",
             "guard.inspect(settle)", "guard.inspect(false)"),
            ("a fixed grant supplies only its bytes and a reclaimable grant returns the inspected lock",
             "opened_funding(guard, state)", "opened_funding(guard, (true, state.1))"),
            ("admission passes the database and root counts under the pool lock",
             "self.database, bytes, root.limit_bytes()", "self.database, 0, root.limit_bytes()"),
            ("availability reads both root counts under the same pool lock",
             "share_step::available(&shares, self.database, root.limit_bytes(), root.used_bytes())",
             "share_step::available(&shares, self.database, root.limit_bytes(), 0)"),
            ("the share reported by the pool uses its own root limit",
             "share_bytes(self.root.limit_bytes())", "share_bytes(self.root.used_bytes())"),
            ("tenant budgets keep the share of the requested database in that pool",
             "self.root.scope_with_share(TenantShare::of(self, database))", "self.root.scope()"),
            ("opening and dropping a tenant changes only its own membership",
             "pool.shares().enter(database);", ""),
            ("opening and dropping a tenant changes only its own membership",
             "self.pool.shares().leave(self.database);", ""),
            ("each release returns the original bytes to its own tenant",
             "share_step::give_back(&mut self.pool.shares(), self.database, bytes)",
             "share_step::give_back(&mut self.pool.shares(), self.database, 0)"),
        ):
            self.check_rejected_replacements("budget-counters", law, original, (mutant,))

    def test_cancellation_polls_and_checks_each_world_at_its_own_cut(self):
        for law, original, mutant in (
            ("the cut checks its budget before polling and consumes a wait only on pending",
             "cancel_step::drop_now(left)", "cancel_step::drop_now(0)"),
            ("the cut checks its budget before polling and consumes a wait only on pending",
             "left = next;", "left = waits;"),
            ("the sweep checks each fresh world and its cut before returning the count or advancing",
             "cut.completed(waits)", "cut.completed(0)"),
            ("the sweep checks each fresh world and its cut before returning the count or advancing",
             "check(made, cut).await;", "if completed.is_none() { check(made, cut).await; }"),
        ):
            self.check_rejected_replacements("host-effects", law, original, (mutant,))

    def test_effect_labels_state_limits_and_public_errors(self):
        for law, original, mutant in (
            ("a rendered set keeps the supplied item order", 'items.join(", ")', 'items.join("")'),
            ("a rendered string checks every byte before enclosing the original in quotes",
             "self.bytes().all(tla_step::label_byte)", "self.bytes().any(tla_step::label_byte)"),
            ("a borrowed label delegates directly to the underlying value", "(**self).tla()", "String::new()"),
            ("a newly reached actor state checks the resulting population before enqueueing",
             "tla_step::within_limit(reached.len(), limit)", "tla_step::within_limit(0, limit)"),
            ("exclusive numbering checks capacity before enqueueing and uses the same population",
             "tla_step::room_for_state(count, limit)", "tla_step::within_limit(count, limit)"),
            ("exclusive numbering checks capacity before enqueueing and uses the same population",
             "tla_step::next_number(count)", "count"),
            ("certificate expiry uses the host lag and falls back to the earliest reading",
             "certificate_end_step::earlier(not_after.as_micros(), DEFAULT_MAX_BEHIND_US)", "Some(not_after.as_micros())"),
            ("certificate expiry uses the host lag and falls back to the earliest reading",
             "certificate_end_step::expiry(cutoff, i64::MIN)", "certificate_end_step::expiry(cutoff, 0)"),
            ("the advertised host lag uses the same microsecond bound",
             "Duration::from_micros(DEFAULT_MAX_BEHIND_US)", "Duration::from_secs(0)"),
            ("a query instant uses both parts of the supplied wall reading",
             "Instant::new(seconds, nanos)", "Instant::new(seconds, 0)"),
            ("entropy failure preserves the typed code and public message",
             "errors_step::entropy_message()", '""'),
            ("the task refusal passes only the panic flag",
             "effects_step::stop_message(error.is_panic())", "effects_step::stop_message(true)"),
        ):
            self.check_rejected_replacements("host-effects", law, original, (mutant,))

    def test_simulated_turns_use_the_selected_session_rates_and_events(self):
        for law, original, mutant in (
            ("disabled link faults leave the next draw untouched",
             "if link::needs_draw(chance)", "if true"),
            ("only a connected session draws request loss then answer loss before dispatch",
             "request_lost: self.happens(link.lost_request)", "request_lost: self.happens(link.lost_answer)"),
            ("a missed call records the dispatch failure and returns before work",
             "return Err(error);", "return Err(Lost::Unreachable);"),
            ("executed calls record the observed head and any power loss before waking followers and delivering",
             "link::observed(call, reply, version)", "link::observed(call, reply, None)"),
            ("initial creation completes before disk faults and the open event",
             "machine.open(WhenAbsent::Create)?", "machine.open(WhenAbsent::Refuse)?"),
            ("the disk receives the installed rates before the profile event under the same lock",
             "self.machine.disk.set_faults(rates);", "self.machine.disk.set_faults(DiskFaults::NONE);"),
            ("restart detaches the old session and restores faults even when reopening fails",
             "state.running = None;", ""),
            ("the follower marks the turn before looking and waits only after a pending look",
             "turned.mark_unchanged();", ""),
            ("the sleeper map splits at the installed boundary and wakes after unlocking",
             "line.sleepers.split_off(&boundary)", "line.sleepers.split_off(&(to, 0))"),
            ("maintenance records even a rejected attempt before checking power and waking followers",
             "work.map_err(SimError::Failed), SimError::ClockHeldBack, version", "work.map_err(SimError::Failed), SimError::Down, version"),
            ("the head comes from the same session after work",
             "session.head().ok().map(|cut| cut.basis.version().0)", "None"),
            ("only the power event from the current disk reading is recorded",
             "power_effect(&mut state.running, self.disk.lost_power())", "power_effect(&mut state.running, false)"),
            ("cleanup runs under forced power loss and the configured rates govern the disk crash",
             "machine.disk.set_faults(profile.at_crash().on_disk());", "machine.disk.set_faults(profile.on_disk());"),
            ("only uncertain loss marks prior use unknown on the anomaly",
             ".with_prior_use_unknown()", ""),
            ("submission uncertainty uses the same loss decision as the anomaly",
             "Self::NotApplied(lost.into())", "Self::Unknown(lost.into())"),
            ("only a retryable schema wait advances the virtual clock",
             "if retry { self.machine.pass(pause); }", "self.machine.pass(pause);"),
            ("pin names use one little-endian caller draw",
             "u128::from_le_bytes(self.machine.draw()?)", "u128::from_be_bytes(self.machine.draw()?)"),
            ("placement sends the supplied pin over the link",
             "self.ask(Call::Pin,", "self.ask(Call::Unpin,"),
            ("release sends the supplied pin ID over the link",
             "session.release(id)", "session.release(0)"),
            ("drop polls release once for the same pin",
             "now(self.release(id))", "now(self.release(0))"),
            ("registration uses the current deadline and preserves the pending seat",
             "self.seat, &mut line.seats", "None, &mut line.seats"),
            ("registration uses the current deadline and preserves the pending seat",
             "self.seat = Some(seat);", "self.seat = None;"),
            ("dropping a sleep removes its own deadline and seat",
             "remove(&(self.deadline, seat))", "remove(&(self.deadline, 0))"),
        ):
            self.check_rejected_replacements("sim-turns", law, original, (mutant,))

    def test_host_effects_forwarding(self):
        for law, original, mutant in (
            ("the &C meter forwards exactly one thread reading",
             "CpuMeter for &C {\n    fn thread_cpu(&self) -> Result<Duration> {\n        (**self).thread_cpu()", "CpuMeter for &C {\n    fn thread_cpu(&self) -> Result<Duration> {\n        Ok(Duration::ZERO)"),
            ("the Arc<C> meter forwards exactly one thread reading",
             "CpuMeter for Arc<C> {\n    fn thread_cpu(&self) -> Result<Duration> {\n        (**self).thread_cpu()", "CpuMeter for Arc<C> {\n    fn thread_cpu(&self) -> Result<Duration> {\n        Ok(Duration::ZERO)"),
            ("a UUID draws once before the version and variant are set",
             "fill_random_bytes(&mut bytes);", ""),
            ("the current thread clock reports failed reads",
             "ClockId::ThreadCPUTime", "ClockId::ProcessCPUTime"),
            ("the current thread clock reports failed reads",
             'crate::errors::THREAD_CPU, "Could not read thread CPU time from the OS"',
             'crate::errors::DETERMINISTIC_RUNTIME, "Could not read thread CPU time from the OS"'),
            ("the current thread clock reports failed reads",
             "})?;\n        let secs =", "}).unwrap_or_default();\n        let secs ="),
            ("the current thread clock reports failed reads",
             "u32::try_from(ts.tv_nsec)", "u32::try_from(ts.tv_sec)"),
            ("the current thread clock reports failed reads",
             "Ok(Duration::new(secs, nanos))", "Ok(Duration::ZERO)"),
            ("one host supplies the timeline wall time and entropy",
             "Arc::clone(&host) as Arc<dyn WallClock>", "wall()"),
            ("the monotonic port opens the host",
             "pub fn monotonic() -> Arc<dyn Monotonic> {\n    Arc::new(Host::new())", "pub fn monotonic() -> Arc<dyn Monotonic> {\n    other()"),
            ("the entropy port opens the host",
             "pub fn entropy() -> Arc<dyn Entropy> {\n    Arc::new(Host::new())", "pub fn entropy() -> Arc<dyn Entropy> {\n    other()"),
            ("the wall port opens the host",
             "pub fn wall() -> Arc<dyn WallClock> {\n    Arc::new(Host::new())", "pub fn wall() -> Arc<dyn WallClock> {\n    other()"),
            ("only simulation builds consult thread entropy state",
             "STREAM.with(|stream| stream.borrow().is_some())", "true"),
            ("a thread draw returns before host entropy and a failed host draw stops the caller",
             "if rtdb_buggify::determinism::try_fill_thread_entropy(dest)", "if !rtdb_buggify::determinism::try_fill_thread_entropy(dest)"),
            ("an injected UUID propagates the draw failure before formatting",
             "entropy.fill_bytes(&mut bytes)?;", "let _ = entropy.fill_bytes(&mut bytes);"),
            ("the act runs under its own watch",
             "WATCHED.scope(Arc::clone(&self.0), act).await", "act.await"),
            ("a part shares only the stop flags and starts with its own turn state",
             "WATCHED.try_with(|act| Arc::clone(&act.asks)).unwrap_or_default()", "Arc::default()"),
            ("each outstanding wait holds one count on its own watch",
             "act.waiting.fetch_add(1, Ordering::Relaxed)", "act.waiting.fetch_add(2, Ordering::Relaxed)"),
            ("only a continuously timed wait keeps the original timer across polls",
             "timed_wait(turns == Turns::First, acquired, waiting)", "timed_wait(true, acquired, waiting)"),
            ("only a continuously timed wait keeps the original timer across polls",
             "limit = None;\n                return Poll::Pending;", "return Poll::Pending;"),
            ("only a continuously timed wait keeps the original timer across polls",
             "limit.get_or_insert_with(|| clock.sleep(within))", "limit.insert(clock.sleep(within))"),
            ("the deadline uses the wall and monotonic ports of the same host",
             "self.monotonic.as_ref(), deadline)", "self.monotonic.as_ref(), WallTime::from_micros(0))"),
            ("the start samples the tick before the suspend counter",
             "let tick = clock.now();", "let _early = clock.through_suspend(); let tick = clock.now();"),
            ("elapsed samples the suspend counter before the tick and forwards both readings",
             "saturating_duration_since(self.tick), self.counted, counted)\n    }", "saturating_duration_since(self.tick), None, counted)\n    }"),
            ("the fixed clock wraps the supplied microseconds",
             "Self(WallTime::from_micros(micros))", "Self(WallTime::from_micros(0))"),
            ("the shared wall clock wraps one sequentially consistent microsecond load",
             "self.0.load(Ordering::SeqCst)", "self.0.load(Ordering::Relaxed)"),
            ("the owner admits its hold together with the whole wait between checks",
             "hold.as_nanos(), Self::LOOK_EVERY.as_nanos(), place", "hold.as_nanos(), 0, place"),
            ("the owner admits its hold together with the whole wait between checks",
             "hold.as_nanos(), Self::LOOK_EVERY.as_nanos(), place", "hold.as_micros(), Self::LOOK_EVERY.as_nanos(), place"),
            ("the hold uses elapsed time including suspend and a period in the same units",
             "self.at.elapsed(clock).as_micros()", "clock.now().saturating_duration_since(self.at.tick()).as_micros()"),
            ("the hold uses elapsed time including suspend and a period in the same units",
             "period.as_micros())", "period.as_nanos())"),
            ("the owner checks its own hold on the supplied clock",
             "self.within(self.hold, clock)", "self.within(Self::LOOK_EVERY, clock)"),
            ("the place limit receives the full period in nanoseconds",
             "fits_nanos(period.as_nanos(), place)", "fits_nanos(period.as_micros(), place)"),
            ("asking only sets the shared request flag",
             "self.0.asks.asked.store(true, Ordering::Relaxed);", "self.0.asks.short.store(true, Ordering::Relaxed);"),
            ("the watch reads the short flag independently of the request",
             "self.0.asks.short.load(Ordering::Relaxed)", "self.0.asks.asked.load(Ordering::Relaxed)"),
            ("the task reads the short flag and reports false outside the watch",
             "act.asks.short.load(Ordering::Relaxed)).unwrap_or(false)", "act.asks.short.load(Ordering::Relaxed)).unwrap_or(true)"),
            ("only taking a watched turn marks it acquired",
             "act.had_turn.store(true, Ordering::Relaxed);", "act.had_turn.store(false, Ordering::Relaxed);"),
            ("dropping a watched wait releases exactly one count",
             "act.waiting.fetch_sub(1, Ordering::Relaxed);", "act.waiting.fetch_sub(2, Ordering::Relaxed);"),
            ("the site availability query reads the build feature",
             "    cfg!(feature = \"buggify\")\n}", "    true\n}"),
            ("only the current fault guard receives the inverted enable flag",
             "fault_sites::pause(!enabled);", "fault_sites::pause(enabled);"),
        ):
            self.check_rejected_replacements("host-effects", law, original, (mutant,))

    def test_otlp_binds_each_destination_once_and_reuses_the_port(self):
        for law, original, mutant in (
            ("the posted URI and limits come from the binding",
             "*request.uri_mut() = self.uri.clone();", "*request.uri_mut() = Uri::default();"),
            ("the posted URI and limits come from the binding",
             "self.client.send(request, self.timeout, MAX_EXPORT_RESPONSE)",
             "self.client.send(request, self.timeout, NonZeroUsize::MAX)"),
            ("each metric destination binds its configured endpoint on the process network",
             "binding::bind(endpoint, network, memory)", "binding::bind(endpoint, &other, memory)"),
            ("server composition binds the configured trace endpoint before opening the exporter",
             "url: config.tracing.endpoint.clone(),", "url: other.clone(),"),
            ("OTLP uses the same bound port for each retry",
             "export.post(payload.clone()).await", "other.post(payload.clone()).await"),
        ):
            self.check_rejected_replacements("telemetry-network", law, original, (mutant,))

    def test_plaintext_egress_mutants(self):
        for law, original, mutant in (
            ("Unix clears both core limits and reports a failed setrlimit",
             "current: Some(0)", "current: Some(1)"),
            ("Unix clears both core limits and reports a failed setrlimit",
             "maximum: Some(0)", "maximum: Some(1)"),
            ("Unix clears both core limits and reports a failed setrlimit",
             "maximum: Some(0) })?;", "maximum: Some(0) }).ok();"),
            ("Linux disables dumping and propagates failure",
             "set_dumpable_behavior(DumpableBehavior::NotDumpable)?;", "set_dumpable_behavior(DumpableBehavior::Dumpable)?;"),
            ("Linux disables dumping and propagates failure",
             "set_dumpable_behavior(DumpableBehavior::NotDumpable)?;", "set_dumpable_behavior(DumpableBehavior::NotDumpable).ok();"),
            ("a panic prints only text that the program holds as a constant",
             "constant_panic_text(panic.payload()), std::backtrace", "panic, std::backtrace"),
            ("a panic prints only text that the program holds as a constant",
             "Backtrace::force_capture()", "Backtrace::capture()"),
            ("a panic prints only text that the program holds as a constant",
             "payload.downcast_ref::<&'static str>().copied()", 'Some("replacement")'),
            ("a panic prints only text that the program holds as a constant",
             "let thread = std::thread::current();", 'eprintln!("{panic}"); let thread = std::thread::current();'),
            ("a serving process prints the code of its failure and withholds the text",
             'Anomaly::from_code(error.code, "The process failed. Its text is withheld because it can quote data")', "error"),
            ("the text of an owed erase counts its rows and units and names none",
             '.field("units", &self.units.len())', '.field("units", &self.units)'),
            ("a writer whose head no read finds leaves memory within ten minutes",
             "const SEAT_UNREAD_FOR: Duration = Duration::from_secs(600);", "const SEAT_UNREAD_FOR: Duration = Duration::from_secs(86400);"),
            ("the unread writers are found by the time of their last read and released on their own tasks",
             "serving.acts.release_seat(Db(db_id.uuid()), &seat, &budget).await", "serving.acts.release_stale(Db(db_id.uuid()), &budget).await"),
            ("a released writer drops its database and does not only shut down",
             "seat.end().await", "seat.shutdown().await"),
            ("an ended writer drops its rows, its published head and the mirror before it answers",
             "        drop(desk);\n", ""),
            ("a decoded catalog page leaves its cache by its age, used or not",
             "monotonic.sleep(PAGE_AGE / 2).await;", "monotonic.sleep(PAGE_AGE * 2).await;"),
            ("a decoded catalog page leaves its cache by its age, used or not",
             "        inner.held.retain(|_, (read_in, _)| !page_age::leaves(*read_in, turn));\n", ""),
            ("the page cache of a process ages",
             'drop(rtdb_effects::task::spawn(cache.ageing(Arc::clone(monotonic))));', ""),
            ("the page cache of a collection or erase pass ages",
             'drop(rtdb_effects::task::spawn(cache.ageing(Arc::clone(&options.monotonic))));', ""),
            ("the opened bytes of a unit are zeroed when they are freed",
             "let mut plaintext = Zeroizing::new(Vec::with_capacity(lengths().sum::<usize>().min(sealed_chunks.len())));", "let mut plaintext = Vec::with_capacity(lengths().sum::<usize>().min(sealed_chunks.len()));"),
        ):
            self.check_rejected_replacements("plaintext-egress", law, original, (mutant,))
        for law, original, mutant in (
            ("a crate that reads rows logs a refusal by its code, never by its text",
             'kind = ?error.kind(), "Local ciphertext cache unavailable"', '%error, "Local ciphertext cache unavailable"'),
            ("a crate that reads rows logs a refusal by its code, never by its text",
             'code = %error.code.name, "An erased answer', '%error, "An erased answer'),
            ("a crate that reads rows logs a refusal by its code, never by its text",
             '"Uncaught exception processing a message"', '"Uncaught exception processing a message: {error}"'),
            ("a crate that reads rows logs a refusal by its code, never by its text",
             'code = %gap.code.name,', 'code = %gap.code.name, reason = %gap,'),
            ("a crate that reads rows logs a refusal by its code, never by its text",
             'tracing::error!(code = %error.code, %issuer,', 'tracing::error!(code = %error.code, reason = %error, %issuer,'),
            ("a crate that reads rows logs a refusal by its code, never by its text",
             "\"A single-log owner reader's connection ended\"", "\"A single-log owner reader's connection ended: {error}\""),
            ("a crate that reads rows logs a refusal by its code, never by its text",
             'code = %error.code.name, "Metric export failed"', '"Metric export failed: {error:?}"'),
            ("a crate that reads rows logs a refusal by its code, never by its text",
             'code = %error.code.name, "OTLP metric export failed"', '"OTLP metric export failed: {:#}", error'),
            ("a crate that reads rows logs a refusal by its code, never by its text",
             'count, code = %error.code.name, "Trace export failed"', 'count, reason = error.to_string(), "Trace export failed"'),
            ("a stopped task is told by its kind, never by the text of its panic",
             'crate::errors::DRIVER, rtdb_effects::task_stopped(&error)', 'crate::errors::DRIVER, error.to_string()'),
            ("a stopped task is told by its kind, never by the text of its panic",
             'crate::errors::COMPONENT, rtdb_effects::task_stopped(&panicked)', 'crate::errors::COMPONENT, panicked.to_string()'),
            ("a stopped task is told by its kind, never by the text of its panic",
             'crate::errors::TRACING_TASK, rtdb_effects::task_stopped(&error)', 'crate::errors::TRACING_TASK, error.to_string()'),
            ("a stopped task is told by its kind, never by the text of its panic",
             'crate::errors::SERVER_TASK, rtdb_effects::task_stopped(&error)', 'crate::errors::SERVER_TASK, error.to_string()'),
            ("a stopped task is told by its kind, never by the text of its panic",
             'did not complete: {}", rtdb_effects::task_stopped(&error)', 'did not complete: {:?}", error'),
            ("a crate that reads rows logs a refusal by its code, never by its text",
             "error => Self::Task(error.to_string()),",
             'error => { tracing::warn!(%error, "A storage step failed"); Self::Task(error.to_string()) }'),
            ("a stopped task is told by its kind, never by the text of its panic",
             "error => Self::Task(error.to_string()),", "Err(panicked) => Self::Task(panicked.to_string()),"),
            ("every binary withholds panic text in the first statement of its main",
             "fn main() -> std::process::ExitCode {\n    rtdb_effects::panics::withhold_panic_values();\n", "fn main() -> std::process::ExitCode {\n"),
            ("every binary withholds panic text in the first statement of its main",
             "async fn main() -> ExitCode {\n    rtdb_effects::panics::withhold_panic_values();\n", "async fn main() -> ExitCode {\n"),
            ("every binary turns off core dumps before it does anything else",
             "    // Every command, because an operator's holds a private key or credentials too (X-6).\n    if let Err(error) = rtdb_effects::core_dumps::disable() {",
             "    if std::env::args().nth(1).as_deref() == Some(\"run\") && let Err(error) = rtdb_effects::core_dumps::disable() {"),
            ("every binary turns off core dumps before it does anything else",
             "    // The function holds the session credentials of the role that asks the cell's CA for certificates (X-6).\n    if let Err(error) = rtdb_effects::core_dumps::disable() {\n        eprintln!(\"Could not turn off core dumps: {error}\");\n        return ExitCode::FAILURE;\n    }\n", ""),
            ("no other code replaces the panic hook",
             "pub fn remove_abandoned_files() {\n", "pub fn remove_abandoned_files() {\n    std::panic::set_hook(Box::new(|panic| eprintln!(\"{panic}\")));\n"),
            ("a span carries no statement text",
             '"rtdb.transaction.sql", &[]', '"rtdb.transaction.sql", &[("query.text", rtdb_observe::TraceValue::Text(sql))]'),
        ):
            self.check_forbidden_replacements("plaintext-egress", law, original, (mutant,))

    def test_authz_release_notes_mutants(self):
        for law, original, mutant in (
            ("the release notes identify the tenant cutover and closed legacy births",
             "have no tenant fact and stay closed after upgrade.",
             "remain open after upgrade."),
            ("the release notes record the deny-by-default operator contract",
             "returns HTTP 404 for `/metrics`",
             "serves `/metrics`"),
        ):
            self.check_rejected_replacements("authz-release-notes", law, original, (mutant,))

    def test_write_admission_evidence_mutants(self):
        for law, original, mutant in (
            ("a local member retains the receiving realm and its exact incarnation",
             "subject: subject.to_owned(), incarnation })", "subject: String::new(), incarnation })"),
            ("an issued member retains its issuer and subject",
             "issuer: issuer.to_owned(), subject: subject.to_owned()", "issuer: subject.to_owned(), subject: issuer.to_owned()"),
            ("extended rights come from the matching cell and key alone",
             "entry.identity == identity", "true"),
            ("extended rights come from the matching cell and key alone",
             "entry.map(|entry| entry.rights.pair())", "None"),
            ("an account is told by the digest of its whole identity and a holder by its key",
             "put_identity(&mut account, &self.identity());", "account.bytes(realm.as_str().as_bytes());"),
            ("realm admission uses selector validity and the selector's own cell",
             "self.cell().map(|cell| cell == realm)", "None"),
            ("only an issued subject omits its home cell",
             "Self::CapabilityKey { cell, .. } => Some(cell),", "Self::CapabilityKey { .. } => None,"),
            ("the audience checks every selector and keeps exactly the admitted set",
             "step::audience_stands(selectors.len(), valid)", "step::audience_stands(valid, valid)"),
            ("local and issued names use their complete subject and issuer checks",
             "Self::Oidc { issuer, subject } => names_issuer(issuer) && names_subject(subject),",
             "Self::Oidc { issuer, subject } => names_issuer(issuer),"),
        ):
            self.check_rejected_replacements("authz-write-admission-evidence", law, original, (mutant,))

    def test_client_admission_contract_mutants(self):
        for law, original, mutant in (
            ('the authority-refusal responses are definite after handoff',
             " | Reason::RetryBirthRebound(_)\n        | Reason::EraseStagingHeld(_)",
             "\n        | Reason::EraseStagingHeld(_)"),
        ):
            self.check_rejected_replacements("authz-client-admission", law, original, (mutant,))

    def test_signed_member_actor_mutants(self):
        for law, original, mutant in (
            ("Answer claims use the answer signing domain and cannot act as member delegations",
             "const DOMAIN: SigningDomain = SigningDomain::Answer;", "const DOMAIN: SigningDomain = SigningDomain::MemberRead;"),
            ("the member read signing domain keeps its version",
             '"rtdb.data.v1/member-read/v2"', '"rtdb.data.v1/member-read/v1"'),
        ):
            self.check_rejected_replacements("authz-member-actor", law, original, (mutant,))

    def test_terraform_cell_output_cannot_name_a_deleted_resource(self):
        manifest = RULES / "terraform-outputs.json"
        sources = {
            path.relative_to(ROOT): REPOSITORY.read(path)
            for path in REPOSITORY.paths(["aws/terraform/rtdb-cell/*.tf"])
        }
        outputs = Path("aws/terraform/rtdb-cell/outputs.tf")
        ingress = Path("aws/terraform/rtdb-cell/ingress.tf")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / outputs.parent).mkdir(parents=True)
            for path, source in sources.items():
                (root / path).write_text(source)
            self.assertEqual(check_shell(SourceTree(root), manifest), [])
            for path, original, replacement, undeclared in (
                (outputs, "aws_vpc_security_group_egress_rule.store_client]",
                 "aws_vpc_security_group_egress_rule.client]", "aws_vpc_security_group_egress_rule.client"),
                (ingress, 'resource "aws_vpc_security_group_egress_rule" "store_client"',
                 'resource "aws_vpc_security_group_egress_rule" "renamed"', "aws_vpc_security_group_egress_rule.store_client"),
            ):
                with self.subTest(path=path):
                    self.assertIn(original, sources[path])
                    (root / path).write_text(sources[path].replace(original, replacement))
                    failures = check_shell(SourceTree(root), manifest)
                    self.assertEqual(len(failures), 1)
                    self.assertTrue(failures[0].endswith(f"output ingress_endpoint references undeclared {undeclared}"))
                    (root / path).write_text(sources[path])

    def test_terraform_output_checks_interpolation_in_its_own_module(self):
        manifest = RULES / "terraform-outputs.json"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            module = root / "terraform"
            sibling = module / "other"
            sibling.mkdir(parents=True)
            (module / "outputs.tf").write_text('''output "example" {
  description = "Documentation example: stale_type.old"
  value = "${sample_type.item.name}"
}
''')
            declaration = 'resource "sample_type" "item" {}\n'
            (sibling / "main.tf").write_text(declaration)
            self.assertEqual(check_shell(SourceTree(root), manifest), [
                "terraform/outputs.tf:3: terraform-outputs: output example references undeclared sample_type.item"
            ])
            (module / "main.tf").write_text(declaration)
            self.assertEqual(check_shell(SourceTree(root), manifest), [])

    def test_aws_and_logkeeper_default_https_features_are_forbidden_in_every_manifest(self):
        manifest = RULES / "aws-sdk-https.json"
        sdk = "an AWS SDK default HTTPS connector"
        logkeeper = "the Logkeeper default-https feature"
        workspace = (
            '[workspace.dependencies]\n'
            'aws-sdk-s3 = { version = "1", default-features = false }\n'
            'keeper-wire = { package = "logkeeper-net", version = "1", default-features = false }\n'
        )
        for path, source, law in (
            ("Cargo.toml", workspace.replace('false }', 'false, features = ["default-https-client"] }', 1), sdk),
            ("rust/crates/s3/Cargo.toml", '[dependencies]\naws-sdk-s3 = { workspace = true, features = ["default-https-client"] }\n', sdk),
            ("rust/crates/s3/Cargo.toml", '[dependencies]\naliased = { package = "aws-sdk-s3", version = "1" }\n', sdk),
            ("rust/crates/s3/Cargo.toml", '[dependencies]\naliased = { package = "aws-config", version = "1", default-features = false }\n'
             '[features]\nhttps = ["aliased?/client-hyper"]\n', sdk),
            ("rust/crates/outbound/Cargo.toml", '[package]\nname = "rtdb-outbound"\n'
             '[dependencies]\naws-sdk-s3 = { workspace = true, features = ["legacy-https-client"] }\n', sdk),
            ("bench/probe/Cargo.toml", '[target.\'cfg(unix)\'.build-dependencies]\naws-sdk-s3 = "1"\n', sdk),
            ("Cargo.toml", workspace.replace('package = "logkeeper-net", version = "1", default-features = false',
             'package = "logkeeper-net", version = "1", default-features = false, features = ["default-https"]'), logkeeper),
            ("rust/crates/log/Cargo.toml", '[dev-dependencies]\nkeeper-wire = { workspace = true, features = ["default-https"] }\n', logkeeper),
            ("entirely/new/workspace/Cargo.toml", '[dependencies]\nkeeper = { package = "logkeeper-net", version = "1", optional = true }\n'
             '[features]\ncloud = ["keeper?/default-https"]\n', logkeeper),
            ("bench/probe/Cargo.toml", '[package]\nworkspace = ".."\n'
             '[dependencies]\nnetworker.workspace = true\n[features]\ncloud = ["networker/default-https"]\n', logkeeper),
        ):
            with self.subTest(path=path, source=source), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "Cargo.toml").write_text(workspace)
                (root / "bench").mkdir()
                (root / "bench/Cargo.toml").write_text('[workspace.dependencies]\nnetworker = { package = "logkeeper-net", version = "1" }\n')
                self.assertEqual(check_shell(SourceTree(root), manifest), [])
                driver = root / path
                driver.parent.mkdir(parents=True, exist_ok=True)
                driver.write_text(source)
                self.assertTrue(any(f"{path}: {manifest.stem}: forbidden {law}" in failure
                                    for failure in check_shell(SourceTree(root), manifest)))

    def test_executable_credentials_and_ambient_logkeeper_aws_are_forbidden_in_every_manifest(self):
        manifest = RULES / "aws-sdk-https.json"
        for path, source, law in (
            ("Cargo.toml", '[workspace.dependencies]\naws-config = { version = "1", default-features = false, '
             'features = ["rt-tokio", "credentials-process"] }\n', "the aws-config executable credential source"),
            ("rust/crates/deploy/Cargo.toml", '[dependencies]\nlogkeeper-net = { workspace = true, features = ["s3", "aws-env"] }\n',
             "the Logkeeper ambient AWS configuration"),
        ):
            with self.subTest(path=path), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "Cargo.toml").write_text('[workspace.dependencies]\naws-config = { version = "1", default-features = false }\n')
                self.assertEqual(check_shell(SourceTree(root), manifest), [])
                driver = root / path
                driver.parent.mkdir(parents=True, exist_ok=True)
                driver.write_text(source)
                self.assertTrue(any(f"{path}:1: {manifest.stem}: forbidden {law}" in failure
                                    or f"{path}:2: {manifest.stem}: forbidden {law}" in failure
                                    for failure in check_shell(SourceTree(root), manifest)))

    def test_the_manifest_shell_allows_logkeeper_s3_with_injected_transport(self):
        manifest = RULES / "aws-sdk-https.json"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "Cargo.toml").write_text(
                '[dependencies]\nlogkeeper-net = { version = "1", features = ["s3"] }\n'
                'helper = { version = "1", features = ["default-https"] }\n'
                'aws-sdk-s3 = { version = "1", default-features = false, features = ["rt-tokio"] }\n'
            )
            self.assertEqual(check_shell(SourceTree(root), manifest), [])

    def test_an_escrowed_bound_held_in_rows_conserves_and_refuses_only_after_a_reclaim_at_one_cut(self):
        shell = "escrow-bounds"
        conserve = "a bound's rows conserve: the blocks' spent plus headroom, plus the parent's free amount, equal the maximum plus the debt of an unreclaimed lowering, at every cut (SHARD-v2 R59 conservation)"
        spent = "spent never expires: a fold, at lease end or in a reclaim, returns the headroom and keeps what the owner spent (SHARD-v2 R59)"
        leased = "headroom is leased: past its lease, or lent under a higher maximum, it cannot be spent (SHARD-v2 R59)"
        reclaim = "a spend refuses only after a reclaim of every other owner's headroom at one cut (SHARD-v2 R59)"
        complete = "a reclaim that did not read every block the parent lists is incomplete and refuses nothing (SHARD-v2 R59)"
        refund = "a refund or a credit is never refused: it moves spent back into headroom (SHARD-v2 R59)"
        lower = "lowering the maximum takes what it can from free and owes the rest as debt (SHARD-v2 R59)"
        debt = "what comes back to the parent pays the debt first (SHARD-v2 R59)"
        half = "a refill lends half of what is free and never less than the spend needs, so blocks shrink near the limit (SHARD-v2 R59)"
        for law, original, mutants in (
            (conserve, "pool::conserved(self.max, self.blocks, self.free, self.debt)",
             ("true", "pool::conserved(self.max, self.blocks, self.free, 0)")),
            (conserve, "exposure::granted(&self.blocks)",
             ("self.blocks.len() as u64",)),
            (spent, "let back = block.headroom;\n        block.headroom = 0;",
             ("let back = block.granted();\n        block.headroom = 0;\n        block.spent = 0;",)),
            (leased, "pub const fn live_headroom(&self, max: u64, now: i64) -> u64 {\n        if now < self.lease_until && self.lent_under <= max {",
             ("pub const fn live_headroom(&self, max: u64, now: i64) -> u64 {\n        if self.lent_under <= max {",
              "pub const fn live_headroom(&self, max: u64, now: i64) -> u64 {\n        if now < self.lease_until {")),
            (reclaim, "if owners.is_empty() {\n            return past_full(", ("if true {\n            return past_full(", "if false {\n            return past_full(")),
            (complete, "if missing.is_empty() { Ok(back) } else { Err(Missing { owners: missing }) }", ("Ok(back)",)),
            (refund, "if delta <= 0 {\n            let (spent, headroom) = pool::refunded(",
             ("if delta < 0 {\n            let (spent, headroom) = pool::refunded(", "if false {\n            let (spent, headroom) = pool::refunded(")),
            (lower, "let (free, debt) = pool::resized(self.max, self.free, self.debt, max);", ("",)),
            (debt, "let (free, debt) = pool::returned(self.free, self.debt, amount);", ("self.free += amount;",)),
            (half, "let amount = pool::lent(parent.free, need)?;",
             ("let amount = parent.free;", "let amount = pool::lent(parent.free, parent.free)?;")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_sql_queries_filter_and_decisions_refuse_unreadable_versions(self):
        for shell, law, original, replacement in (
            ("queries-filter", "read settings require the supplied scope",
             "reader_scope, delivery_guard,\n", "reader_scope: rtdb_domain::scope::ScopeFilter::Unrestricted, delivery_guard,\n"),
            ("queries-filter", "detached query construction passes the supplied scope",
             "ReadSettings::at(current_time, timezone, rtdb_lang::Asker::in_public(Some(\"xtdb\")), reader_scope, DeliveryGuard::Unguarded(Unguarded::Internal)), memory, options, parent_cancellation, parent_cancellation",
             "ReadSettings::at(current_time, timezone, rtdb_lang::Asker::in_public(Some(\"xtdb\")), rtdb_domain::scope::ScopeFilter::Unrestricted, DeliveryGuard::Unguarded(Unguarded::Internal)), memory, options, parent_cancellation, parent_cancellation"),
            ("queries-filter", "held wire statements compare the admitted database before catalog opening",
             "if read.cut().basis.database_id() != held.database_id() { return Err(catalog_not_admitted()); }", ""),
            ("queries-filter", "plain attached queries use the authorized scope",
             "let settings = basis.read_settings(principal, authority.reader_scope().clone(), guard);",
             "let settings = basis.read_settings(principal, principal.reader_scope(database), guard);"),
            ("queries-filter", "a transaction is resolved for the account of the principal that sends it",
             "let namespace = principal.receipt_owner().into_bytes();\n"
             "        options.user = principal.user_id().map(str::to_owned);",
             "let namespace = principal.receipt_owner().into_bytes();\n        "),
            ("queries-filter", "a plain query skips a hidden winner before emitting its row",
             "if !visible {\n                    return Ok(());\n                }", ""),
            ("captured-erasure", "restricted point lookups take the visibility-aware primary scan",
             "let restricted = visibility.restricts_table();", "let restricted = false;"),
            ("queries-filter", "restricted table reads use the partition visibility resolver",
             "scan.nullness.is_empty(), database.is_shared(), restricted, context.scan_iid_range.is_some(),",
             "scan.nullness.is_empty(), database.is_shared(), false, context.scan_iid_range.is_some(),"),
            ("decisions-refuse", "SQL mutation resolution opens decision reads",
             "ReadSettings::at(time, timezone, asker, visibility.clone(),", "ReadSettings::at(time, timezone, asker, visibility.read_scope().clone(),"),
            ("decisions-refuse", "every SQL partition read clears its table before any row is read",
             "    visibility.admit_table()?;\n", ""),
            ("decisions-refuse", "a typed guard predicate is cleared before its rows are read",
             "    view.clear(predicate, written)?;\n", ""),
            ("decisions-refuse", "a redacted change requires database read permission before reporting a conflict",
             "if evidence::tells_of_an_erase(since.0, redacted) {", "if false {"),
            ("decisions-refuse", "a redacted change requires database read permission before reporting a conflict",
             "view.visibility.require_read()\n            .map_err(|_| Refusal::ProtectedRowUnreadable)?;", ""),
            ("decisions-refuse", "a typed guard clears written support only for covered keys and always checks membership reads",
             "if writes { DecisionSupport::Written } else { DecisionSupport::Open }", "DecisionSupport::Written"),
            ("decisions-refuse", "a typed guard clears written support only for covered keys and always checks membership reads",
             "if !view.visibility.may_write() { return keys; }", ""),
            ("decisions-refuse", "a typed guard clears written support only for covered keys and always checks membership reads",
             "for _ in predicate.memberships() { self.require_read()?; }", ""),
            ("decisions-refuse", "a native count is cleared before it counts",
             '    visibility.clear(DecisionSupport::Open)?;\n    rows.count_at_most(range, time)', '    rows.count_at_most(range, time)'),
            ("decisions-refuse", "a SQL read recorded in an OCC claim uses decision visibility",
             "let settings = basis.read_settings(principal, principal.decision_visibility(database), guard);",
             "let settings = basis.read_settings(principal, principal.reader_scope(database).for_decision(), guard);"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_adapter_read_witness_projection(self):
        cut = "Read admission checks database, position and basis before admitting the page"
        page = "Read admission retains the requested witness mode after checking answer count"
        answer = "Each answer is checked against the admitted witness mode before decoding"
        parts = "Footprints include the summary, primary answer, fusion components and right join sides"
        agreement = "Every stated dependency and the recorded answer must agree with the requested mode"
        records = "Record detection includes contributor metadata and every fusion component"
        for law, original, mutant in (
            (cut, "database.0 == cut.basis.database_id()", "true"),
            (cut, "at.exact(), at.at_least(), position", "at.exact(), at.at_least(), 0"),
            (cut, "check_basis(at, page, position)?;", ""),
            (page, "answers_each(record, unwitnessed, tables.len(), page.answers.len())",
             "answers_each(record, unwitnessed, tables.len(), tables.len())"),
            (page, "admitted_definitions(tables, page)?, record, unwitnessed", "admitted_definitions(tables, page)?, record, unwitnessed: true"),
            (answer, "wire.agrees_on_witness(self.unwitnessed)", "wire.agrees_on_witness(false)"),
            (parts, "self.summary_footprint.iter().chain(self.primary_footprint())", "self.summary_footprint.iter()"),
            (parts, "fused.components.as_slice(), &[][..]", "&[][..], &[][..]"),
            (parts, "joined.right.as_slice()", "&[][..]"),
            (agreement, "permits_record(unwitnessed, carries_record(self))", "true"),
            (agreement, "self.stated_footprints().all", "self.stated_footprints().any"),
            (agreement, "Dependency::Derived(_) => FootprintEvidence::Derived", "Dependency::Derived(_) => FootprintEvidence::PartitionWide"),
            (agreement, "permits_footprint(unwitnessed, dependency)", "permits_footprint(unwitnessed, None)"),
            (records, "wire.count_contributors.is_some()", "false"),
            (records, "component.witness.as_ref()", "None"),
            (records, "std::iter::once(answer).chain(components)", "std::iter::once(answer)"),
        ):
            self.check_rejected_replacements("adapter-read-witness", law, original, (mutant,))

    def test_primary_rows_mutants(self):
        for shell, law, original, mutant in (
            ("adapter-read-witness", "PrimaryRows checks the selected cut and certificate opening before admitting a page",
             "self.page_position(&page)?;", ""),
            ("adapter-read-witness", "PrimaryRows checks the selected cut and certificate opening before admitting a page",
             "reply_step::known_opening(opening)", "true"),
            ("adapter-read-witness", "PrimaryRows checks the exact IPC payload and both ranking fields with the witness mode",
             "answer.agrees_on_witness(false)", "answer.agrees_on_witness(true)"),
            ("adapter-read-witness", "PrimaryRows checks the exact IPC payload and both ranking fields with the witness mode",
             "bytes: rows.arrow_ipc.len(),", "bytes: 1,"),
            ("adapter-read-witness", "PrimaryRows checks the exact IPC payload and both ranking fields with the witness mode",
             "ranked_resume: rows.ranked_resume.is_some(),", "ranked_resume: false,"),
            ("adapter-read-witness", "PrimaryRows checks the exact IPC payload and both ranking fields with the witness mode",
             "ranked_meta: rows.ranked_meta.is_some(),", "ranked_meta: false,"),
            ("adapter-read-witness", "PrimaryRows projects the exact key and timestamp into the cursor encoder",
             "write_term(CursorTerm::Start(*time))", "write_term(CursorTerm::Start(0))"),
            ("adapter-read-witness", "PrimaryRows reissues every cursor field in order with its original tag",
             "scan.query(rows, after)", "scan.query(rows, None)"),
            ("adapter-read-witness", "PrimaryRows returns only diagnosed byte ceilings for a smaller page",
             "Told::Malformed => Err(malformed()),", "Told::Malformed => Ok(Reply::Refused(refusal)),"),
            ("adapter-read-witness", "PrimaryRows returns only diagnosed byte ceilings for a smaller page",
             "Told::TooLarge => Ok(Reply::Refused(refusal)),", "Told::TooLarge => Err(malformed()),"),
            ("adapter-read-witness", "PrimaryRows projects the exact key and timestamp into the cursor encoder",
             "Value::Binary(bytes) => write_term(CursorTerm::Key(bytes))", "Value::Binary(bytes) => Scalar::Id(bytes)"),
            ("adapter-read-witness", "PrimaryRows reissues every cursor field in order with its original tag",
             "typed::query_to_wire(&scan.query(rows, after), None)", "typed::query_to_wire(&scan.query(1, after), None)"),
            ("adapter-read-witness", "PrimaryRows decodes only binary and timestamp arms before opening the cursor",
             "Some(Sent::TimestampMicros(start))", "Some(Sent::Int64(start))"),
            ("adapter-read-witness", "PrimaryRows decodes only binary and timestamp arms before opening the cursor",
             "Value::Binary(key.to_vec())", "Value::Binary(vec![0])"),
            ("adapter-read-witness", "PrimaryRows projects the full cursor arity and preserves an invalid predecessor",
             "cursor.0.len(),", "cursor.0.len().min(2),"),
            ("adapter-read-witness", "PrimaryRows projects the full cursor arity and preserves an invalid predecessor",
             "progress(previous.map(position), position(next))", "progress(None, position(next))"),
            ("adapter-read-witness", "PrimaryRows returns only the admitted payload after checking the actual predecessor",
             "strictly_advances(self.after, next)?;", "strictly_advances(None, next)?;"),
            ("adapter-read-witness", "PrimaryRows returns only the admitted payload after checking the actual predecessor",
             "Admitted { cut, arrow_ipc, resume }", "Admitted { cut, arrow_ipc, resume: None }"),
            ("adapter-read-witness", "PrimaryRows checks the same erasure name on the direct and proxy paths",
             "Reason::Busy(error) => Cause::Busy(error.code),", "Reason::Busy(error) => Cause::Other,"),
            ("adapter-read-witness", "PrimaryRows checks the same erasure name on the direct and proxy paths",
             "refusal_step::diagnose_step(cause, ERASED_SINCE_BASIS.as_bytes())", "refusal_step::diagnose_step(cause, &[])"),
            ("adapter-read-witness", "PrimaryRows checks the same erasure name on the direct and proxy paths",
             "error.busy_code(), ERASED_SINCE_BASIS.as_bytes(), message,", "message.as_deref(), ERASED_SINCE_BASIS.as_bytes(), None,"),
            ("adapter-read-witness", "storage work exhaustion uses the typed anomaly on both transports",
             "fields::check::<Error>(bytes).map(|()| decode_error_bytes(bytes))",
             "Ok::<_, ()>(decode_error_bytes(bytes))"),
            ("adapter-read-witness", "storage work exhaustion uses the typed anomaly on both transports",
             "rtdb_value::errors::ROW_PAGE_UNBOUNDED", "Kind::Busy(BusyKind::Busy).code()"),
            ("adapter-read-witness", "storage work exhaustion uses the typed anomaly on both transports",
             "other => refusal_step::read_cause_step(other.cause_tag()),", "other => Cause::Other,"),
            ("adapter-read-witness", "storage work exhaustion uses the typed anomaly on both transports",
             "&error.kind, error.code.detail, error.busy_code(),",
             "&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MessageSize)), None, error.busy_code(),"),
            ("adapter-read-witness", "PrimaryRows retains ordinary limits and separates feed coordinates from malformed evidence",
             "error.admitted_bound().map(|bound| {",
             "error.admitted_bound().or_else(|_| Ok::<_, ()>(rtdb_adapter_api::evidence::limit::Bound::Ordinary { kind: LimitKind::PageBytes, limit: None })).map(|bound| {"),
            ("adapter-read-witness", "PrimaryRows retains ordinary limits and separates feed coordinates from malformed evidence",
             "bound.ordinary_step()",
             "Some((LimitKind::PageBytes, error.limit))"),
            ("adapter-read-witness", "PrimaryRows retains ordinary limits and separates feed coordinates from malformed evidence",
             "(kind as i32, limit)",
             "(kind as i32, None)"),
            ("adapter-read-witness", "PrimaryRows preserves pressure and erasure evidence for diagnosis",
             "refusal_step::gone_step(gone.current_scope.as_ref())", "Cause::Unavailable"),
            ("adapter-read-witness", "PrimaryRows preserves pressure and erasure evidence for diagnosis",
             "refusal_step::read_cause_step(other.cause_tag())", "Cause::ReadOvertaken"),
            ("adapter-read-witness", "D5 PrimaryRows validates refusal evidence before interpreting the reason",
             "refusal.effect, refusal.recorded_cut.as_ref(), &refusal.work, &refusal,",
             "refusal.effect, None::<&wire::Cut>, &refusal.work, &refusal,"),
            ("adapter-read-witness", "D5 PrimaryRows validates refusal evidence before interpreting the reason",
             "admitted.reason().map(selection_cause)", "Some(Cause::Other)"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_primary_rows_limit_classification(self):
        project = "Only ordinary bounds project a read limit and preserve its presence"
        classify = "PrimaryRows distinguishes ordinary bounds, delivery coordinates and malformed limits"
        diagnose = "PrimaryRows reports delivery and malformed limits as distinct protocol errors"
        for law, original, mutant in (
            (project, "Bound::Ordinary { kind, limit } => Some((kind, limit)),",
             "Bound::Ordinary { kind, limit } => Some((kind, Some(limit.unwrap_or(0)))),"),
            (project, "Bound::Delivery { .. } => None,", "Bound::Delivery { .. } => unreachable!(),"),
            (classify, "Ok(Some((kind, limit))) => Cause::OrdinaryLimit(kind, limit),",
             "Ok(Some((kind, limit))) => Cause::OrdinaryLimit(kind, None),"),
            (classify, "Ok(None) => Cause::DeliveryLimit,", "Ok(None) => Cause::MalformedLimit,"),
            (classify, "Err(_) => Cause::MalformedLimit,", "Err(_) => Cause::DeliveryLimit,"),
            (diagnose, "Cause::OrdinaryLimit(kind, limit) => ReadError::LimitExceeded { kind, limit },",
             "Cause::OrdinaryLimit(kind, limit) => ReadError::LimitExceeded { kind, limit: None },"),
            (diagnose, 'Cause::DeliveryLimit => ReadError::Protocol("feed item bound on a PrimaryRows read"),',
             'Cause::DeliveryLimit => ReadError::Transient("unavailable"),'),
            (diagnose, 'Cause::MalformedLimit => ReadError::Protocol("invalid Data.Read limit"),',
             "Cause::MalformedLimit => ReadError::Other,"),
        ):
            self.check_rejected_replacements("adapter-read-witness", law, original, (mutant,))

    def test_r87_floor_receipt_names_the_binding_clamp(self):
        shell = "floor-receipt-names-xact-and-tie-clamps"
        for law, original, mutants in (
            ("The signed reply preserves the original ask and effective target",
             "raised_to: raise.raised_to,", ("raised_to: raise.requested,",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_r87_owner_page_handoff_and_time_sources(self):
        for shell, law, original, mutants in (
            ("owner-page-time-three-valued", "OP4 owner page time has presence and leaves the ordinary certificate tag unchanged",
             "optional sint64 time_micros = 4;\n  CutCertificate certificate = 5;",
             ("sint64 time_micros = 4;\n  CutCertificate certificate = 5;",)),
            ("owner-page-time-three-valued", "OP4 wire progress matches the verified epoch and time before raising client state",
             "complete.epoch, complete.time_micros, next,",
             ("progress.epoch, complete.time_micros, next,", "complete.epoch, progress.time.map(|time| time.0), next,",
              "complete.epoch, complete.time_micros, state.clone(),")),
            ("owner-page-time-three-valued", "OP4 same-version pages require the owner and ordered whole events",
             "step::owner_route(page.after, after, position, complete.version, bare)",
             ("step::owner_route(after, after, position, complete.version, bare)",
              "step::owner_route(page.after, after, position, complete.version, true)")),
            ("owner-page-time-three-valued", "OP4 interest order follows the original event key comparison",
             "start.event_key.cmp(&end.event_key), start.interest, end.interest",
             ("end.event_key.cmp(&start.event_key), start.interest, end.interest",
              "start.event_key.cmp(&end.event_key), end.interest, start.interest")),
            ("owner-page-handoff", "OP6 an ended stream is opened through its checked terminal",
             "Some(_) => database.installed_root().await?.1,",
             ("Some(_) => other.installed_root().await?.1,",)),
            ("owner-page-handoff", "OP6 an ended stream is opened through its checked terminal",
             "database.store.as_ref(), database.options.database, Some(end),\n                ).await?.or_older()",
             ("database.store.as_ref(), database.options.database, None,\n                ).await?.or_older()",)),
            ("owner-page-handoff", "OP6 an ended stream is opened through its checked terminal",
             "if !seat_step::terminal_complete(database.require_prefix()?.head.0, end.0) {",
             ("if false {", "if !seat_step::terminal_complete(end.0, end.0) {")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_retired_due_admission_precedes_queue_mutants(self):
        shell = "s3e-typed-refusals"
        admission = "        self.check_payload(work).await?;\n"
        relocation = "        if split && timers.relocate(work).await? {\n            return Ok(());\n        }\n"
        self.check_rejected_replacements(
            shell, "The runner checks the payload of this invitation before relocation or retiming",
            admission + relocation, (relocation, relocation + admission),
        )
        for law, original, mutant in (
            ("The runner checks the payload of this invitation before relocation or retiming",
             "after_erase_payload(&work.marker, &payload)?;", ""),
            ("Retired erase jobs refuse during queue selection",
             "        if marker.kind == DueKind::ScopeJob && !marker.is_scope_job() { return None; }\n", ""),
            ("Retired erase jobs refuse during queue selection",
             "        if marker.kind == DueKind::AfterErase && !marker.is_after_erase() { return None; }\n", ""),
            ("Repair goes on past a key that it cannot read, counts its time and names it",
             "Err(_) => strays.push(StrayKey::of(&prefix_of_shard, key)),", "Err(_) => {}"),
            ("Paged repair follows the provider continuation",
             "cursor.as_ref().map(|prior| &prior.continuation)", "None"),
            ("Paged repair follows the provider continuation",
             "let through = next.map(|continuation| DueRepairCursor { continuation, revision, earliest: first });", "let through = None;"),
            ("A time-index key this queue does not write is refused",
             "waits.is_some_and(|wait| wait < 0), work.key() == key", "false, work.key() == key"),
            ("Repair rescans revised ranges and publishes the minimum only on an unchanged summary",
             "listing_revision(cursor.as_ref().map(|prior| prior.revision), value.revision)", "listing_revision(None, value.revision)"),
            ("Repair rescans revised ranges and publishes the minimum only on an unchanged summary",
             "writes_minimum(through.is_none(), revised, value.next_due, first)", "writes_minimum(through.is_none(), false, value.next_due, first)"),
            ("Repair rescans revised ranges and publishes the minimum only on an unchanged summary",
             "cursor.is_some(), revised, value.publishing.len()", "cursor.is_some(), false, value.publishing.len()"),
            ("Repair rescans revised ranges and publishes the minimum only on an unchanged summary",
             "due_step::may_publish_minimum(summary.revision == revision, summary.publishing.len())", "due_step::may_publish_minimum(true, summary.publishing.len())"),
            ("Range refresh keeps the time of the first key",
             "first().map(|key| indexed_at(&prefix, key))", "first().and_then(|key| DueWork::select(pool, shard, key).ok()).map(|work| work.marker.at)"),
            ("The admission payload belongs to the generation later compared by the claim",
             "            .filter(|entry| entry.generation == work.generation)\n", ""),
            ("Only Home follow-ups with matching purpose evidence decode as executable erase invitations",
             "purpose::invitation(placed, owed, rewrite, frames)",
             "purpose::invitation(0, owed, rewrite, frames)"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_a_stated_length_makes_no_room_before_its_bytes(self):
        shell = "stated-lengths"
        self.check_forbidden_replacements(
            shell, "memory is made for a stated number only through its door",
            "        let mut fingerprints = Vec::with_capacity(count);\n",
            ("        let mut fingerprints = Vec::with_capacity(stated as usize);\n",
             "        let mut fingerprints = vec![0; usize::try_from(stated).unwrap_or(0)];\n"))
        self.check_forbidden_replacements(
            shell, "a stream reader makes no room for a length before its bytes arrive",
            "let key = read_stated(stream, key_length, MAX_PEER_KEY_BYTES).await.map_err(wire_error)?;",
            ("let mut key = vec![0; key_length];\n        stream.read_exact(&mut key).await.map_err(wire_error)?;",))
        for law, original, mutant in (
            ("the bytes of a peer are read as they arrive",
             "bytes.resize(next.end, 0);", "bytes.resize(grant, 0);"),
            ("the bytes of a peer are read as they arrive",
             "Stated::new(u64::from(stated)).arriving(grant)", "Stated::new(u64::from(stated)).arriving(usize::MAX)"),
            ("the bytes of a peer are read as they arrive",
             "bytes.split_at_mut(next.start).1", "bytes.split_at_mut(0).1"),
            ("the bytes of a peer are read as they arrive",
             "stream.read_exact(bytes.split_at_mut(next.start).1).await?;", "stream.read(bytes.split_at_mut(next.start).1).await?;"),
            ("the bytes of a peer are read as they arrive",
             "    Ok(bytes)\n}", "    bytes.reverse();\n    Ok(bytes)\n}"),
            ("a message pays for its next room before the room is made",
             "                let _moved = self.memory.reserve(held)?;\n", ""),
            ("a composed view makes room for what opened and wipes the buffer that it leaves",
             "let mut bytes = zeroize::Zeroizing::new(Vec::new());\n        let mut patches",
             "let mut bytes = zeroize::Zeroizing::new(Vec::with_capacity(most));\n        let mut patches"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
