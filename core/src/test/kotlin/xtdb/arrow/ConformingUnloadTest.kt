package xtdb.arrow

import clojure.lang.Keyword
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorLoader
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.VectorUnloader
import org.apache.arrow.vector.types.UnionMode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.arrow.vector.util.ValueVectorUtility
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.api.error.Fault
import xtdb.api.query.IKeyFn.KeyFn.SNAKE_CASE_STRING
import xtdb.test.AllocatorResolver
import java.time.ZonedDateTime
import java.util.UUID
import org.apache.arrow.vector.IntVector as ArrowIntVector
import org.apache.arrow.vector.complex.DenseUnionVector as ArrowDenseUnionVector

@ExtendWith(AllocatorResolver::class)
class ConformingUnloadTest {

    private fun RelationReader.fieldOrAbsent(name: String) =
        vectorForOrNull(name)?.field ?: Field(name, FieldType.nullable(NULL_TYPE), null)

    // the declared type of each column across both pages, as XTDB's own type merge has it
    private fun mergedSchema(a: RelationReader, b: RelationReader) =
        Schema((a.vectors + b.vectors).map { it.name }.distinct().map { name ->
            MergeFields.mergeFields(listOf(a.fieldOrAbsent(name), b.fieldOrAbsent(name)))
                .let { Field(name, it.fieldType, it.children) }
        })

    private fun assertUnloadsAs(al: BufferAllocator, page: RelationReader, schema: Schema) {
        page.openArrowRecordBatch(al, schema).use { rb ->
            VectorSchemaRoot.create(Schema(schema.fields.map { it.withUnionTypeIds() }), al).use { root ->
                VectorLoader(root).load(rb)
                ValueVectorUtility.validateFull(root)

                // what the Flight SQL server does with each buffer of a batch it streams
                VectorUnloader(root).recordBatch.use { it.buffers.forEach { buf -> buf.nioBuffer() } }

                Relation.fromRoot(al, root).use { assertEquals(page.asMaps, it.asMaps) }
            }
        }
    }

    private fun assertBothUnloadAsMerged(al: BufferAllocator, aRows: List<Map<String, *>>, bRows: List<Map<String, *>>) {
        Relation.openFromRows(al, aRows).use { a ->
            Relation.openFromRows(al, bRows).use { b ->
                val schema = mergedSchema(a, b)
                assertUnloadsAs(al, a, schema)
                assertUnloadsAs(al, b, schema)
                assertUnloadsAs(al, a, a.schema)
            }
        }
    }

    @Test
    fun `a struct field one page lacks`(al: BufferAllocator) =
        assertBothUnloadAsMerged(al, listOf(mapOf("vq" to mapOf("value" to 1.0, "unit" to "mg"))), listOf(mapOf("vq" to mapOf("value" to 2.0))))

    @Test
    fun `a scalar that's a long on one page and a string on the other`(al: BufferAllocator) =
        assertBothUnloadAsMerged(al, listOf(mapOf("v" to 1L)), listOf(mapOf("v" to "str")))

    @Test
    fun `a top-level column one page lacks`(al: BufferAllocator) =
        assertBothUnloadAsMerged(al, listOf(mapOf("a" to 1L, "extra" to "x")), listOf(mapOf("a" to 2L)))

    @Test
    fun `a struct in a list in a struct`(al: BufferAllocator) =
        assertBothUnloadAsMerged(
            al,
            listOf(mapOf("r" to mapOf("items" to listOf(mapOf("c" to mapOf("code" to "x", "sys" to "s"), "n" to 1L))))),
            listOf(mapOf("r" to mapOf("items" to listOf(mapOf("c" to mapOf("code" to "y"))))))
        )

    @Test
    fun `a struct on one page and a string on the other`(al: BufferAllocator) =
        assertBothUnloadAsMerged(al, listOf(mapOf("p" to mapOf("x" to 1L))), listOf(mapOf("p" to "flat")))

    @Test
    fun `a list of longs on one page and a mixed list on the other`(al: BufferAllocator) =
        assertBothUnloadAsMerged(al, listOf(mapOf("xs" to listOf(1L, 2L))), listOf(mapOf("xs" to listOf("a", mapOf("k" to 1L)))))

    @Test
    fun `struct fields in another order`(al: BufferAllocator) =
        assertBothUnloadAsMerged(
            al,
            listOf(mapOf("s" to linkedMapOf("a" to "A", "b" to "B", "c" to "C"))),
            listOf(mapOf("s" to linkedMapOf("c" to "C", "a" to "A", "b" to "B")))
        )

    @Test
    fun `union legs in another order`(al: BufferAllocator) =
        assertBothUnloadAsMerged(al, listOf(mapOf("u" to 1L), mapOf("u" to "x")), listOf(mapOf("u" to "y"), mapOf("u" to 2L)))

    @Test
    fun `conforming output uses the declared dense union tags`(al: BufferAllocator) {
        fun union(name: String) = Field(
            name, FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(3, 17, 42))),
            listOf(Field.notNullable("i64", I64_TYPE), Field.notNullable("utf8", UTF8_TYPE), Field.nullable("null", NULL_TYPE))
        )
        val schema = Schema(listOf(
            union("mixed"), union("wrapped"), union("missing"),
            Field("nested", FieldType.notNullable(STRUCT_TYPE), listOf(Field.notNullable("n", I64_TYPE), union("value")))
        ))
        val rows = listOf(
            mapOf("mixed" to "first", "wrapped" to "one", "nested" to mapOf("n" to 1L, "value" to 11L)),
            mapOf("mixed" to 22L, "wrapped" to "two", "nested" to mapOf("n" to 2L, "value" to "last"))
        )

        Relation.openFromRows(al, rows).use { rel ->
            val selection = intArrayOf(1, 0)
            for ((page, expected) in listOf(rel to rows, rel.select(selection) to rows.reversed())) {
                page.openArrowRecordBatch(al, schema).use { batch ->
                    VectorSchemaRoot.create(schema, al).use { root ->
                        VectorLoader(root).load(batch)
                        ValueVectorUtility.validateFull(root)
                        val missing = root.getVector("missing") as ArrowDenseUnionVector
                        assertEquals(listOf<Byte>(42, 42), (0..<root.rowCount).map(missing::getTypeId))
                        Relation.fromRoot(al, root).use { assertEquals(expected, it.toMaps(SNAKE_CASE_STRING)) }
                    }
                }
            }
        }
    }

    @Test
    fun `a missing union column uses its declared null child name`(al: BufferAllocator) {
        val schema = Schema(listOf(
            Field.notNullable("n", I32_TYPE),
            Field("missing", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(7, 19, 31))),
                listOf(Field.notNullable("undefined", NULL_TYPE), Field.notNullable("i32", I32_TYPE),
                    Field.nullable("absent", NULL_TYPE)))
        ))
        Relation.openFromRows(al, listOf(mapOf("n" to 10), mapOf("n" to 20))).use { rel ->
            val pages = listOf(
                rel to listOf(10, 20),
                rel.select(intArrayOf(1, 0, 1)) to listOf(20, 10, 20),
                rel.select(0, 0) to emptyList()
            )
            for ((page, expected) in pages) {
                page.openArrowRecordBatch(al, schema).use { batch ->
                    VectorSchemaRoot.create(schema, al).use { loaded ->
                        VectorLoader(loaded).load(batch)
                        ValueVectorUtility.validateFull(loaded)
                        val rows = 0..<loaded.rowCount
                        assertEquals(expected, rows.map(loaded.getVector("n")::getObject))
                        val missing = loaded.getVector("missing") as ArrowDenseUnionVector
                        assertEquals(List(expected.size) { 31.toByte() }, rows.map(missing::getTypeId))
                        assertEquals(expected.size, missing.getChild("absent").valueCount)
                        assertEquals(0, missing.getChild("undefined").valueCount)
                    }
                }
            }
        }
    }

    @Test
    fun `missing columns can use legacy required null declarations`(al: BufferAllocator) {
        val schema = Schema(listOf(
            Field.notNullable("empty", NULL_TYPE),
            Field("missing", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(7, 17, 19))),
                listOf(Field.notNullable("i32", I32_TYPE), Field.notNullable("undefined", NULL_TYPE),
                    Field.notNullable("null", NULL_TYPE)))
        ))
        Relation(al).use { rel ->
            rel.endRows(2)
            rel.openArrowRecordBatch(al, schema).use { batch ->
                VectorSchemaRoot.create(schema, al).use { loaded ->
                    VectorLoader(loaded).load(batch)
                    ValueVectorUtility.validateFull(loaded)
                    assertEquals(2, loaded.getVector("empty").valueCount)
                    val missing = loaded.getVector("missing") as ArrowDenseUnionVector
                    assertEquals(listOf<Byte>(19, 19), (0..<loaded.rowCount).map(missing::getTypeId))
                    assertEquals(0, missing.getChild("undefined").valueCount)
                }
            }
        }
    }

    @Test
    fun `timestamp legs in another order`(al: BufferAllocator) {
        val utc = ZonedDateTime.parse("2026-01-01T00:00Z")
        val london = ZonedDateTime.parse("2026-01-01T00:00Z[Europe/London]")
        assertBothUnloadAsMerged(al, listOf(mapOf("t" to utc), mapOf("t" to london)), listOf(mapOf("t" to london), mapOf("t" to utc)))
    }

    @Test
    fun `a nullable single type with nulls, into a union`(al: BufferAllocator) =
        assertBothUnloadAsMerged(al, listOf(mapOf("v" to 1L), mapOf("v" to null)), listOf(mapOf("v" to "s")))

    @Test
    fun `nulls of a nullable scalar use the declared null union child`(al: BufferAllocator) {
        val schema = Schema(listOf(Field(
            "v", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(3, 17, 23, 42))),
            listOf(
                Field.notNullable("i32", I32_TYPE), Field.notNullable("utf8", UTF8_TYPE),
                Field.notNullable("undefined", NULL_TYPE), Field.nullable("null", NULL_TYPE)
            )
        )))
        val values = listOf(7, null, 19, null, null, 42)
        val selection = intArrayOf(1, 5, 0, 1, 2)
        Relation.openFromRows(al, values.map { mapOf("v" to it) }).use { rel ->
            for ((page, expected) in listOf(rel to values, rel.select(selection) to selection.map(values::get))) {
                page.openArrowRecordBatch(al, schema).use { batch ->
                    VectorSchemaRoot.create(schema, al).use { root ->
                        VectorLoader(root).load(batch)
                        ValueVectorUtility.validateFull(root)
                        val union = root.getVector("v") as ArrowDenseUnionVector
                        assertEquals(expected.map { if (it == null) 42.toByte() else 3.toByte() },
                            (0..<root.rowCount).map(union::getTypeId))
                        val typedChild = union.getChild("i32")
                        assertEquals(expected.count { it != null }, typedChild.valueCount)
                        assertEquals(0, typedChild.nullCount)
                        assertEquals(0, union.getChild("undefined").valueCount)
                    }

                    Relation.fromRecordBatch(al, schema, batch).use { decoded ->
                        assertEquals(expected, decoded["v"].asList)
                    }
                }
            }
        }
    }

    @Test
    fun `dense union remaps reached typed nulls and keeps concrete and undefined legs`(al: BufferAllocator) {
        val concrete = Field.notNullable("custom-int", I32_TYPE)
        val undefined = Field.notNullable("undefined", NULL_TYPE)
        val nullLeg = Field.nullable("null", NULL_TYPE)
        val source = Schema(listOf(Field(
            "v", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(11, 13, 17, 23))),
            listOf(concrete, Field.nullable("i32", I32_TYPE), undefined, nullLeg)
        )))
        val target = Schema(listOf(Field(
            "v", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(7, 19, 31, 53))),
            listOf(undefined, nullLeg, Field.notNullable("i32", I32_TYPE), concrete)
        )))

        VectorSchemaRoot.create(source, al).use { root ->
            root.allocateNew()
            val union = root.getVector("v") as ArrowDenseUnionVector
            val typed = union.getChild("i32") as ArrowIntVector
            val tagged = union.getChild("custom-int") as ArrowIntVector
            typed.setSafe(0, 7)
            typed.setNull(1)
            typed.setSafe(2, 19)
            typed.setNull(3)
            tagged.setSafe(0, 99)
            tagged.setSafe(1, 101)
            val tags = byteArrayOf(13, 11, 13, 17, 23, 13, 13, 11)
            val offsets = intArrayOf(0, 0, 1, 0, 0, 1, 2, 1)
            for (row in tags.indices) {
                union.setTypeId(row, tags[row])
                union.setOffset(row, offsets[row])
            }
            root.rowCount = tags.size
            typed.valueCount = 4
            ValueVectorUtility.validateFull(root)

            val expectedTags = byteArrayOf(31, 53, 19, 7, 19, 19, 31, 53)
            val expectedValues = listOf(7, 99, null, null, null, null, 19, 101)
            val selection = intArrayOf(2, 7, 3, 2, 6, 1, 4)
            Relation.fromRoot(al, root).use { relation ->
                for ((page, rows) in listOf(relation to tags.indices.toList(), relation.select(selection) to selection.toList())) {
                    page.openArrowRecordBatch(al, target).use { batch ->
                        VectorSchemaRoot.create(target, al).use { loaded ->
                            VectorLoader(loaded).load(batch)
                            ValueVectorUtility.validateFull(loaded)
                            val output = loaded.getVector("v") as ArrowDenseUnionVector
                            val outRows = 0..<loaded.rowCount
                            assertEquals(rows.map(expectedTags::get), outRows.map(output::getTypeId))
                            assertEquals(rows.map(expectedValues::get), outRows.map(output::getObject))
                            assertEquals(rows.count { expectedTags[it] == 19.toByte() }, output.getChild("null").valueCount)
                            assertEquals(0, output.getChild("i32").nullCount)
                            assertEquals(1, output.getChild("undefined").valueCount)
                            if (page === relation)
                                assertEquals(tagged.dataBuffer.memoryAddress(), output.getChild("custom-int").dataBuffer.memoryAddress())
                        }
                    }
                }
            }
        }
    }

    @Test
    fun `a declared null leg cannot replace a concrete source leg of the same name`(al: BufferAllocator) {
        val source = Field("v", FieldType.notNullable(UNION_TYPE),
            listOf(Field.nullable("i32", I32_TYPE), Field.notNullable("null", I32_TYPE)))
        val target = Field("v", FieldType.notNullable(UNION_TYPE),
            listOf(Field.notNullable("i32", I32_TYPE), Field.nullable("null", NULL_TYPE)))
        Relation(al, source).use { rel ->
            val union = rel["v"] as DenseUnionVector
            union["i32"].writeNull()
            union["null"].writeInt(10)
            rel.endRows(2)
            assertThrows<Fault> { rel.openArrowRecordBatch(al, Schema(listOf(target))).close() }
        }
    }

    @Test
    fun `a required field of an all-null struct is filled in`(al: BufferAllocator) {
        val schema = Schema(listOf(Field("s", FieldType.nullable(STRUCT_TYPE), listOf(Field.notNullable("required", I32_TYPE)))))
        Relation(al, Field.nullable("s", STRUCT_TYPE)).use { rel ->
            rel.endRows(2)
            rel.openArrowRecordBatch(al, schema).use { batch ->
                VectorSchemaRoot.create(schema, al).use { loaded ->
                    VectorLoader(loaded).load(batch)
                    ValueVectorUtility.validateFull(loaded)
                    val s = loaded.getVector("s")
                    assertEquals(listOf(null, null), (0..<loaded.rowCount).map(s::getObject))
                    assertEquals(2, s.getChildrenFromFields().single().valueCount)
                }
            }
        }
    }

    @Test
    fun `a required field a struct's valid row lacks is rejected`(al: BufferAllocator) {
        val schema = Schema(listOf(Field("s", FieldType.nullable(STRUCT_TYPE), listOf(Field.notNullable("required", I32_TYPE)))))
        Relation(al, Field.nullable("s", STRUCT_TYPE)).use { rel ->
            rel["s"].writeNull()
            rel["s"].endStruct()
            rel.endRows(2)
            val fault = assertThrows<Fault> { rel.openArrowRecordBatch(al, schema).close() }
            assertEquals(Keyword.intern("xtdb/page-missing-non-nullable"), fault.data.valAt(Keyword.intern("xtdb.error", "code")))
        }
    }

    @Test
    fun `an all-null struct still rejects a missing required child holding a union without a null leg`(al: BufferAllocator) {
        val union = Field("u", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(3))), listOf(Field.notNullable("i64", I64_TYPE)))
        val schema = Schema(listOf(Field("s", FieldType.nullable(STRUCT_TYPE), listOf(Field("inner", FieldType.notNullable(STRUCT_TYPE), listOf(union))))))
        Relation(al, Field.nullable("s", STRUCT_TYPE)).use { rel ->
            rel.endRows(2)
            val fault = assertThrows<Fault> { rel.openArrowRecordBatch(al, schema).close() }
            assertEquals(Keyword.intern("xtdb/page-missing-non-nullable"), fault.data.valAt(Keyword.intern("xtdb.error", "code")))
        }
    }

    @Test
    fun `an all-null column, into a typed one`(al: BufferAllocator) =
        assertBothUnloadAsMerged(al, listOf(mapOf("v" to null)), listOf(mapOf("v" to 1L)))

    @Test
    fun `an empty list leg`(al: BufferAllocator) =
        assertBothUnloadAsMerged(al, listOf(mapOf("m" to listOf(mapOf("c" to "x")))), listOf(mapOf("m" to "flat")))

    @Test
    fun `extension-typed legs`(al: BufferAllocator) =
        assertBothUnloadAsMerged(
            al,
            listOf(mapOf("k" to Keyword.intern("a"), "id" to UUID.fromString("7c3e2bd8-6c9d-4f0b-9d55-3a5a8d7d0e11"))),
            listOf(mapOf("k" to "s", "id" to 1L))
        )

    @Test
    fun `a selection of a page`(al: BufferAllocator) {
        Relation.openFromRows(al, listOf(mapOf("v" to 1L, "s" to mapOf("x" to 1L)), mapOf("v" to 2L, "s" to mapOf("x" to 2L, "y" to "z")))).use { a ->
            Relation.openFromRows(al, listOf(mapOf("v" to "str", "s" to mapOf("y" to "w")))).use { b ->
                val schema = mergedSchema(a, b)
                assertUnloadsAs(al, a.select(intArrayOf(1)), schema)
                assertUnloadsAs(al, a.select(intArrayOf(1, 0)), schema)
            }
        }
    }
}
