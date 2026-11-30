package xtdb.arrow

import io.kotest.matchers.shouldBe
import io.kotest.property.Arb
import io.kotest.property.arbitrary.*
import io.kotest.property.checkAll
import kotlinx.coroutines.test.runTest
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.VectorUnloader
import org.apache.arrow.vector.ipc.ArrowFileWriter
import org.apache.arrow.vector.ipc.ArrowStreamWriter
import org.apache.arrow.vector.types.UnionMode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.arrow.metadata.MetadataFlavour
import xtdb.util.Hasher
import java.io.ByteArrayOutputStream
import java.nio.channels.Channels
import org.apache.arrow.vector.complex.DenseUnionVector as ArrowDenseUnionVector
import org.apache.arrow.vector.complex.StructVector as ArrowStructVector

class DenseUnionVectorTest {
    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    @Test
    fun testDenseUnionVector() {
        DenseUnionVector(
            allocator, "duv",
            listOf(
                IntVector.open(allocator, "i32", false),
                Utf8Vector(allocator, "utf8", true)
            )
        ).use { duv ->
            val i32Leg = duv.vectorFor("i32")
            val utf8Leg = duv.vectorFor("utf8")

            i32Leg.writeInt(12)
            utf8Leg.writeObject("hello")
            utf8Leg.writeObject("world!")
            i32Leg.writeInt(34)
            utf8Leg.writeNull()

            assertEquals(5, duv.valueCount)
            assertEquals(listOf(12, 34), i32Leg.asList)
            assertEquals(listOf("hello", "world!", null), utf8Leg.asList)
            assertEquals(listOf(12, "hello", "world!", 34, null), duv.asList)

            assertEquals(listOf(0, 1, 1, 0, 1).map { it.toByte() }, duv.typeIds())
            assertEquals(listOf(0, 0, 1, 1, 2), duv.offsets())
        }
    }

    @Test
    fun `Arrow Java imports remap nested union tags by leg name before IPC round trip`() {
        val unionField = Field(
            "value", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(42, 3, 97))),
            listOf(
                Field("i64", FieldType.notNullable(I64_TYPE), emptyList()),
                Field("utf8", FieldType.notNullable(UTF8_TYPE), emptyList()),
                Field("null", FieldType.nullable(NULL_TYPE), emptyList())
            )
        )
        val structField = Field("record", FieldType.nullable(STRUCT_TYPE), listOf(unionField))
        VectorSchemaRoot.create(Schema(listOf(structField)), allocator).use { root ->
            root.allocateNew()
            val struct = root.getVector("record") as ArrowStructVector
            val union = struct.getChild("value") as ArrowDenseUnionVector
            val longs = union.getChild("i64") as BigIntVector
            longs.setSafe(0, 11L)
            longs.setSafe(1, 22L)
            (union.getChild("utf8") as VarCharVector).setSafe(0, "text".toByteArray())

            val tags = listOf<Byte>(42, 3, 97, 42)
            val offsets = listOf(0, 0, 0, 1)
            for (row in tags.indices) {
                struct.setIndexDefined(row)
                union.setTypeId(row, tags[row])
                union.setOffset(row, offsets[row])
            }
            root.rowCount = tags.size + 1

            val expected = listOf<Map<String, Any>?>(
                mapOf("value" to 11L), mapOf("value" to "text"), emptyMap(), mapOf("value" to 22L), null
            )
            Relation.fromRoot(allocator, root).use { rel ->
                assertEquals(expected, rel["record"].asList)

                Relation.openFromArrowStream(allocator, rel.asArrowStream).use { roundTrip ->
                    assertEquals(expected, roundTrip["record"].asList)
                }
            }

            Relation(allocator, root.schema).use { rel ->
                rel.loadFromArrow(root)
                assertEquals(expected, rel["record"].asList)
            }

            assertEquals(tags, tags.indices.map(union::getTypeId))
        }
    }

    @Test
    fun `Arrow loaders resolve explicit tags in nested dense unions`() {
        val unionField = Field(
            "value", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(42, 3))),
            listOf(Field.notNullable("i64", I64_TYPE), Field.notNullable("utf8", UTF8_TYPE))
        )
        val schema = Schema(listOf(Field("record", FieldType.nullable(STRUCT_TYPE), listOf(unionField))))
        VectorSchemaRoot.create(schema, allocator).use { root ->
            root.allocateNew()
            val struct = root.getVector("record") as ArrowStructVector
            val union = struct.getChild("value") as ArrowDenseUnionVector
            (union.getChild("i64") as BigIntVector).setSafe(0, 11L)
            (union.getChild("utf8") as VarCharVector).setSafe(0, "text".toByteArray())
            struct.setIndexDefined(0)
            struct.setIndexDefined(1)
            union.setTypeId(0, 42)
            union.setTypeId(1, 3)
            union.setOffset(0, 0)
            union.setOffset(1, 0)
            root.rowCount = 2
            val expected = listOf(mapOf("value" to 11L), mapOf("value" to "text"))

            VectorUnloader(root).recordBatch.use { batch ->
                Relation.fromRecordBatch(allocator, schema, batch).use { rel ->
                    assertEquals(expected, rel["record"].asList)
                }
            }

            val stream = ByteArrayOutputStream()
            ArrowStreamWriter(root, null, stream).use { writer ->
                writer.start()
                writer.writeBatch()
                writer.end()
            }
            Relation.openFromArrowStream(allocator, stream.toByteArray()).use { rel ->
                assertEquals(expected, rel["record"].asList)
                rel.openArrowRecordBatch().use(rel::load)
                assertEquals(expected, rel["record"].asList)
            }

            val file = ByteArrayOutputStream()
            ArrowFileWriter(root, null, Channels.newChannel(file)).use { writer ->
                writer.start()
                writer.writeBatch()
                writer.end()
            }
            Relation.loader(allocator, file.toByteArray()).use { loader ->
                loader.loadPage(0, allocator).use { rel ->
                    assertEquals(expected, rel["record"].asList)
                }
            }
        }
    }

    @Test
    fun `IPC omits unreachable child rows from an imported empty dense union`() {
        val field = Field(
            "value", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(42))),
            listOf(Field.notNullable("i64", I64_TYPE))
        )
        VectorSchemaRoot.create(Schema(listOf(field)), allocator).use { root ->
            root.allocateNew()
            val union = root.getVector("value") as ArrowDenseUnionVector
            (union.getChild("i64") as BigIntVector).apply {
                setSafe(0, 10L)
                setSafe(1, 20L)
                valueCount = 2
            }
            union.validateFull()

            Relation.fromRoot(allocator, root).use { loaded ->
                val child = (loaded["value"] as DenseUnionVector).vectors.single()
                assertEquals(listOf(10L, 20L), child.asList)
                val stream = loaded.toArrowStream().toByteArray()

                Relation(allocator, loaded.schema).use { empty ->
                    assertArrayEquals(empty.toArrowStream().toByteArray(), stream)
                }
                Relation.openFromArrowStream(allocator, stream).use { decoded ->
                    assertEquals(0, decoded.rowCount)
                    assertEquals(0, (decoded["value"] as DenseUnionVector).vectors.single().valueCount)
                }
                assertEquals(listOf(10L, 20L), child.asList)
            }
        }
    }

    @Test
    fun `IPC slices compact the selected child offsets of an imported dense union`() {
        val unionField = Field(
            "value", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(42, 3))),
            listOf(
                Field("i64", FieldType.nullable(I64_TYPE), emptyList()),
                Field("utf8", FieldType.notNullable(UTF8_TYPE), emptyList())
            )
        )
        val structField = Field("record", FieldType.nullable(STRUCT_TYPE), listOf(unionField))
        VectorSchemaRoot.create(Schema(listOf(structField)), allocator).use { root ->
            root.allocateNew()
            val struct = root.getVector("record") as ArrowStructVector
            val union = struct.getChild("value") as ArrowDenseUnionVector
            val longs = union.getChild("i64") as BigIntVector
            repeat(7) { idx -> longs.setSafe(idx, (idx + 100).toLong()) }
            longs.setNull(4)
            val strings = union.getChild("utf8") as VarCharVector
            strings.setSafe(0, "first".toByteArray())
            strings.setSafe(1, "second".toByteArray())

            val tags = listOf<Byte>(42, 3, 42, 3, 42)
            val childOffsets = listOf(1, 0, 4, 1, 5)
            for (row in tags.indices) {
                struct.setIndexDefined(row)
                union.setTypeId(row, tags[row])
                union.setOffset(row, childOffsets[row])
            }
            root.rowCount = tags.size
            longs.valueCount = 7

            Relation.fromRoot(allocator, root).use { rel ->
                fun assertRange(start: Int, len: Int, offsets: List<Int>, expectedLongs: List<Long?>) {
                    val bytes = rel.toArrowStream(start, len).toByteArray()
                    Relation.openFromArrowStream(allocator, bytes).use { roundTrip ->
                        assertEquals(rel.select(start, len).asMaps, roundTrip.asMaps)
                        assertEquals(rel.schema, roundTrip.schema)

                        val child = roundTrip["record"].vectorFor("value") as DenseUnionVector
                        assertEquals(offsets, child.offsets())
                        assertEquals(expectedLongs, child.vectors.single { it.name == "i64" }.asList)
                    }
                }

                assertRange(0, 2, listOf(0, 0), listOf(101L))
                assertRange(0, 4, listOf(0, 0, 1, 1), listOf(101L, null))
                assertRange(2, 3, listOf(0, 0, 1), listOf(null, 105L))
            }
        }
    }

    @Test
    fun `IPC slices preserve typed null tags inside a gapped struct leg`() {
        val typed = Field(
            "union", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(42, 3))),
            listOf(
                Field("i64", FieldType.nullable(I64_TYPE), emptyList()),
                Field("untyped", FieldType.nullable(NULL_TYPE), emptyList())
            )
        )
        val wrapped = Field("wrapped", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(9))), listOf(typed))
        val record = Field("struct", FieldType.nullable(STRUCT_TYPE), listOf(wrapped))
        val outer = Field("outer", FieldType.notNullable(ArrowType.Union(UnionMode.Dense, intArrayOf(7))), listOf(record))
        VectorSchemaRoot.create(Schema(listOf(outer)), allocator).use { root ->
            root.allocateNew()
            val source = root.getVector("outer") as ArrowDenseUnionVector
            val records = source.getChild("struct") as ArrowStructVector
            val wrappers = records.getChild("wrapped") as ArrowDenseUnionVector
            val values = wrappers.getChild("union") as ArrowDenseUnionVector
            val longs = values.getChild("i64") as BigIntVector
            longs.setSafe(0, 10L)
            longs.setNull(1)
            longs.setSafe(2, 20L)
            longs.setSafe(3, 30L)
            val typeIds = listOf<Byte>(42, 42, 42, 3, 42)
            val offsets = listOf(0, 1, 2, 0, 3)
            for (row in typeIds.indices) {
                records.setIndexDefined(row)
                wrappers.setTypeId(row, 9)
                wrappers.setOffset(row, row)
                values.setTypeId(row, typeIds[row])
                values.setOffset(row, offsets[row])
            }
            listOf(1, 3, 4).forEachIndexed { row, offset ->
                source.setTypeId(row, 7)
                source.setOffset(row, offset)
            }
            root.rowCount = 3
            records.valueCount = typeIds.size
            wrappers.valueCount = typeIds.size
            values.valueCount = typeIds.size

            Relation.fromRoot(allocator, root).use { rel ->
                val bytes = rel.toArrowStream(0, 2).toByteArray()
                Relation.openFromArrowStream(allocator, bytes).use { roundTrip ->
                    assertEquals(rel.schema, roundTrip.schema)
                    val compact = (roundTrip["outer"] as DenseUnionVector).vectors.single()
                    val union = (compact.vectorFor("wrapped") as DenseUnionVector).vectors.single() as DenseUnionVector
                    assertEquals(2, compact.valueCount)
                    assertEquals(listOf("i64", "untyped"), List(union.valueCount, union::getLeg))
                    assertEquals(listOf(0, 0), union.offsets())
                    assertEquals(listOf(true, true), List(union.valueCount, union::isNull))
                }
            }
        }
    }

    @Test
    fun `a bytes leg's metadata hashes the union rows a selection picks from that leg, in selection order`() {
        DenseUnionVector(
            allocator, "duv",
            listOf(
                IntVector.open(allocator, "i32", false),
                Utf8Vector(allocator, "utf8", true)
            )
        ).use { duv ->
            val i32Leg = duv.vectorFor("i32")
            val utf8Leg = duv.vectorFor("utf8")

            i32Leg.writeInt(12)
            utf8Leg.writeObject("hello")
            utf8Leg.writeObject("world!")
            i32Leg.writeInt(34)
            utf8Leg.writeNull()

            val bytes = duv.metadataFlavours.filterIsInstance<MetadataFlavour.Bytes>().single()

            fun hashes(hasher: Hasher, sel: IntArray?) =
                IntVector.open(allocator, "out", false).use { out ->
                    bytes.hashTo(out, hasher, sel)
                    out.asList
                }

            for (hasher in listOf(Hasher.Xx(), Hasher.Murmur3())) {
                assertEquals(listOf(4, 2).map { duv.hashCode(it, hasher) }, hashes(hasher, intArrayOf(4, 0, 2, 3)))
                assertEquals(listOf(1, 2, 4).map { duv.hashCode(it, hasher) }, hashes(hasher, null))
            }
        }
    }

    @Test
    fun `value reader follows each row's leg`() {
        DenseUnionVector(
            allocator, "duv",
            listOf(
                IntVector.open(allocator, "i32", false),
                Utf8Vector(allocator, "utf8", true)
            )
        ).use { duv ->
            val i32Leg = duv.vectorFor("i32")
            val utf8Leg = duv.vectorFor("utf8")

            i32Leg.writeInt(12)
            utf8Leg.writeObject("hello")
            utf8Leg.writeNull()
            i32Leg.writeInt(34)

            val rdr = duv.valueReader()

            fun readAt(pos: Int): Triple<String?, Boolean, Any?> {
                rdr.pos = pos
                return Triple(rdr.leg, rdr.isNull, if (rdr.isNull) null else rdr.readObject())
            }

            assertEquals(
                listOf(Triple("i32", false, 12), Triple("utf8", false, "hello"),
                    Triple("utf8", true, null), Triple("i32", false, 34)),
                listOf(0, 1, 2, 3).map(::readAt)
            )

            assertEquals(Triple("i32", false, 34), readAt(3))
            assertEquals(Triple("utf8", false, "hello"), readAt(1))
            assertEquals(34, rdr.also { it.pos = 3 }.readInt())
        }
    }

    private fun ValueReader.present() = Pair(leg, if (isNull) null else readObject())

    @Test
    fun `value reader positions across absent rows and reads the present rows after them`() {
        openDuv(listOf(12L, Undefined, "hello", Undefined, Undefined, null, 34L)).use { duv ->
            val expected = listOf(
                Pair("i64", 12L), Pair("utf8", "hello"), Pair("null", null), Pair("i64", 34L)
            )
            val presentRows = intArrayOf(0, 2, 5, 6)

            val rdr = duv.valueReader()
            assertEquals(
                expected,
                (0..<duv.valueCount).mapNotNull { idx ->
                    rdr.pos = idx
                    if (idx in presentRows) rdr.present() else null
                },
                "direct"
            )

            assertEquals(
                expected,
                duv.valueReader().asSequence().mapNotNull { row ->
                    if (row.pos in presentRows) row.present() else null
                }.toList(),
                "iterated"
            )

            val sel = intArrayOf(1, 6, 3, 0, 4, 2)
            assertEquals(
                listOf(Pair("i64", 34L), Pair("i64", 12L), Pair("utf8", "hello")),
                duv.select(sel).valueReader().asSequence().mapNotNull { row ->
                    if (sel[row.pos] in presentRows) row.present() else null
                }.toList(),
                "select(IntArray)"
            )
        }
    }

    @Test
    fun `a leg's value reader positions across other legs' rows and absent rows`() {
        DenseUnionVector(allocator, "duv").use { duv ->
            val structLeg = duv.vectorFor("struct", STRUCT_TYPE, true)
            structLeg.writeObject(mapOf("a" to 1L))
            repeat(2000) { duv.writeObject(it.toLong()) }
            duv.writeUndefined()
            structLeg.writeObject(mapOf("a" to 2L))

            val structRows = setOf(0, duv.valueCount - 1)

            val rdr = structLeg.valueReader()
            assertEquals(
                listOf(1L, 2L),
                (0..<duv.valueCount).mapNotNull { idx ->
                    rdr.pos = idx
                    assertEquals(structLeg.isNull(idx), rdr.isNull, "isNull at $idx")
                    if (idx in structRows) rdr.readStruct().getValue("a").readLong() else null
                }
            )
        }
    }

    @Test
    fun `value reader on an absent row reads as the vector's own getters do`() {
        openDuv(listOf(12L, Undefined)).use { duv ->
            val rdr = duv.valueReader().also { it.pos = 1 }

            assertNull(duv.getLeg(1))
            assertNull(rdr.leg)
            assertEquals(true, duv.isNull(1))
            assertEquals(true, rdr.isNull)

            assertThrows<IllegalStateException> { duv.getObject(1) }
            assertThrows<IllegalStateException> { rdr.readObject() }
            assertThrows<NullPointerException> { duv.getLong(1) }
            assertThrows<NullPointerException> { rdr.readLong() }
        }
    }

    @Test
    fun `scalar into DUV #3609`() {
        IntVector.open(allocator, "my-int", false).use { myIntVec ->
            myIntVec.writeInt(32)
            myIntVec.writeInt(64)

            DenseUnionVector(
                allocator, "dest",
                listOf(
                    Utf8Vector(allocator, "utf8", false),
                    IntVector.open(allocator, "i32", true)
                )
            ).use { destVec ->
                myIntVec.rowCopier(destVec).run {
                    copyRow(1)
                    copyRow(0)
                }

                assertEquals(listOf(64, 32), destVec.asList)
            }
        }
    }

    @Test
    fun `nullable mono into DUV`() {
        DoubleVector(allocator, "dbl", true).use { dblVec ->
            dblVec.writeDouble(3.14)
            dblVec.writeNull()
            dblVec.writeDouble(2.71)

            DenseUnionVector(
                allocator, "dest",
                listOf(DoubleVector(allocator, "f64", true))
            ).use { destVec ->
                dblVec.rowCopier(destVec).run {
                    copyRow(0)
                    copyRow(1)
                    copyRow(2)
                }

                assertEquals(listOf(3.14, null, 2.71), destVec.asList)
            }
        }
    }


    @Test
    fun `from null into duv vector`() {
        NullVector("v1").use { nullVector ->
            nullVector.writeNull()
            nullVector.writeNull()
            nullVector.writeNull()

            DenseUnionVector(
                allocator, "v2",
                listOf(LongVector(allocator, "i64", true))
            ).use { copy ->
                val copier = nullVector.rowCopier(copy)
                copier.copyRow(0)
                copier.copyRow(1)
                copier.copyRow(2)

                assertEquals(3, copy.valueCount)
                assertNull(copy.getObject(1))
            }
        }
    }

    @Test
    fun `from nullable duv vector to mono vector`() {
        DenseUnionVector(
            allocator, "v1",
            listOf(
                NullVector("null"),
                IntVector.open(allocator, "i32", false),
            )
        ).use { duv ->
            val intLeg = duv.vectorFor("i32")
            val nullLeg = duv.vectorFor("null")
            intLeg.writeInt(12)
            nullLeg.writeNull()
            intLeg.writeInt(34)

            assertEquals(3, duv.valueCount)

            IntVector.open(allocator, "mono", true).use { mono ->
                duv.rowCopier(mono).run {
                    copyRow(0)
                    copyRow(1)
                    copyRow(2)
                }

                assertEquals(listOf(1, 0, 1).map { it.toByte() }, duv.typeIds())
                assertEquals(listOf(12, null, 34), mono.asList)
            }
        }

        DenseUnionVector(
            allocator, "v1",
            listOf(
                NullVector("null"),
                StructVector(allocator, "struct", false,
                    linkedMapOf(
                        "a" to IntVector.open(allocator, "i32", false),
                        "b" to IntVector.open(allocator, "i32", false)
                    )
                ),
            )
        ).use { duv ->
            val obj1 = mapOf("a" to 1, "b" to 2)
            val obj2 = mapOf("a" to 3, "b" to 4)

            val structLeg = duv.vectorFor("struct")
            val nullLeg = duv.vectorFor("null")
            structLeg.writeObject(obj1)
            nullLeg.writeNull()
            structLeg.writeObject(obj2)

            assertEquals(3, duv.valueCount)

            StructVector(allocator, "mono", true,
                linkedMapOf(
                    "a" to IntVector.open(allocator, "i32", false),
                    "b" to IntVector.open(allocator, "i32", false)
                )
            ).use { mono ->
                duv.rowCopier(mono).run {
                    copyRow(0)
                    copyRow(1)
                    copyRow(2)
                }

                assertEquals(listOf(1, 0, 1).map { it.toByte() }, duv.typeIds())
                assertEquals(listOf(obj1, null, obj2), mono.asList)
            }
        }

        DenseUnionVector(
            allocator, "v1",
            listOf(
                NullVector("null"),
                ListVector(allocator, "list", false, IntVector.open(allocator, "i32", false))
            ),
        )
        .use { duv ->
            val obj1 = listOf(1, 2)
            val obj2 = emptyList<Int>()

            val structLeg = duv.vectorFor("list")
            val nullLeg = duv.vectorFor("null")
            structLeg.writeObject(obj1)
            nullLeg.writeNull()
            structLeg.writeObject(obj2)

            assertEquals(3, duv.valueCount)

            ListVector(allocator, "list", false, IntVector.open(allocator, "i32", false)).use { mono ->
                duv.rowCopier(mono).run {
                    copyRow(0)
                    copyRow(1)
                    copyRow(2)
                }

                assertEquals(listOf(1, 0, 1).map { it.toByte() }, duv.typeIds())
                assertEquals(listOf(obj1, null, obj2), mono.asList)
            }
        }
    }

    @Test
    fun `copy whole DUV into empty DUV`() {
        DenseUnionVector(
            allocator, "src",
            listOf(
                IntVector.open(allocator, "i32", false),
                Utf8Vector(allocator, "utf8", true)
            )
        ).use { src ->
            src.vectorFor("i32").writeInt(12)
            src.vectorFor("utf8").writeObject("hello")
            src.vectorFor("i32").writeInt(34)
            src.vectorFor("utf8").writeNull()

            DenseUnionVector(
                allocator, "dest",
                listOf(
                    IntVector.open(allocator, "i32", false),
                    Utf8Vector(allocator, "utf8", true)
                )
            ).use { dest ->
                src.rowCopier(dest).copyRange(0, src.valueCount)

                assertEquals(src.valueCount, dest.valueCount)
                assertEquals(src.asList, dest.asList)
                assertEquals(src.typeIds(), dest.typeIds())
                assertEquals(src.offsets(), dest.offsets())
            }
        }
    }

    @Test
    fun `copy whole DUV into DUV with existing rows`() {
        DenseUnionVector(
            allocator, "src",
            listOf(
                IntVector.open(allocator, "i32", false),
                Utf8Vector(allocator, "utf8", true)
            )
        ).use { src ->
            src.vectorFor("i32").writeInt(12)
            src.vectorFor("utf8").writeObject("hello")
            src.vectorFor("i32").writeInt(34)

            DenseUnionVector(
                allocator, "dest",
                listOf(
                    IntVector.open(allocator, "i32", false),
                    Utf8Vector(allocator, "utf8", true)
                )
            ).use { dest ->
                dest.vectorFor("utf8").writeObject("existing")
                dest.vectorFor("i32").writeInt(99)

                assertEquals(2, dest.valueCount)

                src.rowCopier(dest).copyRange(0, src.valueCount)

                assertEquals(5, dest.valueCount)
                assertEquals(listOf("existing", 99, 12, "hello", 34), dest.asList)
                assertEquals(listOf(1, 0, 0, 1, 0).map { it.toByte() }, dest.typeIds())
                assertEquals(listOf(0, 0, 1, 1, 2), dest.offsets())
            }
        }
    }

    private object Undefined

    private val arbScalar: Arb<Any?> =
        Arb.choice(
            Arb.constant(null), Arb.long(-3L..3L), Arb.string(0..3), Arb.boolean(), Arb.numericDouble(),
            Arb.list(Arb.long(-3L..3L), 0..3)
        )

    private fun arbDoc(depth: Int): Arb<Map<String, Any?>> =
        Arb.map(Arb.element("a", "b", "c"), if (depth == 0) arbScalar else Arb.choice(arbScalar, arbDoc(depth - 1)), 0, 3)

    private val arbRow: Arb<Any?> = Arb.choice(arbScalar, arbDoc(2), Arb.constant(Undefined))

    private fun openDuv(rows: List<Any?>) =
        DenseUnionVector(allocator, "docs").apply {
            for (row in rows) if (row === Undefined) writeUndefined() else writeObject(row)
        }

    private val DenseUnionVector.rows
        get() = (0..<valueCount).map { if (getTypeId(it) < 0) Undefined else getObject(it) }

    private fun checkSameValuesAsCopyRow(srcRows: List<Any?>, destRows: List<Any?>, sel: IntArray, copy: (RowCopier) -> Unit) {
        openDuv(srcRows).use { src ->
            openDuv(destRows).use { perRow ->
                openDuv(destRows).use { batched ->
                    val perRowCopier = src.rowCopier(perRow)
                    sel.forEach { perRowCopier.copyRow(it) }

                    copy(src.rowCopier(batched))

                    batched.rows shouldBe perRow.rows
                }
            }
        }
    }

    @Test
    fun `copyRows reads back the same values as copyRow`() = runTest {
        checkAll(arbitrary {
            val srcRows = Arb.list(arbRow, 0..40).bind()
            val destRows = Arb.list(arbRow, 0..4).bind()
            val sel = if (srcRows.isEmpty()) IntArray(0) else Arb.list(Arb.int(srcRows.indices), 0..48).bind().toIntArray()
            val split = Arb.int(0..sel.size).bind()
            Triple(srcRows, destRows, sel to split)
        }) { (srcRows, destRows, selSplit) ->
            val (sel, split) = selSplit

            checkSameValuesAsCopyRow(srcRows, destRows, sel) { copier ->
                copier.copyRows(sel.copyOfRange(0, split))
                copier.copyRows(sel.copyOfRange(split, sel.size))
            }
        }
    }

    @Test
    fun `copyRange over part of the source reads back the same values as copyRow`() = runTest {
        checkAll(arbitrary {
            val srcRows = Arb.list(arbRow, 1..40).bind()
            val destRows = Arb.list(arbRow, 0..4).bind()
            val start = Arb.int(0..srcRows.size).bind()
            val len = Arb.int(0..srcRows.size - start - (if (start == 0) 1 else 0)).bind()
            Triple(srcRows, destRows, start to len)
        }) { (srcRows, destRows, range) ->
            val (start, len) = range

            checkSameValuesAsCopyRow(srcRows, destRows, IntArray(len) { start + it }) { copier ->
                copier.copyRange(start, len)
            }
        }
    }

    @Test
    fun `getAsLong and readAsLong read each row through its own integer leg`() {
        DenseUnionVector(
            allocator, "duv",
            listOf(
                ShortVector(allocator, "i16", false),
                IntVector.open(allocator, "i32", false),
                LongVector(allocator, "i64", false)
            )
        ).use { duv ->
            duv.vectorFor("i16").writeShort(-12)
            duv.vectorFor("i32").writeInt(Int.MIN_VALUE)
            duv.vectorFor("i64").writeLong(Long.MAX_VALUE)

            val expected = listOf(-12L, Int.MIN_VALUE.toLong(), Long.MAX_VALUE)

            List(3) { duv.getAsLong(it) } shouldBe expected

            val selected = duv.select(intArrayOf(2, 0))
            List(2) { selected.getAsLong(it) } shouldBe listOf(Long.MAX_VALUE, -12L)

            val rdr = duv.valueReader()
            List(3) { rdr.pos = it; rdr.readAsLong() } shouldBe expected
        }
    }

    @Test
    fun `getAsDouble and readAsDouble read each row through its own floating-point leg`() {
        DenseUnionVector(
            allocator, "duv",
            listOf(
                FloatVector(allocator, "f32", false),
                DoubleVector(allocator, "f64", false)
            )
        ).use { duv ->
            duv.vectorFor("f32").writeFloat(1.5f)
            duv.vectorFor("f64").writeDouble(-2.25)

            val expected = listOf(1.5, -2.25)

            List(2) { duv.getAsDouble(it) } shouldBe expected

            val selected = duv.select(intArrayOf(1, 0))
            List(2) { selected.getAsDouble(it) } shouldBe expected.reversed()

            val rdr = duv.valueReader()
            List(2) { rdr.pos = it; rdr.readAsDouble() } shouldBe expected
        }
    }
}
