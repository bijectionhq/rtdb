package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.VectorUnloader
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.arrow.VectorType.Companion.listTypeOf
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.structOf
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.arrow.VectorType.Companion.fromLegs
import org.apache.arrow.vector.complex.FixedSizeListVector as ArrowFixedSizeListVector
import org.apache.arrow.vector.complex.ListVector as ArrowListVector
import xtdb.arrow.Vector.Companion.openVector

class ListVectorTest {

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
    fun `a slice appends after the lists it already holds`() {
        ListVector(allocator, "list", false, NullVector($$"$data$")).use { listVec ->
            listVec.writeObject(listOf(1, 2))
            listVec.writeObject(listOf(3))

            listVec.openSlice(allocator).use { slice ->
                slice.writeObject(listOf(4, 5))

                assertEquals(listOf(listOf(1, 2), listOf(3), listOf(4, 5)), slice.asList)
            }

            assertEquals(listOf(listOf(1, 2), listOf(3)), listVec.asList, "the vector it was taken from is unchanged")
        }
    }

    @Test
    fun `a sliced IPC page can append nested lists and their UTF-8 elements`() {
        val original = listOf(listOf("alpha", "beta"), emptyList())
        val appended = listOf(listOf("gamma"), listOf("delta", "epsilon"))
        val field = "items" ofType maybe(listTypeOf(listTypeOf(VectorType.UTF8)))

        Relation(allocator, field).use { source ->
            source.writeRow(mapOf("items" to listOf(listOf("skipped"))))
            source.writeRow(mapOf("items" to original))
            source.writeRow(mapOf("items" to null))

            Relation.openFromArrowStream(allocator, source.toArrowStream(1, 2).toByteArray()).use { loaded ->
                loaded.writeRow(mapOf("items" to appended))

                val expected = listOf(original, null, appended)
                assertEquals(expected, loaded["items"].asList)
                Relation.openFromArrowStream(allocator, loaded.asArrowStream).use { roundTrip ->
                    assertEquals(expected, roundTrip["items"].asList)
                }
            }
        }
    }

    @Test
    fun `an Arrow Java list can append before the source exports its buffers`() {
        val field = "items" ofType maybe(listTypeOf(VectorType.UTF8))
        VectorSchemaRoot.create(Schema(listOf(field)), allocator).use { root ->
            root.allocateNew()
            val items = root.getVector("items") as ArrowListVector
            val values = items.dataVector as VarCharVector
            items.startNewValue(0)
            values.setSafe(0, "alpha".toByteArray())
            values.setSafe(1, "beta".toByteArray())
            items.endValue(0, 2)
            root.rowCount = 1

            Relation.fromRoot(allocator, root).use { loaded ->
                loaded.writeRow(mapOf("items" to listOf("gamma")))

                assertEquals(listOf(listOf("alpha", "beta"), listOf("gamma")), loaded["items"].asList)
            }
        }
    }

    @Test
    fun `an imported fixed size list retains its child values through IPC and append`() {
        val child = Field($$"$data$", FieldType.notNullable(I64_TYPE), emptyList())
        val field = Field("items", FieldType.nullable(ArrowType.FixedSizeList(2)), listOf(child))
        val first = listOf(101L, -23L)
        val original = listOf(first, null)
        val appended = listOf(7L, 8L)
        val expected = original + listOf(appended)

        VectorSchemaRoot.create(Schema(listOf(field)), allocator).use { root ->
            root.allocateNew()
            val items = root.getVector("items") as ArrowFixedSizeListVector
            val values = items.dataVector as BigIntVector
            items.setNotNull(0)
            items.setNull(1)
            root.rowCount = original.size
            val elements = first + listOf(0L, 0L)
            allocator.buffer(elements.size.toLong() * Long.SIZE_BYTES).use { data ->
                elements.forEachIndexed { idx, value -> data.setLong(idx.toLong() * Long.SIZE_BYTES, value) }
                values.loadFieldBuffers(ArrowFieldNode(elements.size.toLong(), 0), listOf(allocator.empty, data))
            }

            Relation.fromRoot(allocator, root).use { loaded ->
                Relation.openFromArrowStream(allocator, loaded.asArrowStream).use { roundTrip ->
                    assertEquals(original, roundTrip["items"].asList)
                }

                loaded.writeRow(mapOf("items" to appended))

                assertEquals(expected, loaded["items"].asList)
                Relation.openFromArrowStream(allocator, loaded.asArrowStream).use { roundTrip ->
                    assertEquals(expected, roundTrip["items"].asList)
                }
            }
        }
    }

    @Test
    fun `list of struct elements copies each element across a mid-stream child promotion`() {
        val type = listTypeOf(structOf("k" to VectorType.I64, "n" to maybe(VectorType.UTF8)))
        val longRows = listOf(
            listOf(mapOf("k" to 1L, "n" to "a"), mapOf("k" to 2L)),
            listOf(mapOf("k" to 3L), mapOf("k" to 4L, "n" to "d")),
            listOf(mapOf("k" to 5L, "n" to "e"), mapOf("k" to 6L)),
        )
        val stringRow = listOf(mapOf("k" to "x"), mapOf("k" to "y", "n" to "z"))

        allocator.openVector("src", type).use { src ->
            longRows.forEach { src.writeObject(it) }

            allocator.openVector("dst", type).use { dst ->
                val reader = src.valueReader()

                reader.pos = 0
                dst.writeValue(reader)
                reader.pos = 1
                dst.writeValue(reader)
                dst.writeObject(stringRow)
                reader.pos = 2
                dst.writeValue(reader)

                assertEquals(listOf(longRows[0], longRows[1], stringRow, longRows[2]), dst.asList)
            }
        }
    }

    @Test
    fun `promotes el-vector`() {
        ListVector(allocator, "list", false, NullVector($$"$data$")).use { listVec ->
            listVec.writeObject(listOf(1, 2, 3))
            listVec.writeObject(listOf(4, 5, "6"))
            assertEquals(listOf(listOf(1, 2, 3), listOf(4, 5, "6")), listVec.asList)

            assertEquals(
                "list" ofType listTypeOf(fromLegs(VectorType.I32, VectorType.UTF8)),
                listVec.field
            )
        }
    }

    @Test
    fun `promotes el-vector with a null already written`() {
        ListVector(allocator, "list", false, NullVector("\$data\$")).use { listVec ->
            listVec.writeObject(listOf(null))
            listVec.writeObject(listOf(1, 2, 3))

            assertEquals(listOf(listOf(null), listOf(1, 2, 3)), listVec.asList)
        }
    }

    // xtdb.expression's list comparisons emit a read that faults on a bottom element type, relying on
    // this to keep their `.size` gate exact - so promotion here is not a local change (#5948).
    @Test
    fun `a bottom el-type and a non-empty list cannot coexist`() {
        ListVector(allocator, "list", false, NullVector($$"$data$", false)).use { listVec ->
            listVec.writeObject(emptyList<Any>())
            assertEquals(listTypeOf(VectorType.Nothing), listVec.type)

            listVec.writeObject(listOf(1))
            assertEquals(listTypeOf(VectorType.I32), listVec.type, "the first element promotes it")
        }
    }

    @Test
    fun `an empty list's batch survives Arrow's unloader without moving the shared empty buffer`() {
        Relation(allocator, listOf(ListVector(allocator, "l", false, NullVector($$"$data$"))), 0).use { rel ->
            rel.openAsRoot(allocator).use { root ->
                VectorUnloader(root).recordBatch.use { rb -> rb.buffers.forEach { it.nioBuffer() } }
            }
        }

        assertEquals(0, allocator.empty.writerIndex())
    }

    @Test
    fun `an empty list leg's batch survives Arrow's unloader without moving the shared empty buffer`() {
        Relation.openFromRows(allocator, listOf(mapOf("l" to listOf(1L), "u" to listOf("a")), mapOf("u" to 1L))).use { rel ->
            Relation(allocator, rel.schema).use { empty ->
                for (r in listOf(empty, rel)) {
                    r.openAsRoot(allocator).use { root ->
                        VectorUnloader(root).recordBatch.use { rb -> rb.buffers.forEach { it.nioBuffer() } }
                    }
                }
            }
        }

        assertEquals(0, allocator.empty.writerIndex())
    }
}
