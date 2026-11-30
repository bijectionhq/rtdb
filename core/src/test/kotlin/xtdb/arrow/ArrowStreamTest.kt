package xtdb.arrow

import com.google.protobuf.ByteString
import io.kotest.assertions.withClue
import io.kotest.matchers.shouldBe
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.test.AllocatorResolver
import java.nio.channels.Channels
import java.util.UUID
import org.apache.arrow.vector.complex.ListVector as ArrowListVector

@ExtendWith(AllocatorResolver::class)
class ArrowStreamTest {

    private fun BufferAllocator.reload(rel: RelationReader, startIdx: Int, len: Int, flat: Boolean = false) =
        Relation.StreamLoader(this, rel.toArrowStream(startIdx, len).let { if (flat) ByteString.copyFrom(it.toByteArray()) else it }.asChannel).use { loader ->
            Relation(this, loader.schema).use { out ->
                loader.loadNextPage(out) shouldBe true
                out.rowCount shouldBe len
                out.asMaps
            }
        }

    private fun BufferAllocator.assertEveryRangeReloads(rel: Relation) {
        for (startIdx in 0..rel.rowCount) {
            for (len in 0..rel.rowCount - startIdx) {
                withClue("rows [$startIdx, ${startIdx + len})") {
                    reload(rel, startIdx, len) shouldBe rel.select(startIdx, len).asMaps
                }
            }
        }
    }

    @Test
    fun `a stream reloads from flat bytes as from the rope it was written as`(allocator: BufferAllocator) {
        Relation.openFromRows(allocator, listOf(mapOf("i" to 1L, "s" to "one"), mapOf("i" to 2L, "s" to "two"))).use { rel ->
            allocator.reload(rel, 0, 2, flat = true) shouldBe rel.asMaps
            allocator.reload(rel, 0, 2) shouldBe rel.asMaps
        }
    }

    private fun assertMatchesArrowsWriter(rel: Relation) =
        assertArrayEquals(rel.asArrowStream, rel.toArrowStream().toByteArray())

    @Test
    fun `IPC ranges rebase imported list and text offsets with nonzero starts`(allocator: BufferAllocator) {
        val item = Field.notNullable($$"$data$", I64_TYPE)
        val list = Field("items", FieldType.nullable(ArrowType.List()), listOf(item))
        val text = Field.notNullable("text", UTF8_TYPE)

        VectorSchemaRoot.create(Schema(listOf(list, text)), allocator).use { root ->
            root.allocateNew()
            root.rowCount = 2
            val items = root.getVector("items") as ArrowListVector
            val strings = root.getVector("text") as VarCharVector
            val node = ArrowFieldNode(2, 0)

            allocator.buffer(3L * Int.SIZE_BYTES).use { offsets ->
                listOf(1, 2, 4).forEachIndexed { idx, offset -> offsets.setInt(idx.toLong() * Int.SIZE_BYTES, offset) }
                items.loadFieldBuffers(node, listOf(allocator.empty, offsets))
            }
            (items.dataVector as BigIntVector).apply {
                listOf(10L, 20L, 30L, 40L).forEachIndexed(::setSafe)
                valueCount = 4
            }

            val bytes = "_onetwo".toByteArray()
            allocator.buffer(3L * Int.SIZE_BYTES).use { offsets ->
                allocator.buffer(bytes.size.toLong()).use { data ->
                    listOf(1, 4, 7).forEachIndexed { idx, offset -> offsets.setInt(idx.toLong() * Int.SIZE_BYTES, offset) }
                    data.setBytes(0, bytes)
                    strings.loadFieldBuffers(node, listOf(allocator.empty, offsets, data))
                }
            }

            Relation.fromRoot(allocator, root).use { loaded ->
                loaded["items"].asList shouldBe listOf(listOf(20L), listOf(30L, 40L))
                loaded["text"].asList shouldBe listOf("one", "two")
                allocator.assertEveryRangeReloads(loaded)
            }
        }
    }

    @Test
    fun `IPC omits unreachable child values from an imported empty list`(allocator: BufferAllocator) {
        val item = Field.notNullable($$"$data$", I64_TYPE)
        val list = Field("items", FieldType.nullable(ArrowType.List()), listOf(item))

        VectorSchemaRoot.create(Schema(listOf(list)), allocator).use { root ->
            val items = root.getVector("items") as ArrowListVector
            allocator.buffer(Int.SIZE_BYTES.toLong()).use { offsets ->
                offsets.setInt(0, 0)
                offsets.writerIndex(Int.SIZE_BYTES.toLong())
                items.loadFieldBuffers(ArrowFieldNode(0, 0), listOf(allocator.empty, offsets))
            }
            (items.dataVector as BigIntVector).apply {
                setSafe(0, 10L)
                setSafe(1, 20L)
                valueCount = 2
            }
            items.validateFull()

            Relation.fromRoot(allocator, root).use { loaded ->
                loaded["items"].listElements.valueCount shouldBe 2
                val stream = loaded.toArrowStream().toByteArray()

                Relation(allocator, list).use { empty ->
                    assertArrayEquals(empty.toArrowStream().toByteArray(), stream)
                }
                Relation.openFromArrowStream(allocator, stream).use { output ->
                    output.rowCount shouldBe 0
                    output["items"].listElements.valueCount shouldBe 0
                }
            }
        }
    }

    // 20 rows takes every start past a byte boundary, which is where validity has to be shifted rather than copied
    private fun Relation.writeTwentyRows(row: (Int) -> Map<*, *>) = apply {
        repeat(20) { writeRow(row(it)) }
    }

    private fun Relation.writeMixedRows() = writeTwentyRows { idx ->
        mapOf(
            "i64" to idx.toLong(),
            "utf8" to if (idx % 3 == 0) null else "row-$idx".repeat(idx % 4 + 1),
            "bool" to (idx % 2 == 0),
            "nil" to null,
            "uuid" to UUID(0, idx.toLong()),
            "s" to if (idx % 5 == 0) null else mapOf("a" to idx.toLong(), "b" to if (idx % 2 == 0) null else "b-$idx"),
            "l" to if (idx % 7 == 0) null else List(idx % 3) { (idx * 10 + it).toLong() },
            "duv" to when (idx % 4) {
                0 -> idx.toLong()
                1 -> "utf8-$idx"
                2 -> null
                else -> idx % 2 == 0
            },
        )
    }

    private val fixedSizeListField =
        Field(
            "fsl", FieldType.nullable(ArrowType.FixedSizeList(2)),
            listOf(Field("\$data\$", FieldType.notNullable(ArrowType.Int(64, true)), null))
        )

    private val mapField =
        Field(
            "m", FieldType.nullable(ArrowType.Map(false)),
            listOf(
                Field(
                    "entries", FieldType.notNullable(ArrowType.Struct.INSTANCE),
                    listOf(
                        Field("key", FieldType.notNullable(ArrowType.Int(32, true)), null),
                        Field("value", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
                    )
                )
            )
        )

    private fun Relation.writeNestedRows() = writeTwentyRows { idx ->
        mapOf(
            "fsl" to if (idx % 6 == 0) null else listOf(idx.toLong(), -idx.toLong()),
            "m" to if (idx % 4 == 0) null else mapOf(idx to "v-$idx", idx + 100 to null),
        )
    }

    @Test
    fun `a whole relation's stream is byte-for-byte what Arrow's own writer produces`(al: BufferAllocator) {
        Relation(al).use { rel ->
            rel.writeMixedRows()
            rel["duv"].legNames shouldBe setOf("i64", "utf8", "null", "bool")
            assertMatchesArrowsWriter(rel)
        }

        Relation(al, fixedSizeListField, mapField).use { rel ->
            rel.writeNestedRows()
            assertMatchesArrowsWriter(rel)
        }
    }

    @Test
    fun `an empty relation's stream matches Arrow's own writer`(al: BufferAllocator) {
        Relation(al).use { rel -> assertMatchesArrowsWriter(rel) }

        Relation(al, fixedSizeListField, mapField).use { rel -> assertMatchesArrowsWriter(rel) }
    }

    @Test
    fun `every row range reads back as those rows alone`(al: BufferAllocator) {
        Relation(al).use { rel ->
            rel.writeMixedRows()
            al.assertEveryRangeReloads(rel)
        }

        Relation(al, fixedSizeListField, mapField).use { rel ->
            rel.writeNestedRows()
            al.assertEveryRangeReloads(rel)
        }
    }

    @Test
    fun `nested contiguous selections serialize only their own rows`(al: BufferAllocator) {
        Relation(al).use { rel ->
            rel.writeMixedRows()
            val slice = rel.select(3, 13).select(4, 6)

            assertArrayEquals(rel.toArrowStream(7, 6).toByteArray(), slice.toArrowStream().toByteArray())
            al.reload(slice, 1, 3) shouldBe rel.select(8, 3).asMaps
            al.reload(slice, 6, 0) shouldBe emptyList<Any>()

            assertThrows<IllegalArgumentException> { slice.select(4, 3) }
            assertThrows<IllegalArgumentException> { slice.toArrowStream(4, 3) }
        }
    }

    @Test
    fun `byte aligned ranges omit padding bits from later rows`(al: BufferAllocator) {
        val flag = Field("flag", FieldType.notNullable(ArrowType.Bool.INSTANCE), null)

        Relation(al, flag, fixedSizeListField).use { source ->
            repeat(12) { row ->
                source.writeRow(mapOf("flag" to (row == 11), "fsl" to if (row == 11) listOf(1L, 2L) else null))
            }

            Relation(al, flag, fixedSizeListField).use { selected ->
                repeat(3) { selected.writeRow(mapOf("flag" to false, "fsl" to null)) }

                assertArrayEquals(selected.toArrowStream().toByteArray(), source.toArrowStream(8, 3).toByteArray())
                al.reload(source, 8, 3) shouldBe selected.asMaps
            }
        }
    }

    @Test
    fun `a stream outlives the relation it was written from`(al: BufferAllocator) {
        val stream = Relation(al).use { rel ->
            rel.writeTwentyRows { idx -> mapOf("i64" to idx.toLong(), "utf8" to "row-$idx") }
            rel.toArrowStream(4, 9)
        }

        Relation.StreamLoader(al, Channels.newChannel(stream.newInput())).use { loader ->
            Relation(al, loader.schema).use { out ->
                loader.loadNextPage(out)
                out["i64"].asList shouldBe (4L..12L).toList()
            }
        }
    }

    @Test
    fun `a selection cannot be written as a stream`(al: BufferAllocator) {
        Relation(al).use { rel ->
            rel.writeTwentyRows { idx -> mapOf("i64" to idx.toLong()) }
            val selection = rel.select(intArrayOf(3, 1, 2))

            assertThrows<UnsupportedOperationException> { selection.toArrowStream(0, 3) }
            assertThrows<UnsupportedOperationException> { selection.select(1, 2).toArrowStream() }
        }
    }
}
