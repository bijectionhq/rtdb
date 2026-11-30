package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.ipc.ArrowFileReader
import org.apache.arrow.vector.ipc.SeekableReadChannel
import org.apache.arrow.vector.types.Types.MinorType
import org.apache.arrow.vector.types.IntervalUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.arrow.vector.util.Text
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.time.Interval
import java.io.ByteArrayOutputStream
import java.math.BigDecimal
import java.nio.ByteBuffer
import java.nio.channels.Channels
import org.apache.arrow.vector.types.pojo.ArrowType.Struct.INSTANCE as STRUCT_TYPE
import xtdb.arrow.Vector.Companion.openVector

class MapVectorTest {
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
    fun mapVector() {
        val m1 = mapOf(4 to "Hello", 8 to null)
        val m2 = mapOf(12 to "world")
        val m3 = mapOf(3 to "!")

        val children = linkedMapOf<String, Vector>(
            "key" to IntVector.open(allocator, "key", false),
            "value" to Utf8Vector(allocator, "value", true)
        )

        val struct = StructVector(allocator, "struct", false, children)
        val list = ListVector(allocator, "entries", false, struct)
        MapVector(list, true).use { mapVec ->
            mapVec.writeObject(m1)
            mapVec.writeObject(m2)
            mapVec.writeObject(m3)

            assertEquals(listOf(m1, m2, m3), mapVec.asList)
        }
    }

    @Test
    fun `value writes copy unique map entries and preserve map decoding`() {
        for (keysSorted in listOf(false, true)) {
            val type = VectorType.mapTypeOf(VectorType.I32, VectorType.maybe(VectorType.UTF8), keysSorted)
            allocator.openVector("src", type).use { src ->
                src.writeObject(linkedMapOf(1 to "one", 2 to null))
                val repeated = listOf(3 to "first", 4 to "four", 3 to "last")
                for ((key, value) in if (keysSorted) repeated.sortedBy { it.first } else repeated) {
                    src.mapKeys.writeInt(key)
                    src.mapValues.writeObject(value)
                    src.listElements.endStruct()
                }
                src.endList()
                src.mapKeys.writeInt(5)
                src.mapValues.writeBytes(byteArrayOf(0xff.toByte()))
                src.listElements.endStruct()
                src.endList()

                allocator.openVector("dst", type).use { dst ->
                    val reader = src.valueReader()
                    assertTrue(reader.next().copyIdentityTo(dst))
                    dst.writeValue(reader.next())
                    dst.writeValue(reader.next())

                    assertEquals(ArrowType.Map(keysSorted), dst.arrowType)
                    assertEquals(listOf(1, 2, 3, 4, 5), dst.mapKeys.asList)
                    assertEquals(listOf("one", null, "last", "four", "\uFFFD"), dst.mapValues.asList)
                    assertEquals(ByteBuffer.wrap("\uFFFD".toByteArray()), dst.mapValues.getBytes(4))
                    assertEquals(listOf(2, 2, 1), (0 until dst.valueCount).map(dst::getListCount))
                }
            }
        }
    }

    @Test
    fun `positioned maps copy unique unicode and boolean keys in entry order`() {
        val cases = listOf(
            VectorType.UTF8 to listOf("é", "😀"),
            VectorType.BOOL to listOf(false, true)
        )
        for ((keyType, keys) in cases) {
            val type = VectorType.mapTypeOf(keyType, VectorType.UTF8, false)
            allocator.openVector("src", type).use { src ->
                src.writeObject(linkedMapOf(keys[0] to "début", keys[1] to "🎈"))
                for ((key, value) in listOf(keys[0] to "old", keys[1] to "other", keys[0] to "new")) {
                    src.mapKeys.writeObject(key)
                    src.mapValues.writeObject(value)
                    src.listElements.endStruct()
                }
                src.endList()

                allocator.openVector("dst", type).use { dst ->
                    val rows = src.valueReader()
                    assertTrue(rows.next().copyIdentityTo(dst))
                    assertFalse(rows.next().copyIdentityTo(dst))
                    dst.writeValue(rows)
                    assertEquals(keys + keys, dst.mapKeys.asList)
                    assertEquals(listOf("début", "🎈", "new", "other"), dst.mapValues.asList)
                }
            }
        }
    }

    @Test
    fun `positioned binary map keys keep distinct decoded array identities`() {
        val type = VectorType.mapTypeOf(VectorType.VAR_BINARY, VectorType.UTF8, true)
        allocator.openVector("src", type).use { src ->
            src.writeObject(linkedMapOf(byteArrayOf(1) to "first", byteArrayOf(1) to "second", byteArrayOf(2) to "third"))
            assertEquals(3, (src.getObject(0) as Map<*, *>).size)

            allocator.openVector("dst", type).use { dst ->
                assertTrue(src.valueReader().next().copyIdentityTo(dst))
                assertEquals(ArrowType.Map(true), dst.arrowType)
                assertEquals(listOf(1, 1, 2), dst.mapKeys.asList.map { (it as ByteArray).single().toInt() })
                assertEquals(listOf("first", "second", "third"), dst.mapValues.asList)
            }
        }
    }

    @Test
    fun `positioned decimal maps copy checked coefficients and preserve duplicate resolution`() {
        val decimalType = VectorType.scalar(ArrowType.Decimal(5, 2, 32))
        val mapType = VectorType.maybe(VectorType.mapTypeOf(VectorType.I32, VectorType.maybe(decimalType)))
        val min = BigDecimal("-999.99")
        val max = BigDecimal("999.99")
        val underflow = BigDecimal("-1000.00")
        val overflow = BigDecimal("1000.00")
        val first = linkedMapOf(1 to min, 2 to null, 3 to max)
        allocator.openVector("src", mapType).use { src ->
            src.writeObject(first)
            src.writeNull()

            val values = src.mapValues as DecimalVector
            for ((key, value) in listOf(1 to underflow, 2 to null, 1 to max)) {
                src.mapKeys.writeInt(key)
                if (value == null) values.writeNull() else values.setBigDecimal(values.valueCount, value)
                src.listElements.endStruct()
            }
            src.endList()

            for ((key, value) in listOf(1 to max, 2 to underflow, 3 to overflow)) {
                src.mapKeys.writeInt(key)
                values.setBigDecimal(values.valueCount, value)
                src.listElements.endStruct()
            }
            src.endList()

            allocator.openVector("dst", mapType).use { dst ->
                val reader = src.valueReader()
                assertTrue(reader.next().copyIdentityTo(dst))
                dst.writeValue(reader.next())
                assertFalse(reader.next().copyIdentityTo(dst))
                dst.writeValue(reader)
                assertEquals(listOf(first, null, linkedMapOf(1 to max, 2 to null)), dst.asList)
                assertEquals(listOf(1, 2, 3, 1, 2), dst.mapKeys.asList)
                assertEquals(src.childFields, dst.childFields)

                assertFalse(reader.next().copyIdentityTo(dst))
                assertEquals(listOf(min, null, max, max, null), dst.mapValues.asList)
                assertEquals(underflow, assertThrows<InvalidWriteObjectException> { dst.writeValue(reader) }.obj)
            }
        }
    }

    @Test
    fun `positioned interval maps copy signed components in their declared layout`() {
        val layouts = listOf(
            VectorType.INTERVAL_YEAR to Interval(-14, 0, 0),
            VectorType.scalar(ArrowType.Interval(IntervalUnit.DAY_TIME)) to Interval(0, -2, -3_000_000),
            VectorType.INTERVAL_MDN to Interval(-1, 2, -3),
            VectorType.INTERVAL_MDM to Interval(1, -2, -3_000)
        )
        for ((valueType, interval) in layouts) {
            val mapType = VectorType.mapTypeOf(VectorType.UTF8, VectorType.maybe(valueType), keysSorted = true)
            val row = linkedMapOf("first" to interval, "second" to null)
            allocator.openVector("src", mapType).use { src ->
                src.writeObject(row)
                allocator.openVector("dst", mapType).use { dst ->
                    assertTrue(src.valueReader().next().copyIdentityTo(dst))
                    assertEquals(ArrowType.Map(true), dst.arrowType)
                    assertEquals(src.childFields, dst.childFields)
                    assertEquals(listOf(row), dst.asList)
                }
            }
        }
    }

    @Test
    fun `malformed utf8 keys collapse with their java replacement at the first position`() {
        val type = VectorType.mapTypeOf(VectorType.UTF8, VectorType.UTF8, false)
        allocator.openVector("src", type).use { src ->
            val entries = listOf(
                "\uFFFD".toByteArray() to "first",
                "other".toByteArray() to "middle",
                byteArrayOf(0xff.toByte()) to "last"
            )
            for ((key, value) in entries) {
                src.mapKeys.writeBytes(key)
                src.mapValues.writeObject(value)
                src.listElements.endStruct()
            }
            src.endList()

            allocator.openVector("dst", type).use { dst ->
                val row = src.valueReader().next()
                assertFalse(row.copyIdentityTo(dst))
                dst.writeValue(row)
                assertEquals(listOf("\uFFFD", "other"), dst.mapKeys.asList)
                assertEquals(listOf("last", "middle"), dst.mapValues.asList)
                assertEquals(ByteBuffer.wrap("\uFFFD".toByteArray()), dst.mapKeys.getBytes(0))
            }
        }
    }

    @Test
    fun roundTripsThroughFile() {
        val m1 = mapOf(4 to "Hello", 8 to null)
        val m2 = mapOf(12 to "world")
        val m3 = mapOf(3 to "!")

        val children = linkedMapOf<String, Vector>(
            "key" to IntVector.open(allocator, "key", false),
            "value" to Utf8Vector(allocator, "value", true)
        )

        val struct = StructVector(allocator, "entries", false, children)
        val list = ListVector(allocator, "map", false, struct)
        val map = MapVector(list, true)

        val buf = ByteArrayOutputStream()

        Relation(allocator, listOf(map), 0).use { rel ->
            rel.startUnload(Channels.newChannel(buf)).use { unloader ->
                map.writeObject(m1)
                rel.endRow()

                map.writeObject(m2)
                rel.endRow()

                unloader.writePage()
                rel.clear()

                map.writeObject(m3)
                rel.endRow()

                unloader.writePage()
                unloader.end()
            }
        }

        Relation.loader(allocator, buf.toByteArray().asChannel).use { loader ->
            Relation(allocator, loader.schema).use { rel ->
                val mapVec = rel["map"]

                assertEquals(2, loader.pageCount)

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(listOf(m1, m2), mapVec.asList)

                loader.loadPage(1, rel)

                assertEquals(1, rel.rowCount)
                assertEquals(listOf(m3), mapVec.asList)

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(listOf(m1, m2), mapVec.asList)
            }
        }

        // reads back in with original Type
        val rdr = ArrowFileReader(SeekableReadChannel(buf.toByteArray().asChannel), allocator)
            .also { it.initialize() }

        rdr.vectorSchemaRoot.use { vsr ->
            assertEquals(
                Schema(
                    listOf(
                        Field(
                            "map", FieldType.notNullable(ArrowType.Map(true)),
                            listOf(
                                Field(
                                    "entries", FieldType.notNullable(STRUCT_TYPE),
                                    listOf(
                                        Field("key", FieldType.notNullable(MinorType.INT.type), emptyList()),
                                        Field("value", FieldType.nullable(MinorType.VARCHAR.type), emptyList()),
                                    )
                                )
                            )
                        )
                    )
                ),
                vsr.schema
            )

            val mapVec = vsr.getVector("map")

            assertTrue(rdr.loadNextBatch())
            assertEquals(2, vsr.rowCount)
            assertEquals(listOf(mapOf("key" to 4, "value" to Text("Hello")), mapOf("key" to 8)), mapVec.getObject(0))
            assertEquals(listOf(mapOf("key" to 12, "value" to Text("world"))), mapVec.getObject(1))

            assertTrue(rdr.loadNextBatch())
            assertEquals(1, vsr.rowCount)
            assertEquals(listOf(mapOf("key" to 3, "value" to Text("!"))), mapVec.getObject(0))

            assertFalse(rdr.loadNextBatch())
        }


    }

}
