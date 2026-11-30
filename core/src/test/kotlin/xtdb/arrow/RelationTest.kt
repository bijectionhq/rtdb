package xtdb.arrow

import org.apache.arrow.compression.CommonsCompressionFactory
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.compression.CompressionUtil.CodecType
import org.apache.arrow.vector.ipc.ArrowFileWriter
import org.apache.arrow.vector.ipc.ArrowStreamWriter
import org.apache.arrow.vector.ipc.WriteChannel
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch
import org.apache.arrow.vector.ipc.message.IpcOption
import org.apache.arrow.vector.ipc.message.MessageSerializer
import org.apache.arrow.vector.types.DateUnit
import org.apache.arrow.vector.types.TimeUnit.MICROSECOND
import org.apache.arrow.vector.types.TimeUnit.MILLISECOND
import org.apache.arrow.vector.types.TimeUnit.NANOSECOND
import org.apache.arrow.vector.types.TimeUnit.SECOND
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.DictionaryEncoding
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.InternalApi
import xtdb.api.query.IKeyFn.KeyFn.SNAKE_CASE_STRING
import xtdb.arrow.Relation.Companion.loader
import xtdb.time.Interval
import xtdb.kw
import xtdb.arrow.VectorType.Companion.asUnionFieldOf
import xtdb.arrow.VectorType.Companion.listTypeOf
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.arrow.Vector.Companion.openVector
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.math.BigDecimal
import java.nio.ByteBuffer
import java.nio.channels.Channels
import java.nio.channels.ClosedByInterruptException
import java.nio.channels.SeekableByteChannel
import java.time.DateTimeException
import java.time.LocalDate
import java.time.LocalTime
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID

class RelationTest {

    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    @OptIn(InternalApi::class)
    @Test
    fun `bound primitive lists preserve empty lists nulls and child layout`() {
        val listType = listTypeOf(maybe(VectorType.I64))
        val types = mapOf("items" to maybe(listType))

        Relation(allocator, types).use { dst ->
            allocator.newChildAllocator("list-bindings", 0, Long.MAX_VALUE).use { sourceAllocator ->
                sourceAllocator.openVector("record", VectorType.structOf(types)).use { src ->
                    src.writeObject(mapOf("items" to listOf(4L, null, -2L)))
                    src.writeObject(mapOf("items" to emptyList<Long>()))
                    src.writeObject(emptyMap<String, Any>())

                    val selected = src["items"].select(intArrayOf(1, 0, 2))
                    dst["items"].writeTableCell(selected, 0)
                    dst.endRow()
                    assertTrue(dst.tryCopyStructRow(src, 0))
                    assertTrue(dst.tryCopyStructRow(src, 1))
                    assertTrue(dst.tryCopyStructRow(src, 2))
                }
            }

            assertEquals(types["items"], dst["items"].type)
            assertEquals(listType.elType, dst["items"].listElements.type)
            assertEquals(listOf(emptyList<Long>(), listOf(4L, null, -2L), emptyList<Long>(), null), dst["items"].asList)
        }
    }

    @OptIn(InternalApi::class)
    @Test
    fun `bound struct cells copy matching rows and keep null fields omitted`() {
        val structType = VectorType.structOf("at" to VectorType.I64, "by" to maybe(VectorType.UTF8))
        val types = mapOf("meta" to maybe(structType))

        Relation(allocator, types).use { dst ->
            allocator.newChildAllocator("struct-bindings", 0, Long.MAX_VALUE).use { sourceAllocator ->
                sourceAllocator.openVector("meta", maybe(structType)).use { src ->
                    src.writeObject(mapOf("at" to -3L, "by" to "é"))
                    src.writeObject(null)
                    src.writeObject(mapOf("at" to 4L))

                    for (idx in 0..2) {
                        dst["meta"].writeTableCell(src, idx)
                        dst.endRow()
                    }
                }
            }

            assertEquals(types["meta"], dst["meta"].type)
            assertEquals(listOf(mapOf("at" to -3L, "by" to "é"), null, mapOf("at" to 4L)), dst["meta"].asList)
        }
    }

    @OptIn(InternalApi::class)
    @Test
    fun `struct cells with different child fields keep the object path`() {
        allocator.openVector("meta", VectorType.structOf("at" to VectorType.I64)).use { src ->
            src.writeObject(mapOf("at" to 5L))

            Relation(allocator, mapOf("meta" to VectorType.structOf("at" to VectorType.UTF8))).use { dst ->
                dst["meta"].writeTableCell(src, 0)
                dst.endRow()
                assertEquals(listOf(mapOf("at" to 5L)), dst["meta"].asList)
            }
        }
    }

    @Test
    @OptIn(InternalApi::class)
    fun `exact decimal static params copy into the type their objects infer`() {
        val type = ArrowType.Decimal(32, 2, 128)
        val values = listOf(BigDecimal("-12.34"), BigDecimal("9".repeat(30) + ".99"))

        DecimalVector(allocator, "src", false, type).use { src ->
            values.forEach(src::writeObject)

            Relation(allocator).use { positioned ->
                Relation(allocator).use { objects ->
                    for (idx in values.indices) {
                        val scalar = PositionedScalar.read(src, idx)
                        assertInstanceOf(PositionedScalar::class.java, scalar)
                        positioned.writeRow(mapOf("price" to scalar))
                        objects.writeRow(mapOf("price" to src.getObject(idx)))
                    }

                    assertEquals(type, positioned["price"].arrowType)
                    assertEquals(objects["price"].type, positioned["price"].type)
                    assertEquals(values, positioned["price"].asList)
                }
            }
        }
    }

    @Test
    @OptIn(InternalApi::class)
    fun `wide or overflowing decimal params keep the object read`() {
        DecimalVector(allocator, "wide", false, ArrowType.Decimal(64, 2, 256)).use { wide ->
            wide.writeObject(BigDecimal("1.25"))
            assertEquals(BigDecimal("1.25"), PositionedScalar.read(wide, 0))
        }

        DecimalVector(allocator, "overflow", false, ArrowType.Decimal(32, 0, 128)).use { overflow ->
            val big = BigDecimal.TEN.pow(33)
            overflow.setBigDecimal(0, big)
            assertEquals(big, PositionedScalar.read(overflow, 0))
        }
    }

    @OptIn(InternalApi::class)
    @Test
    fun `decimal table cells copy into the exact type and convert otherwise`() {
        val type = ArrowType.Decimal(32, 2, 128)
        val wideType = ArrowType.Decimal(64, 2, 256)
        val types = linkedMapOf(
            "exact" to maybe(VectorType.Scalar(type)),
            "selected" to maybe(VectorType.Scalar(type)),
            "wide" to maybe(VectorType.Scalar(wideType)),
        )

        DecimalVector(allocator, "src", true, type).use { src ->
            src.writeObject(BigDecimal("-12.34"))
            src.writeNull()
            val selected = src.select(intArrayOf(1, 0))

            Relation(allocator, types).use { dst ->
                for (idx in 0..1) {
                    dst["exact"].writeTableCell(src, idx)
                    dst["selected"].writeTableCell(selected, idx)
                    dst["wide"].writeTableCell(src, idx)
                    dst.endRow()
                }

                assertEquals(types, dst.vectors.associate { it.name to it.type })
                assertEquals(listOf(BigDecimal("-12.34"), null), dst["exact"].asList)
                assertEquals(listOf(null, BigDecimal("-12.34")), dst["selected"].asList)
                assertEquals(listOf(BigDecimal("-12.34"), null), dst["wide"].asList)
            }
        }
    }

    @Test
    @OptIn(InternalApi::class)
    fun `interval static params keep their position only where their objects infer the same layout`() {
        val positionedCells = listOf(
            IntervalYearMonthVector(allocator, "year", false) to Interval(14, 0, 0),
            IntervalMonthDayNanoVector(allocator, "mdn", false) to Interval(1, 2, 3),
            IntervalMonthDayMicroVector(IntervalMonthDayNanoVector(allocator, "mdm", false)) to Interval(1, 2, 3_000),
        )
        val objectCells = listOf(
            IntervalMonthDayNanoVector(allocator, "mdn-micro", false) to Interval(1, 2, 3_000),
            IntervalMonthDayNanoVector(allocator, "mdn-months", false) to Interval(14, 0, 0),
            IntervalDayTimeVector(allocator, "day-time", false) to Interval(0, 2, 3_000_000),
        )

        try {
            for ((src, value) in positionedCells) {
                src.writeObject(value)
                Relation(allocator).use { positioned ->
                    Relation(allocator).use { objects ->
                        val scalar = PositionedScalar.read(src, 0)
                        assertInstanceOf(PositionedScalar::class.java, scalar, src.name)
                        positioned.writeRow(mapOf("span" to scalar))
                        objects.writeRow(mapOf("span" to src.getObject(0)))

                        assertEquals(src.arrowType, positioned["span"].arrowType, src.name)
                        assertEquals(objects["span"].type, positioned["span"].type, src.name)
                        assertEquals(listOf(value), positioned["span"].asList, src.name)
                    }
                }
            }

            for ((src, value) in objectCells) {
                src.writeObject(value)
                assertEquals(value, PositionedScalar.read(src, 0), src.name)
            }
        } finally {
            (positionedCells + objectCells).forEach { it.first.close() }
        }
    }

    @OptIn(InternalApi::class)
    @Test
    fun `interval table cells copy into the exact unit and convert otherwise`() {
        val types = linkedMapOf(
            "exact" to maybe(VectorType.INTERVAL_MDN),
            "selected" to maybe(VectorType.INTERVAL_MDN),
            "micro" to maybe(VectorType.INTERVAL_MDM),
        )

        IntervalMonthDayNanoVector(allocator, "src", true).use { src ->
            src.writeObject(Interval(1, 2, 3))
            src.writeNull()
            val selected = src.select(intArrayOf(1, 0))

            Relation(allocator, types).use { dst ->
                for (idx in 0..1) {
                    dst["exact"].writeTableCell(src, idx)
                    dst["selected"].writeTableCell(selected, idx)
                    dst["micro"].writeTableCell(src, idx)
                    dst.endRow()
                }

                assertEquals(types, dst.vectors.associate { it.name to it.type })
                assertEquals(listOf(Interval(1, 2, 3), null), dst["exact"].asList)
                assertEquals(listOf(null, Interval(1, 2, 3)), dst["selected"].asList)
                assertEquals(listOf(Interval(1, 2, 3), null), dst["micro"].asList)
            }
        }
    }

    @OptIn(InternalApi::class)
    @Test
    fun `struct cells with null and null-typed children copy into the object route's layout`() {
        val innerType = VectorType.structOf("x" to VectorType.I64)
        val structType = VectorType.structOf(
            "at" to VectorType.I64,
            "by" to maybe(VectorType.UTF8),
            "none" to VectorType.Null,
            "inner" to maybe(innerType),
        )
        val types = mapOf("meta" to structType)

        allocator.openVector("meta", structType).use { src ->
            src.writeObject(mapOf("at" to 1L, "inner" to mapOf("x" to 2L)))
            src.writeObject(mapOf("at" to 3L, "by" to "b"))

            Relation(allocator, types).use { copied ->
                Relation(allocator, types).use { viaObject ->
                    for (idx in 0..1) {
                        assertNotNull(copied["meta"].tableCellObjectTarget(src, idx))
                        copied["meta"].writeTableCell(src, idx)
                        copied.endRow()
                        viaObject["meta"].writeObject(src.getObject(idx))
                        viaObject.endRow()
                    }

                    assertEquals(viaObject["meta"].field, copied["meta"].field)
                    assertEquals(types["meta"], copied["meta"].type)
                    assertEquals(
                        listOf(mapOf("at" to 1L, "inner" to mapOf("x" to 2L)), mapOf("at" to 3L, "by" to "b")),
                        copied["meta"].asList
                    )
                    for (name in listOf("at", "by", "none", "inner")) {
                        val expected = viaObject["meta"].vectorFor(name)
                        val actual = copied["meta"].vectorFor(name)
                        assertEquals(expected.valueCount, actual.valueCount, name)
                        for (idx in 0..1) assertEquals(expected.isNull(idx), actual.isNull(idx), "$name/$idx")
                    }
                    assertEquals(
                        viaObject["meta"].vectorFor("inner").vectorFor("x").valueCount,
                        copied["meta"].vectorFor("inner").vectorFor("x").valueCount
                    )
                }
            }
        }
    }

    @OptIn(InternalApi::class)
    @Test
    fun `struct cells with a union child keep the object path even when it is null`() {
        val structType = VectorType.structOf(
            "at" to VectorType.I64,
            "v" to VectorType.fromLegs(listOf(VectorType.I64, VectorType.UTF8, VectorType.Null)),
        )

        allocator.openVector("meta", structType).use { src ->
            src.writeObject(mapOf("at" to 1L, "v" to 2L))
            src.writeObject(mapOf("at" to 3L))

            Relation(allocator, mapOf("meta" to structType)).use { dst ->
                for (idx in 0..1) {
                    assertNull(dst["meta"].tableCellObjectTarget(src, idx))
                    dst["meta"].writeTableCell(src, idx)
                    dst.endRow()
                }
                assertEquals(listOf(mapOf("at" to 1L, "v" to 2L), mapOf("at" to 3L)), dst["meta"].asList)
            }
        }
    }

    @Test
    fun `bound records copy nested structs with null grandchildren and skip null top-level children`() {
        val metaType = VectorType.structOf("at" to VectorType.I64, "by" to maybe(VectorType.UTF8), "none" to VectorType.Null)
        val types = linkedMapOf("a" to VectorType.I64, "meta" to metaType)
        val srcType = VectorType.structOf(types + ("absent" to VectorType.Null))

        allocator.openVector("record", srcType).use { src ->
            src.writeObject(mapOf("a" to 1L, "meta" to mapOf("at" to 2L)))

            Relation(allocator, types).use { copied ->
                Relation(allocator, types).use { viaObject ->
                    assertTrue(copied.tryCopyStructRow(src, 0))
                    viaObject.writeRow(src.getObject(0) as Map<*, *>)

                    assertNull(copied.vectorForOrNull("absent"))
                    assertNull(viaObject.vectorForOrNull("absent"))
                    assertEquals(viaObject.vectors.map { it.field }, copied.vectors.map { it.field })
                    assertEquals(listOf(mapOf("a" to 1L, "meta" to mapOf("at" to 2L))), copied.toMaps(SNAKE_CASE_STRING))
                    assertTrue(copied["meta"].vectorFor("by").isNull(0))
                }
            }
        }
    }

    @OptIn(InternalApi::class)
    @Test
    fun `gathered struct and decimal cells check and copy their source rows`() {
        val structType = VectorType.structOf("at" to VectorType.I64, "by" to VectorType.UTF8)
        val decimalType = ArrowType.Decimal(32, 0, 128)
        val types = linkedMapOf("meta" to structType, "amount" to VectorType.Scalar(decimalType))

        allocator.openVector("meta", structType).use { structs ->
            DecimalVector(allocator, "amount", false, decimalType).use { decimals ->
                structs["at"].writeLong(1L)
                structs["by"].writeBytes(byteArrayOf(0xff.toByte()))
                structs.endStruct()
                structs.writeObject(mapOf("at" to 2L, "by" to "b"))

                decimals.writeObject(BigDecimal("7"))
                decimals.writeObject(BigDecimal("8"))
                decimals.setBigDecimal(0, BigDecimal.TEN.pow(33))

                val gatheredStructs = structs.withName("s").select(intArrayOf(1, 0)).withName("meta")
                val gatheredDecimals = IndirectVector(decimals.select(intArrayOf(0, 1)), VectorIndirection.selection(intArrayOf(1, 0)))

                Relation(allocator, types).use { dst ->
                    assertNotNull(dst["meta"].tableCellObjectTarget(gatheredStructs, 0))
                    assertNull(dst["meta"].tableCellObjectTarget(gatheredStructs, 1))
                    assertNotNull(dst["amount"].tableCellObjectTarget(gatheredDecimals, 0))
                    assertNull(dst["amount"].tableCellObjectTarget(gatheredDecimals, 1))

                    dst["meta"].writeTableCell(gatheredStructs, 0)
                    dst["amount"].writeTableCell(gatheredDecimals, 0)
                    dst.endRow()
                    dst["meta"].writeTableCell(gatheredStructs, 1)
                    dst["amount"].writeTableCell(decimals, 1)
                    dst.endRow()

                    assertEquals(types, dst.vectors.associate { it.name to it.type })
                    assertEquals(listOf(mapOf("at" to 2L, "by" to "b"), mapOf("at" to 1L, "by" to "\uFFFD")), dst["meta"].asList)
                    assertEquals(listOf(BigDecimal("8"), BigDecimal("8")), dst["amount"].asList)
                }
            }
        }
    }

    @Test
    fun `record list preflight leaves mismatched children available for promotion`() {
        val types = linkedMapOf("before" to VectorType.I64, "items" to listTypeOf(VectorType.I64))
        val record = linkedMapOf("before" to 3L, "items" to listOf(4L))
        allocator.openVector("record", VectorType.structOf(types)).use { src ->
            src.writeObject(record)

            Relation(allocator, types + ("items" to listTypeOf(VectorType.I32))).use { dst ->
                assertFalse(dst.tryCopyStructRow(src, 0))
                assertEquals(0, dst.rowCount)
                assertEquals(0, dst["before"].valueCount)
                assertEquals(VectorType.I32, dst["items"].listElements.type)

                dst.writeRow(src.getObject(0) as Map<*, *>)
                assertEquals(listOf(3L), dst["before"].asList)
                assertEquals(listOf(listOf(4L)), dst["items"].asList)
            }
        }
    }

    @Test
    fun `bound rows copy matching nested structs with null or reached children`() {
        val nestedType = VectorType.structOf("text" to maybe(VectorType.UTF8), "flag" to VectorType.BOOL)
        val types = linkedMapOf("number" to VectorType.I64, "nested" to nestedType)
        val complete = linkedMapOf("number" to 3L, "nested" to linkedMapOf("text" to "é😀", "flag" to false))
        val sparse = linkedMapOf("number" to 4L, "nested" to linkedMapOf("flag" to true))
        allocator.openVector("arg", VectorType.structOf(types)).use { src ->
            src.writeObject(complete)
            src.writeObject(sparse)
            src.vectorFor("number").writeLong(5L)
            val nested = src.vectorFor("nested")
            nested.vectorFor("text").writeBytes(byteArrayOf(0xff.toByte()))
            nested.vectorFor("flag").writeBoolean(false)
            nested.endStruct()
            src.endStruct()

            Relation(allocator, types).use { dst ->
                assertTrue(dst.tryCopyStructRow(src, 0))
                assertTrue(dst.tryCopyStructRow(src, 1))
                assertFalse(dst.tryCopyStructRow(src, 2))
                assertEquals(2, dst.rowCount)
                assertEquals(listOf(3L, 4L), dst["number"].asList)
                dst.writeRow(src.getObject(2) as Map<*, *>)
                assertEquals(listOf(3L, 4L, 5L), dst["number"].asList)
                assertEquals(
                    listOf(complete["nested"], sparse["nested"], mapOf("text" to "\uFFFD", "flag" to false)),
                    dst["nested"].asList
                )
                assertEquals(ByteBuffer.wrap("\uFFFD".toByteArray()), dst["nested"].vectorFor("text").getBytes(2))
            }
        }
    }

    @Test
    fun `bound record copies uuid and date children into matching layouts`() {
        val nestedType = VectorType.structOf("id" to VectorType.UUID, "day" to VectorType.DATE_DAY)
        val recordType = VectorType.structOf(
            "day" to maybe(VectorType.DATE_DAY), "id" to maybe(VectorType.UUID), "nested" to nestedType
        )
        val id = UUID.fromString("fedcba98-7654-3210-8123-456789abcdef")
        val day = LocalDate.ofEpochDay(Int.MIN_VALUE.toLong())
        val nested = mapOf("id" to id, "day" to day)
        val idUnion = VectorType.fromLegs(listOf(VectorType.UUID, VectorType.I64))

        allocator.openVector("src", recordType).use { src ->
            src.writeObject(nested + ("nested" to nested))
            src.writeObject(mapOf("nested" to nested))

            Relation(allocator, mapOf("id" to idUnion, "day" to VectorType.DATE_DAY, "nested" to nestedType)).use { dst ->
                assertTrue(dst.tryCopyStructRow(src, 0))
                assertEquals(idUnion, dst["id"].type)
                assertEquals(VectorType.DATE_DAY, dst["day"].type)
                assertTrue(dst.tryCopyStructRow(src, 1))
                assertEquals(listOf(id, null), dst["id"].asList)
                assertEquals(listOf(day, null), dst["day"].asList)
                assertEquals(listOf(nested, nested), dst["nested"].asList)
            }

            Relation(allocator, mapOf("id" to VectorType.I64, "day" to VectorType.DATE_DAY, "nested" to nestedType)).use { dst ->
                dst.writeRow(mapOf("id" to 7L, "day" to day, "nested" to nested))
                assertFalse(dst.tryCopyStructRow(src, 0))
                assertEquals(1, dst.rowCount)
                assertEquals(1, dst["day"].valueCount)
                dst.writeRow(src.getObject(0) as Map<*, *>)
                assertEquals(listOf(7L, id), dst["id"].asList)
            }
        }
    }

    @Test
    fun `bound temporal record preserves signed ticks and omits null children`() {
        val types = linkedMapOf(
            "timestamp" to VectorType.TIMESTAMP_MICRO,
            "duration" to VectorType.DURATION_MICRO,
            "clock" to maybe(VectorType.TIME_NANO),
        )

        allocator.openVector("src", VectorType.structOf(types)).use { src ->
            src["timestamp"].writeLong(Long.MIN_VALUE)
            src["duration"].writeLong(Long.MAX_VALUE)
            src["clock"].writeLong(LocalTime.MAX.toNanoOfDay())
            src.endStruct()
            src["timestamp"].writeLong(Long.MAX_VALUE)
            src["duration"].writeLong(Long.MIN_VALUE)
            src.endStruct()

            Relation(allocator, types).use { dst ->
                assertTrue(dst.tryCopyStructRow(src, 0))
                assertTrue(dst.tryCopyStructRow(src, 1))
                assertEquals(Long.MIN_VALUE, dst["timestamp"].getLong(0))
                assertEquals(Long.MAX_VALUE, dst["timestamp"].getLong(1))
                assertEquals(Long.MAX_VALUE, dst["duration"].getLong(0))
                assertEquals(Long.MIN_VALUE, dst["duration"].getLong(1))
                assertEquals(LocalTime.MAX.toNanoOfDay(), dst["clock"].getLong(0))
                assertEquals(listOf(LocalTime.MAX, null), dst["clock"].asList)
            }
        }
    }

    @Test
    fun `out of day time ticks retain the object read error`() {
        val types = mapOf("clock" to VectorType.TIME_NANO)
        allocator.openVector("src", VectorType.structOf(types)).use { src ->
            src["clock"].writeLong(-1L)
            src.endStruct()
            src["clock"].writeLong(LocalTime.MAX.toNanoOfDay() + 1)
            src.endStruct()

            Relation(allocator, types).use { dst ->
                for (idx in 0..1) {
                    assertFalse(dst.tryCopyStructRow(src, idx))
                    assertThrows<DateTimeException> { dst["clock"].writeScalarCell(src["clock"], idx) }
                    assertEquals(0, dst["clock"].valueCount)
                    assertEquals(0, dst.rowCount)
                }
            }
        }
    }

    @OptIn(InternalApi::class)
    @Test
    fun `matching bound records preserve small time and whole date milli ticks`() {
        val types = linkedMapOf(
            "seconds" to VectorType.Scalar(ArrowType.Time(SECOND, 32)),
            "millis" to VectorType.Scalar(ArrowType.Time(MILLISECOND, 32)),
            "micros" to maybe(VectorType.TIME_MICRO),
            "day" to VectorType.Scalar(ArrowType.Date(DateUnit.MILLISECOND)),
        )
        allocator.openVector("record", VectorType.structOf(types)).use { src ->
            src["seconds"].writeInt(86_399)
            src["millis"].writeInt(86_399_999)
            src["micros"].writeLong(86_399_999_999L)
            src["day"].writeLong(-86_400_000L)
            src.endStruct()

            src["seconds"].writeInt(0)
            src["millis"].writeInt(0)
            src["day"].writeLong(0)
            src.endStruct()

            Relation(allocator, types).use { dst ->
                assertTrue(dst.tryCopyStructRow(src, 0))
                assertTrue(dst.tryCopyStructRow(src, 1))
                assertEquals(86_399, dst["seconds"].getInt(0))
                assertEquals(86_399_999, dst["millis"].getInt(0))
                assertEquals(86_399_999_999L, dst["micros"].getLong(0))
                assertEquals(-86_400_000L, dst["day"].getLong(0))
                assertTrue(dst["micros"].isNull(1))
                assertEquals(types, dst.vectors.associate { it.name to it.type })
            }

            assertEquals(LocalTime.of(23, 59, 59), PositionedScalar.read(src["seconds"], 0))
            assertEquals(LocalTime.of(23, 59, 59, 999_999_000), PositionedScalar.read(src["micros"], 0))
            assertEquals(LocalDate.ofEpochDay(-1), PositionedScalar.read(src["day"], 0))
        }
    }

    @Test
    fun `noncanonical time and date bindings preserve object normalization and errors`() {
        Time32Vector(allocator, "src", false, SECOND).use { src ->
            Time32Vector(allocator, "dst", false, SECOND).use { dst ->
                src.writeInt(86_400)
                assertThrows<DateTimeException> { dst.writeScalarCell(src, 0) }
                assertEquals(0, dst.valueCount)
            }
        }

        Time64Vector(allocator, "src", false, MICROSECOND).use { src ->
            Time64Vector(allocator, "dst", false, MICROSECOND).use { dst ->
                src.writeLong(Long.MIN_VALUE)
                dst.writeScalarCell(src, 0)
                assertEquals(0L, dst.getLong(0))
            }
        }

        DateMilliVector(allocator, "src", false).use { src ->
            DateMilliVector(allocator, "dst", false).use { dst ->
                src.writeLong(-1L)
                dst.writeScalarCell(src, 0)
                assertEquals(-86_400_000L, dst.getLong(0))
            }
        }
    }

    @Test
    fun `bound temporal cells use object conversion across different units or zones`() {
        DurationVector(allocator, "src", false, MICROSECOND).use { src ->
            DurationVector(allocator, "dst", false, NANOSECOND).use { dst ->
                src.writeLong(-1L)
                dst.writeScalarCell(src, 0)
                assertEquals(-1_000L, dst.getLong(0))
            }
        }

        TimestampTzVector(allocator, "src", false, MICROSECOND, ZoneId.of("America/New_York")).use { src ->
            TimestampTzVector(allocator, "dst", false, MICROSECOND, ZoneOffset.UTC).use { dst ->
                src.writeLong(0L)
                assertThrows<InvalidWriteObjectException> { dst.writeScalarCell(src, 0) }
                assertEquals(0, dst.valueCount)
            }
        }
    }

    @Test
    fun testScalarRoundTrip() {
        val buf = ByteArrayOutputStream()

        IntVector.open(allocator, "i32", false).use { i32 ->
            Utf8Vector(allocator, "utf8", true).use { utf8 ->
                val rel = Relation(allocator, listOf(i32, utf8), 0)

                rel.startUnload(Channels.newChannel(buf))
                    .use { unloader ->
                        i32.writeInt(1)
                        utf8.writeObject("Hello")
                        rel.endRow()
                        i32.writeInt(2)
                        utf8.writeNull()
                        rel.endRow()

                        unloader.writePage()
                        rel.clear()

                        i32.writeInt(3)
                        utf8.writeObject("world!")
                        rel.endRow()

                        unloader.writePage()

                        unloader.end()
                    }
            }
        }

        loader(allocator, buf.toByteArray().asChannel).use { loader ->
            assertEquals(2, loader.pageCount)

            Relation(allocator, loader.schema).use { rel ->
                val i32 = rel["i32"]
                val utf8 = rel["utf8"]

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(1, i32.getInt(0))
                assertEquals("Hello", utf8.getObject(0))
                assertEquals(2, i32.getInt(1))
                assertTrue(utf8.isNull(1))

                loader.loadPage(1, rel)

                assertEquals(1, rel.rowCount)
                assertEquals(3, i32.getInt(0))
                assertEquals("world!", utf8.getObject(0))

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(1, i32.getInt(0))
                assertEquals("Hello", utf8.getObject(0))
                assertEquals(2, i32.getInt(1))
                assertTrue(utf8.isNull(1))
            }
        }
    }

    @Test
    fun testListRoundTrip() {
        val buf = ByteArrayOutputStream()

        val elVector = IntVector.open(allocator, "els", true)

        val list0 = listOf(1, 4, null, 12)
        val list1 = listOf(8)
        val list2 = listOf(1, 0, -1, null)

        ListVector(allocator, "list", false, elVector).use { listVec ->
            val rel = Relation(allocator, listOf(listVec), 0)

            rel.startUnload(Channels.newChannel(buf))
                .use { unloader ->
                    listVec.writeObject(list0)
                    rel.endRow()
                    listVec.writeObject(list1)
                    rel.endRow()

                    unloader.writePage()
                    rel.clear()

                    listVec.writeObject(list2)
                    rel.endRow()

                    unloader.writePage()

                    unloader.end()
                }
        }

        loader(allocator, buf.toByteArray().asChannel).use { loader ->
            assertEquals(2, loader.pageCount)

            Relation(allocator, loader.schema).use { rel ->
                val listVec = rel["list"]

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(list0, listVec.getObject(0))
                assertEquals(list1, listVec.getObject(1))

                loader.loadPage(1, rel)

                assertEquals(1, rel.rowCount)
                assertEquals(list2, listVec.getObject(0))

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(list0, listVec.getObject(0))
                assertEquals(list1, listVec.getObject(1))
            }
        }
    }

    @Test
    fun testDuvRoundTrip() {
        val duv = DenseUnionVector(
            allocator, "duv",
            listOf(
                IntVector.open(allocator, "i32", false),
                Utf8Vector(allocator, "utf8", true)
            )
        )

        val i32Leg = duv.vectorFor("i32")
        val utf8Leg = duv.vectorFor("utf8")

        i32Leg.writeInt(12)
        utf8Leg.writeObject("hello")
        utf8Leg.writeObject("world!")
        i32Leg.writeInt(34)
        utf8Leg.writeNull()

        val duvValues = listOf(12, "hello", "world!", 34, null)

        assertEquals(duvValues, duv.asList)

        val buf = ByteArrayOutputStream()

        Relation(allocator, listOf(duv), duv.valueCount).use { rel ->
            rel.startUnload(Channels.newChannel(buf)).use { unloader ->
                unloader.writePage()
                unloader.end()
            }
        }

        loader(allocator, buf.toByteArray().asChannel).use { loader ->
            loader.loadPage(0, allocator).use { rel ->
                assertEquals(duvValues, rel["duv"].asList)
            }
        }
    }

    @Test
    fun `Arrow files round-trip through a channel with short reads`() {
        val bytes = Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRows(mapOf("i32" to 1), mapOf("i32" to 2))
            rel.asArrowFile
        }

        val inner = bytes.asChannel
        val ch = object : SeekableByteChannel by inner {
            override fun read(dst: ByteBuffer): Int {
                val limit = dst.limit()
                dst.limit(dst.position() + minOf(dst.remaining(), 3))
                return try {
                    inner.read(dst)
                } finally {
                    dst.limit(limit)
                }
            }
        }

        loader(allocator, ch).use { loader ->
            assertEquals(1, loader.pageCount)
            loader.loadPage(0, allocator).use { rel ->
                assertEquals(listOf(1, 2), rel["i32"].asList)
            }
        }
    }

    @Test
    fun `Arrow files round-trip from the readable range of a larger buffer`() {
        val bytes = Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRows(mapOf("i32" to 1), mapOf("i32" to 2))
            rel.asArrowFile
        }

        for (prefix in listOf(0, 3)) {
            allocator.buffer((prefix + bytes.size + 64).toLong()).use { buf ->
                buf.writeBytes(ByteArray(prefix))
                buf.writeBytes(bytes)
                buf.readerIndex(prefix.toLong())
                loader(buf).also {
                    assertEquals(prefix.toLong(), buf.readerIndex())
                    assertEquals((prefix + bytes.size).toLong(), buf.writerIndex())
                }
            }.use { loader ->
                assertEquals(1, loader.pageCount)
                loader.loadPage(0, allocator)
            }.use { rel ->
                assertEquals(listOf(1, 2), rel["i32"].asList)
            }
        }

        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun `Arrow files and streams load compressed record batches`() {
        val values = List(256) { if (it % 11 == 0) null else 7 }
        Relation(allocator, "i32" ofType maybe(VectorType.I32)).use { rel ->
            values.forEach { rel.writeRow(mapOf("i32" to it)) }

            rel.openAsRoot(allocator).use { root ->
                val factory = CommonsCompressionFactory.INSTANCE
                for (codec in listOf(CodecType.LZ4_FRAME, CodecType.ZSTD)) {
                    val stream = ByteArrayOutputStream()
                    ArrowStreamWriter(root, null, Channels.newChannel(stream), IpcOption.DEFAULT, factory, codec).use {
                        it.start()
                        it.writeBatch()
                        it.end()
                    }

                    Relation.openFromArrowStream(allocator, stream.toByteArray()).use {
                        assertEquals(values, it["i32"].asList)
                    }

                    val file = ByteArrayOutputStream()
                    ArrowFileWriter(root, null, Channels.newChannel(file), emptyMap(), IpcOption.DEFAULT, factory, codec).use {
                        it.start()
                        it.writeBatch()
                        it.end()
                    }

                    loader(allocator, file.toByteArray()).use { it.loadPage(0, allocator) }.use {
                        assertEquals(values, it["i32"].asList)
                    }
                }
            }
        }

        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun `a page read that fails mid-channel releases its buffer`() {
        val buf = ByteArrayOutputStream()

        IntVector.open(allocator, "i32", false).use { i32 ->
            val rel = Relation(allocator, listOf(i32), 0)
            rel.startUnload(Channels.newChannel(buf)).use { unloader ->
                i32.writeInt(1)
                rel.endRow()
                unloader.writePage()
                unloader.end()
            }
        }

        val inner = buf.toByteArray().asChannel
        var interrupted = false
        val ch = object : SeekableByteChannel by inner {
            override fun read(dst: ByteBuffer): Int =
                if (interrupted) throw ClosedByInterruptException() else inner.read(dst)
        }

        loader(allocator, ch).use { loader ->
            interrupted = true
            Relation(allocator, loader.schema).use { rel ->
                assertThrows<ClosedByInterruptException> { loader.loadPage(0, rel) }
            }
        }

        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun `file loader and cursor retry the same page after a partial read fails`() {
        val buf = ByteArrayOutputStream()
        Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.startUnload(Channels.newChannel(buf)).use { unloader ->
                rel.writeRows(mapOf("i32" to 1))
                unloader.writePage()
                rel.clear()
                rel.writeRows(mapOf("i32" to 2))
                unloader.writePage()
                unloader.end()
            }
        }

        val inner = buf.toByteArray().asChannel
        var readsBeforeFailure = -1
        val ch = object : SeekableByteChannel by inner {
            override fun read(dst: ByteBuffer): Int = when (readsBeforeFailure) {
                0 -> {
                    readsBeforeFailure = -1
                    throw IOException("temporary read failure")
                }

                1 -> {
                    readsBeforeFailure = 0
                    val limit = dst.limit()
                    dst.limit(minOf(limit, dst.position() + 3))
                    try {
                        inner.read(dst)
                    } finally {
                        dst.limit(limit)
                    }
                }

                else -> inner.read(dst)
            }
        }

        loader(allocator, ch).use { loader ->
            Relation(allocator, loader.schema).use { rel ->
                readsBeforeFailure = 1
                assertThrows<IOException> { loader.loadNextPage(rel) }
                assertEquals(0, allocator.allocatedMemory)
                for (expected in 1..2) {
                    assertTrue(loader.loadNextPage(rel))
                    assertEquals(expected, rel["i32"].getInt(0))
                }
                assertFalse(loader.loadNextPage(rel))
            }

            loader.openCursor(allocator).use { cursor ->
                readsBeforeFailure = 1
                assertThrows<IOException> { cursor.tryAdvance { fail<Unit>("unexpected page") } }
                assertEquals(0, allocator.allocatedMemory)
                for (expected in 1..2) {
                    assertTrue(cursor.tryAdvance { rel -> assertEquals(expected, rel["i32"].getInt(0)) })
                }
                assertFalse(cursor.tryAdvance { fail<Unit>("unexpected page") })
            }
        }

        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun `fromRecordBatch releases the buffers it loaded when the load throws`() {
        val bytes = Relation(allocator, "i32" ofType VectorType.I32, "i64" ofType VectorType.I64).use { rel ->
            rel.writeRows(mapOf("i32" to 1, "i64" to 2L))
            rel.asArrowFile
        }

        ArrowFileLoader.openFromChannel(allocator, bytes.asChannel).use { loader ->
            loader.openPage(0).use { rb ->
                val i32Only = schema("i32" ofType VectorType.I32)
                assertThrows<IllegalArgumentException> { Relation.fromRecordBatch(allocator, i32Only, rb) }
            }
        }

        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun testStreamRoundTrip() {
        val row1 = mapOf("i32" to 4)
        val row2 = mapOf("i32" to 8)

        val bytes = Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRows(row1, row2)
            rel.asArrowStream
        }

        val rows = Relation.StreamLoader(allocator, bytes.asChannel).use { loader ->
            Relation(allocator, loader.schema).use { rel ->
                assertTrue(loader.loadNextPage(rel))

                rel.toMaps(SNAKE_CASE_STRING)
                    .also {
                        assertFalse(loader.loadNextPage(rel))
                    }
            }
        }

        assertEquals(listOf(row1, row2), rows)
    }

    @Test
    fun `byte-array Arrow IPC streams can end after the last complete batch`() {
        val bytes = Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRows(mapOf("i32" to 4), mapOf("i32" to 8))
            rel.asArrowStream
        }

        Relation.streamLoader(allocator, bytes.copyOf(bytes.size - Int.SIZE_BYTES)).use { loader ->
            Relation(allocator, loader.schema).use { rel ->
                assertTrue(loader.loadNextPage(rel))
                assertEquals(listOf(4, 8), rel["i32"].asList)
                assertFalse(loader.loadNextPage(rel))
            }
        }
    }

    @Test
    fun `byte-array Arrow IPC streams report interrupted end markers`() {
        val bytes = Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRows(mapOf("i32" to 4), mapOf("i32" to 8))
            rel.asArrowStream
        }
        val prefix = bytes.copyOf(bytes.size - Int.SIZE_BYTES)
        val legacyEnd = ByteArray(Int.SIZE_BYTES)
        val continuationEnd = ByteArray(Int.SIZE_BYTES) { -1 } + legacyEnd

        for (marker in listOf(legacyEnd, continuationEnd)) {
            Relation.streamLoader(allocator, prefix + marker).use { loader ->
                Relation(allocator, loader.schema).use { rel ->
                    assertTrue(loader.loadNextPage(rel))
                    assertFalse(loader.loadNextPage(rel))
                }
            }
            for (length in 1 until marker.size) {
                Relation.streamLoader(allocator, prefix + marker.copyOf(length)).use { loader ->
                    Relation(allocator, loader.schema).use { rel ->
                        assertTrue(loader.loadNextPage(rel))
                        assertThrows<IOException> { loader.loadNextPage(rel) }
                    }
                }
            }
        }
        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun `a stream that starts with a record batch releases its body and input channel`() {
        val bytes = ByteArrayOutputStream()
        Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRow(mapOf("i32" to 1))
            WriteChannel(Channels.newChannel(bytes)).use { ch ->
                rel.openArrowRecordBatch().use { MessageSerializer.serialize(ch, it) }
            }
        }

        Channels.newChannel(ByteArrayInputStream(bytes.toByteArray())).use { ch ->
            assertThrows<IllegalStateException> { Relation.StreamLoader(allocator, ch).use {} }
            assertFalse(ch.isOpen)
        }
        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun `a rejected stream dictionary batch releases its body`() {
        val bytes = ByteArrayOutputStream()
        val i32 = ArrowType.Int(32, true)
        val encoding = DictionaryEncoding(42, false, i32)
        val field = Field("i32", FieldType(false, i32, encoding), emptyList())
        Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRows(mapOf("i32" to 0), mapOf("i32" to 1))
            WriteChannel(Channels.newChannel(bytes)).use { ch ->
                MessageSerializer.serialize(ch, Schema(listOf(field)))
                ArrowDictionaryBatch(encoding.id, rel.openArrowRecordBatch(), false).use { MessageSerializer.serialize(ch, it) }
                rel.openArrowRecordBatch().use { MessageSerializer.serialize(ch, it) }
                ch.writeIntLittleEndian(0)
            }
        }

        Relation.streamLoader(allocator, bytes.toByteArray()).use { loader ->
            Relation(allocator, loader.schema).use { rel ->
                assertThrows<IllegalStateException> { loader.loadNextPage(rel) }
                assertEquals(0, allocator.allocatedMemory)
            }
        }
    }

    @Test
    fun testPromotion() {
        Relation(allocator).use { rel ->
            val intVec = rel.vectorFor("foo", I32_TYPE, false)
            intVec.writeInt(32)
            rel.endRow()

            assertEquals(listOf(mapOf("foo".kw to 32)), rel.asMaps)

            val strVec = rel.vectorFor("bar", UTF8_TYPE, false)
            strVec.writeObject("hello")
            rel.endRow()

            assertEquals(
                schema("foo" ofType maybe(VectorType.I32), "bar" ofType maybe(VectorType.UTF8)),
                rel.schema
            )

            assertEquals(
                listOf(
                    mapOf("foo".kw to 32),
                    mapOf("bar".kw to "hello")
                ),
                rel.asMaps
            )
        }
    }

    @Test
    fun testWriteRows() {
        val rows = listOf(
            mapOf("foo" to 32),
            mapOf("foo" to 64, "bar" to "hello"),
            mapOf("bar" to listOf("a", "promotion"))
        )
        Relation.openFromRows(allocator, rows).use { rel ->
            assertEquals(
                schema(
                    "foo" ofType maybe(VectorType.I32),
                    "bar".asUnionFieldOf(
                        "utf8" to maybe(VectorType.UTF8),
                        "list" to listTypeOf(VectorType.UTF8)
                    )
                ),
                rel.schema
            )

            assertEquals(rows, rel.toMaps(SNAKE_CASE_STRING))
        }
    }

    // xtdb.expression emits a read that faults on a bottom-typed column, relying on this to keep it
    // unreachable - so a change to this padding is not a local change (#5948).
    @Test
    fun `endRows takes a short column off the lattice bottom`() {
        Relation(allocator, listOf(NullVector("a", false)), 0).use { rel ->
            assertEquals(VectorType.Nothing, rel["a"].type)

            rel.endRows(1)
            assertEquals(VectorType.Null, rel["a"].type, "padding writes a real null")
        }
    }
}
