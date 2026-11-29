package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.IntervalUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.time.Interval
import java.math.BigDecimal

class ValueBoxTest {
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
    fun `a boxed decimal reader copies its positioned coefficient and keeps the precision refusal`() {
        val type = ArrowType.Decimal(5, 2, 32)
        DecimalVector(allocator, "src", false, type).use { src ->
            src.writeObject(BigDecimal("-999.99"))
            src.writeObject(BigDecimal("999.99"))
            src.writeObject(BigDecimal("1.00"))
            src.setBigDecimal(2, BigDecimal("1000.00"))

            DecimalVector(allocator, "dst", false, type).use { dst ->
                val reader = src.valueReader()
                val box = ValueBox()

                reader.pos = 0
                box.writeReader(type.toLeg(), reader)
                assertFalse(box.isNull)
                assertEquals(type.toLeg(), box.leg)
                assertEquals(BigDecimal("-999.99"), box.readObject())
                assertTrue(box.copyIdentityTo(dst))

                reader.pos = 1
                dst.writeValue(box)

                reader.pos = 2
                assertFalse(box.copyIdentityTo(dst))
                assertEquals(BigDecimal("1000.00"), assertThrows<InvalidWriteObjectException> { dst.writeValue(box) }.obj)

                assertEquals(listOf(BigDecimal("-999.99"), BigDecimal("999.99")), dst.asList)
            }
        }
    }

    @Test
    fun `a boxed interval reader copies its positioned components`() {
        val type = ArrowType.Interval(IntervalUnit.MONTH_DAY_NANO)
        IntervalMonthDayNanoVector(allocator, "src", false).use { src ->
            src.writeObject(Interval(-4, 3, 2))

            IntervalMonthDayNanoVector(allocator, "dst", false).use { dst ->
                val reader = src.valueReader()
                reader.pos = 0
                val box = ValueBox().apply { writeReader(type.toLeg(), reader) }
                dst.writeValue(box)
                assertEquals(listOf(Interval(-4, 3, 2)), dst.asList)
            }
        }
    }

    @Test
    fun `a later write replaces a boxed reader`() {
        val type = ArrowType.Decimal(5, 2, 32)
        DecimalVector(allocator, "src", false, type).use { src ->
            src.writeObject(BigDecimal("1.00"))
            val reader = src.valueReader().apply { pos = 0 }

            DecimalVector(allocator, "dst", false, type).use { dst ->
                val box = ValueBox()

                box.writeReader(type.toLeg(), reader)
                box.writeNull()
                assertTrue(box.isNull)
                assertNull(box.readObject())

                box.writeReader(type.toLeg(), reader)
                box.writeObject(type.toLeg(), BigDecimal("2.00"))
                assertFalse(box.copyIdentityTo(dst))
                assertEquals(BigDecimal("2.00"), box.readObject())

                box.writeReader(type.toLeg(), reader)
                box.writeLong("i64", 3)
                assertFalse(box.copyIdentityTo(dst))
                assertEquals("i64", box.leg)
                assertEquals(3L, box.readLong())
                assertNull(box.readObject())

                box.writeReader(type.toLeg(), reader)
                box.writeDouble("f64", 4.5)
                assertFalse(box.copyIdentityTo(dst))
                assertEquals(4.5, box.readDouble())
                assertNull(box.readObject())

                box.writeReader(type.toLeg(), reader)
                assertFalse(box.isNull)
                assertEquals(BigDecimal("1.00"), box.readObject())
                box.writeNull()
                assertTrue(box.isNull)
                assertFalse(box.copyIdentityTo(dst))
                assertEquals(0, dst.valueCount)
            }
        }
    }
}
