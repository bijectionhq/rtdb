package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.arrow.Vector.Companion.openVector
import java.math.BigDecimal
import java.math.BigInteger

class DecimalVectorTest {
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
    fun `test DecimalVector`() {
        DecimalVector(
            allocator, "dec",
            true, ArrowType.Decimal(5, 2, 32)
        ).use { dec ->

            dec.writeObject(BigDecimal("123.45"))
            dec.writeObject(BigDecimal("789.01"))
            dec.writeNull()

            assertEquals(3, dec.valueCount)
            assertEquals(listOf(BigDecimal("123.45"), BigDecimal("789.01"), null), dec.asList)


            // precision error
            assertThrows<InvalidWriteObjectException> {
                dec.writeObject(BigDecimal("1234567890.01"))
            }

            // scale error
            assertThrows<InvalidWriteObjectException> {
                dec.writeObject(BigDecimal("12.345"))
            }
        }
    }

    @Test
    fun `test different precisions`() {
        DecimalVector(
            allocator, "dec",
            true, ArrowType.Decimal(32, 2, 128)
        ).use { dec ->

            dec.writeObject(BigDecimal("0.01"))
            dec.writeObject(BigDecimal("24580955505371094.01"))

            assertEquals(2, dec.valueCount)
            assertEquals(listOf(BigDecimal("0.01"), BigDecimal("24580955505371094.01")), dec.asList)
        }
    }

    @Test
    fun `identity writes preserve the coefficient and check precision and scale`() {
        val type = ArrowType.Decimal(5, 2, 32)
        DecimalVector(allocator, "src", true, type).use { src ->
            val values = listOf(BigDecimal("-3.75"), BigDecimal("999.99"), null)
            values.forEach(src::writeObject)
            src.setBigDecimal(3, BigDecimal("1000.00"))

            DecimalVector(allocator, "dst", false, type).use { dst ->
                val reader = src.valueReader()
                assertTrue(reader.next().copyIdentityTo(dst))
                assertFalse(dst.nullable)
                dst.writeValue(reader.next())
                dst.writeValue(reader.next())
                assertThrows<InvalidWriteObjectException> { dst.writeValue(reader.next()) }

                assertEquals(values, dst.asList)
            }

            DecimalVector(allocator, "other-scale", false, ArrowType.Decimal(5, 3, 32)).use { dst ->
                val reader = src.valueReader()
                assertThrows<InvalidWriteObjectException> { dst.writeValue(reader.next()) }
            }
        }
    }

    @Test
    fun `identity copies the exact signed precision bounds for every width`() {
        for ((bits, precision) in listOf(32 to 9, 64 to 18, 128 to 38, 256 to 76)) {
            val scale = -2
            val type = ArrowType.Decimal(precision, scale, bits)
            val limit = BigInteger.TEN.pow(precision)
            val max = BigDecimal(limit - BigInteger.ONE, scale)
            val outside = BigDecimal(limit, scale)
            DecimalVector(allocator, "src", false, type).use { src ->
                src.writeObject(max)
                src.writeObject(max.negate())
                src.setBigDecimal(2, outside)
                src.setBigDecimal(3, outside.negate())

                DecimalVector(allocator, "dst", false, type).use { dst ->
                    val reader = src.valueReader()
                    assertTrue(reader.next().copyIdentityTo(dst))
                    assertTrue(reader.next().copyIdentityTo(dst))
                    for (invalid in listOf(outside, outside.negate())) {
                        reader.next()
                        assertFalse(reader.copyIdentityTo(dst))
                        assertEquals(invalid, assertThrows<InvalidWriteObjectException> { dst.writeValue(reader) }.obj)
                    }
                    assertEquals(listOf(max, max.negate()), dst.asList)
                }
            }
        }
    }

    @Test
    fun `identity copies across precisions check the destination's signed bounds`() {
        val inRange = listOf(BigDecimal("-99.99"), BigDecimal("99.99"), BigDecimal("0.00"))
        val outside = listOf(BigDecimal("-100.00"), BigDecimal("100.00"), BigDecimal("1000.00"))
        DecimalVector(allocator, "src", false, ArrowType.Decimal(5, 2, 32)).use { src ->
            inRange.forEach(src::writeObject)
            outside.forEachIndexed { i, v -> src.setBigDecimal(inRange.size + i, v) }

            DecimalVector(allocator, "narrower", false, ArrowType.Decimal(4, 2, 32)).use { dst ->
                val reader = src.valueReader()
                repeat(inRange.size) { assertTrue(reader.next().copyIdentityTo(dst)) }
                for (invalid in outside) {
                    reader.next()
                    assertFalse(reader.copyIdentityTo(dst))
                    assertEquals(invalid, assertThrows<InvalidWriteObjectException> { dst.writeValue(reader) }.obj)
                }
                assertEquals(inRange, dst.asList)
            }

            DecimalVector(allocator, "wider", false, ArrowType.Decimal(9, 2, 32)).use { dst ->
                val reader = src.valueReader()
                repeat(src.valueCount) { assertTrue(reader.next().copyIdentityTo(dst)) }
                assertEquals(inRange + outside, dst.asList)
            }

            DecimalVector(allocator, "other-width", false, ArrowType.Decimal(5, 2, 64)).use { dst ->
                val reader = src.valueReader()
                assertFalse(reader.next().copyIdentityTo(dst))
                dst.writeValue(reader)
                assertEquals(listOf(BigDecimal("-99.99")), dst.asList)
            }
        }
    }

    @Test
    fun `decimal identity writes follow selected dense union offsets`() {
        val type = ArrowType.Decimal(5, 2, 32)
        val unionType = VectorType.fromLegs(VectorType.Scalar(type), VectorType.I64)
        allocator.openVector("src", unionType).use { src ->
            val decimals = src.vectorFor(type.toLeg())
            src.writeObject(7L)
            decimals.writeObject(BigDecimal("-3.75"))
            src.writeObject(8L)
            decimals.writeObject(BigDecimal("12.34"))

            DecimalVector(allocator, "dst", false, type).use { dst ->
                val reader = src.select(intArrayOf(3, 1)).valueReader()
                assertTrue(reader.next().copyIdentityTo(dst))
                assertTrue(reader.next().copyIdentityTo(dst))
                assertEquals(listOf(BigDecimal("12.34"), BigDecimal("-3.75")), dst.asList)
            }
        }
    }

    @Test
    fun `test negative scales`() {
        DecimalVector(
            allocator, "dec",
            true, ArrowType.Decimal(32, -2, 128)
        ).use { dec ->

            dec.writeObject(BigDecimal("1E+2"))
            dec.writeObject(BigDecimal("2E+2"))

            assertEquals(2, dec.valueCount)
            assertEquals(-2, (dec.getObject(0) as BigDecimal).scale())
            assertEquals(listOf(BigDecimal("1E+2"), BigDecimal("2E+2")), dec.asList)
        }
    }

    @Test
    fun `getAsDouble reads as BigDecimal doubleValue across scales and coefficient sizes`() {
        val twoTo53 = BigInteger.ONE.shiftLeft(53)
        val coefficients = listOf(
            BigInteger.ZERO, BigInteger.ONE, BigInteger.valueOf(-1), BigInteger.valueOf(12345), BigInteger.valueOf(-98765),
            BigInteger.valueOf(Int.MAX_VALUE.toLong()), BigInteger.valueOf(Int.MIN_VALUE.toLong()),
            BigInteger.valueOf(1L shl 52) + BigInteger.ONE,
            twoTo53 - BigInteger.ONE, (twoTo53 - BigInteger.ONE).negate(), twoTo53, twoTo53.negate(),
            twoTo53 + BigInteger.ONE, (twoTo53 + BigInteger.ONE).negate(),
            BigInteger.valueOf(Long.MAX_VALUE), BigInteger.valueOf(Long.MIN_VALUE),
            BigInteger.ONE.shiftLeft(64) + BigInteger.ONE, BigInteger.ONE.shiftLeft(100).negate(),
        )

        for ((width, precision) in listOf(32 to 9, 64 to 18, 128 to 38, 256 to 76)) {
            val fitting = coefficients.filter { it.bitLength() < width }
            for (scale in listOf(-2, 0, 1, 2, 7, 22, 23, 30).filter { it <= precision }) {
                DecimalVector(allocator, "dec", true, ArrowType.Decimal(precision, scale, width)).use { dec ->
                    fitting.forEachIndexed { idx, c -> dec.setBigDecimal(idx, BigDecimal(c, scale)) }
                    dec.setNull(fitting.size)

                    fitting.forEachIndexed { idx, c ->
                        assertEquals(BigDecimal(c, scale).toDouble(), dec.getAsDouble(idx), "coefficient $c, scale $scale, width $width")
                    }
                }
            }
        }
    }

    @Test
    fun `increment starts a null slot at its own scale`() {
        DecimalVector(allocator, "sum", true, ArrowType.Decimal(10, 4, 128)).use { sum ->
            sum.writeNull()
            sum.increment(0, BigDecimal("1.50"))
            assertEquals(BigDecimal("1.5000"), sum.getDecimal(0))
            sum.increment(0, BigDecimal("0.25"))
            assertEquals(BigDecimal("1.7500"), sum.getDecimal(0))
        }
    }
}
