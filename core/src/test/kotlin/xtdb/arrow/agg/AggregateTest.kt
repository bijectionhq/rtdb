package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.RelationReader
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.arrow.*
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.fromLegs
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.scalar
import java.math.BigDecimal
import java.math.BigInteger
import kotlin.use

class AggregateTest {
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
    fun `Sum aggregates integer values`() {
        Vector.fromList(allocator, "values", I32, listOf(10, 20, 30, 40)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 4)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(30, result.getInt(0))
                        assertEquals(70, result.getInt(1))
                    }
                }
            }
        }
    }

    @Test
    fun `Sum handles nulls`() {
        Vector.fromList(allocator, "values", maybe(I32), listOf(10, null, 30)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 0)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 3)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(1, result.valueCount)
                        assertEquals(40, result.getInt(0))
                    }
                }
            }
        }
    }

    @Test
    fun `Average calculates mean of values`() {
        Vector.fromList(allocator, "values", F64, listOf(10.0, 20.0, 30.0, 40.0)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 4)
                val avgFactory = Average("values", valuesVec.type, "avg", false)
                avgFactory.build(allocator, RelationReader.DUAL).use { avgAgg ->
                    avgAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    avgAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(15.0, result.getDouble(0), 0.0001)
                        assertEquals(35.0, result.getDouble(1), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Variance population calculates variance`() {
        Vector.fromList(allocator, "values", F64, listOf(10.0, 20.0, 30.0, 40.0)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 4)
                val varFactory = VariancePop("values", "var", false)
                varFactory.build(allocator, RelationReader.DUAL).use { varAgg ->
                    varAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    varAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(25.0, result.getDouble(0), 0.0001)
                        assertEquals(25.0, result.getDouble(1), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Variance sample calculates sample variance`() {
        Vector.fromList(allocator, "values", F64, listOf(10.0, 20.0, 30.0)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 0)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 3)
                val varFactory = VarianceSamp("values", "var", false)
                varFactory.build(allocator, RelationReader.DUAL).use { varAgg ->
                    varAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    varAgg.openFinishedVector().use { result ->
                        assertEquals(1, result.valueCount)
                        assertEquals(100.0, result.getDouble(0), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `StdDev population calculates standard deviation`() {
        Vector.fromList(allocator, "values", F64, listOf(10.0, 20.0, 30.0, 40.0)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 4)
                val stdDevFactory = StdDevPop("values", "std-dev", false)
                stdDevFactory.build(allocator, RelationReader.DUAL).use { stdDevAgg ->
                    stdDevAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    stdDevAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(5.0, result.getDouble(0), 0.0001)
                        assertEquals(5.0, result.getDouble(1), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `StdDev sample calculates sample standard deviation`() {
        Vector.fromList(allocator, "values", F64, listOf(10.0, 20.0, 30.0)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 0)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 3)
                val stdDevFactory = StdDevSamp("values", "std-dev", false)
                stdDevFactory.build(allocator, RelationReader.DUAL).use { stdDevAgg ->
                    stdDevAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    stdDevAgg.openFinishedVector().use { result ->
                        assertEquals(1, result.valueCount)
                        assertEquals(10.0, result.getDouble(0), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Variance handles nulls correctly`() {
        Vector.fromList(allocator, "values", maybe(F64), listOf(10.0, null, 30.0)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 0)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 3)
                val varFactory = VariancePop("values", "var", false)
                varFactory.build(allocator, RelationReader.DUAL).use { varAgg ->
                    varAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    varAgg.openFinishedVector().use { result ->
                        assertEquals(1, result.valueCount)
                        assertEquals(100.0, result.getDouble(0), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Sum aggregates decimal values`() {
        val decimalType = scalar(ArrowType.Decimal(10, 2, 128))
        Vector.fromList(allocator, "values", decimalType,
            listOf(BigDecimal("10.50"), BigDecimal("20.25"), BigDecimal("30.75"), BigDecimal("40.00"))).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 4)
                val sumFactory = Sum("values", "sum", decimalType, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(BigDecimal("30.75"), result.getObject(0))
                        assertEquals(BigDecimal("70.75"), result.getObject(1))
                    }
                }
            }
        }
    }

    private fun decimalSum(
        decimalType: ArrowType.Decimal, values: List<BigDecimal?>, groups: List<Int>, hasZeroRow: Boolean = false,
    ): List<Any?> =
        Vector.fromList(allocator, "values", maybe(scalar(decimalType)), values).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, groups).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), values.size)
                Sum("values", "sum", maybe(scalar(decimalType)), hasZeroRow).build(allocator, RelationReader.DUAL).use { agg ->
                    agg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    agg.openFinishedVector().use { it.asList }
                }
            }
        }

    @Test
    fun `decimal Sum of a group with only null values is null`() {
        val decimalType = ArrowType.Decimal(10, 2, 128)

        assertEquals(
            listOf(null, BigDecimal("4.25"), null),
            decimalSum(
                decimalType,
                listOf(null, BigDecimal("1.50"), null, null, BigDecimal("2.75"), null),
                listOf(0, 1, 0, 1, 1, 2)
            )
        )

        assertEquals(listOf(null), decimalSum(decimalType, emptyList(), emptyList(), hasZeroRow = true))
    }

    private fun decimalSumOfCoefficients(
        decimalType: ArrowType.Decimal, values: List<BigInteger?>, groups: List<Int>,
    ): List<BigDecimal?> {
        return DecimalVector(allocator, "values", true, decimalType).use { valuesVec ->
            values.forEachIndexed { idx, v ->
                if (v == null) valuesVec.setNull(idx) else valuesVec.setBigDecimal(idx, BigDecimal(v, decimalType.scale))
            }
            Vector.fromList(allocator, "group-mapping", I32, groups).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), values.size)
                val outType = maybe(Sum.outType(valuesVec.type))
                Sum("values", "sum", outType, false).build(allocator, RelationReader.DUAL).use { agg ->
                    agg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    agg.openFinishedVector().use { result ->
                        assertEquals(decimalType, result.arrowType)
                        (0 until result.valueCount).map { if (result.isNull(it)) null else result.getObject(it) as BigDecimal }
                    }
                }
            }
        }
    }

    @Test
    fun `decimal Sum adds signed coefficients across the 64-bit word`() {
        val twoTo64 = BigInteger.ONE.shiftLeft(64)
        val max = BigInteger.ONE.shiftLeft(127) - BigInteger.ONE
        val min = BigInteger.ONE.shiftLeft(127).negate()

        val groups = listOf(
            listOf(twoTo64 - BigInteger.ONE, BigInteger.ONE),
            listOf(twoTo64.negate(), BigInteger.ONE),
            listOf(BigInteger.valueOf(-1), twoTo64, null, BigInteger.valueOf(-5)),
            listOf(twoTo64 - BigInteger.ONE, twoTo64 - BigInteger.ONE, twoTo64.negate()),
            listOf(max - BigInteger.ONE, BigInteger.ONE),
            listOf(min + BigInteger.ONE, BigInteger.valueOf(-1)),
            listOf(max, min),
            listOf(null, null),
        )

        val values = groups.flatten()
        val groupMapping = groups.flatMapIndexed { g, vs -> vs.map { g } }

        assertEquals(
            groups.map { vs -> vs.filterNotNull().takeIf { it.isNotEmpty() }?.reduce(BigInteger::add)?.let { BigDecimal(it) } },
            decimalSumOfCoefficients(ArrowType.Decimal(38, 0, 128), values, groupMapping)
        )
    }

    @Test
    fun `decimal Sum beyond 128 bits raises the BigDecimal route's error`() {
        val decimalType = ArrowType.Decimal(38, 0, 128)
        val max = BigInteger.ONE.shiftLeft(127) - BigInteger.ONE
        val min = BigInteger.ONE.shiftLeft(127).negate()

        assertThrows<UnsupportedOperationException> { decimalSumOfCoefficients(decimalType, listOf(max, BigInteger.ONE), listOf(0, 0)) }
        assertThrows<UnsupportedOperationException> { decimalSumOfCoefficients(decimalType, listOf(min, BigInteger.valueOf(-1)), listOf(0, 0)) }
    }

    @Test
    fun `narrow decimal Sum preserves its scale and signed coefficient range`() {
        for ((width, precision) in listOf(32 to 9, 64 to 18)) {
            val limit = BigInteger.ONE.shiftLeft(width - 1)
            val precisionLimit = BigInteger.TEN.pow(precision)
            val one = BigInteger.ONE
            val max = limit - one
            val min = limit.negate()
            val values = listOf(null, max - one, one, min + one, one.negate(), precisionLimit - one, one, null, one, max, min)
            val groups = listOf(0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5)
            for (scale in listOf(-2, 2)) {
                val decimalType = ArrowType.Decimal(precision, scale, width)
                val expected = listOf(null, max, min, precisionLimit, one, one.negate())
                assertEquals(expected.map { it?.let { BigDecimal(it, scale) } }, decimalSumOfCoefficients(decimalType, values, groups))
                assertEquals(listOf(null), decimalSum(decimalType, emptyList(), emptyList(), hasZeroRow = true))
            }
        }
    }

    @Test
    fun `narrow decimals sum into a result with a different scale`() {
        val sourceType = ArrowType.Decimal(9, 2, 32)
        val resultType = ArrowType.Decimal(9, 4, 32)
        DecimalVector(allocator, "values", true, sourceType).use { input ->
            input.writeObject(BigDecimal("1.50"))
            input.writeNull()
            input.writeObject(BigDecimal("0.25"))
            DecimalVector(allocator, "sum", true, resultType).use { result ->
                result.writeNull()
                val summer = input.sumInto(result)
                repeat(input.valueCount) { summer.sumRow(it, 0) }
                assertEquals(BigDecimal("1.7500"), result.getDecimal(0))
            }
        }
    }

    @Test
    fun `mixed narrow decimal Sum widens scale and skips undefined slots`() {
        val coarseType = ArrowType.Decimal(7, 2, 32)
        val fineType = ArrowType.Decimal(10, 4, 64)
        DenseUnionVector(allocator, "values").use { values ->
            val coarse = values.vectorFor(coarseType, true)
            val fine = values.vectorFor(fineType, true)
            coarse.writeObject(BigDecimal("1.50"))
            values.writeUndefined()
            fine.writeObject(BigDecimal("0.0025"))
            coarse.writeNull()
            values.writeNull()
            coarse.writeObject(BigDecimal("-0.25"))
            fine.writeObject(BigDecimal("-1.0025"))
            fine.writeNull()
            values.writeUndefined()

            val groups = listOf(0, 1, 0, 2, 0, 0, 3, 2, 2)
            Vector.fromList(allocator, "group-mapping", I32, groups).use { groupMapping ->
                val inRel = RelationReader.from(listOf(values), values.valueCount)
                val outType = maybe(Sum.outType(values.type))
                Sum("values", "sum", outType, false).build(allocator, RelationReader.DUAL).use { agg ->
                    agg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    agg.openFinishedVector().use { result ->
                        assertEquals(fineType, result.arrowType)
                        assertEquals(listOf(BigDecimal("1.2525"), null, null, BigDecimal("-1.0025")), result.asList)
                    }
                }
            }
        }
    }

    @Test
    fun `narrow decimal Sum can cancel a rescaled coefficient outside the signed width`() {
        val sourceType = ArrowType.Decimal(18, 0, 64)
        val resultType = ArrowType.Decimal(18, 1, 64)
        val magnitude = Long.MAX_VALUE / 10 + 1
        for (sign in listOf(1L, -1L)) {
            val addend = BigDecimal.valueOf(sign * magnitude)
            val accumulator = BigDecimal.valueOf(-4L * sign, 1)
            DecimalVector(allocator, "values", true, sourceType).use { input ->
                input.setBigDecimal(0, addend)
                DecimalVector(allocator, "sum", true, resultType).use { result ->
                    result.setBigDecimal(0, accumulator)
                    val summer = input.sumInto(result)
                    summer.sumRow(0, 0)
                    assertEquals(accumulator.add(addend), result.getDecimal(0))
                }
            }
        }
    }

    @Test
    fun `narrow decimal Sum reports overflow in both directions`() {
        for ((width, precision) in listOf(32 to 9, 64 to 18)) {
            val decimalType = ArrowType.Decimal(precision, 2, width)
            val limit = BigInteger.ONE.shiftLeft(width - 1)
            for ((coefficient, offset) in listOf(limit - BigInteger.ONE to BigInteger.ONE, limit.negate() to BigInteger.valueOf(-1))) {
                assertThrows<UnsupportedOperationException> {
                    decimalSumOfCoefficients(decimalType, listOf(coefficient, offset), listOf(0, 0))
                }
            }
        }
    }

    @Test
    fun `decimal256 Sum carries across every word and preserves signed endpoints`() {
        val one = BigInteger.ONE
        val max = one.shiftLeft(255) - one
        val min = one.shiftLeft(255).negate()
        val precisionLimit = BigInteger.TEN.pow(76)
        val carries = listOf(64, 128, 192).flatMap { bits ->
            val boundary = one.shiftLeft(bits)
            listOf(listOf(boundary - one, one), listOf(one, boundary - one), listOf(boundary.negate(), one))
        }
        val groups: List<List<BigInteger?>> = carries + listOf(
            listOf(max - one, one),
            listOf(min + one, one.negate()),
            listOf(max, min),
            listOf(precisionLimit - one, one),
            listOf(null, null),
        )
        val values = groups.flatten()
        val groupMapping = groups.flatMapIndexed { group, rows -> rows.map { group } }

        for (scale in listOf(-2, 2)) {
            val decimalType = ArrowType.Decimal(76, scale, 256)
            val expected = groups.map { rows -> rows.filterNotNull().reduceOrNull(BigInteger::add)?.let { BigDecimal(it, scale) } }
            assertEquals(expected, decimalSumOfCoefficients(decimalType, values, groupMapping))
            assertEquals(listOf(null), decimalSum(decimalType, emptyList(), emptyList(), hasZeroRow = true))
        }
    }

    @Test
    fun `decimal256 Sum preserves scale conversion and width widening`() {
        val cases = listOf(
            ArrowType.Decimal(76, 2, 256) to ArrowType.Decimal(76, 4, 256),
            ArrowType.Decimal(38, 2, 128) to ArrowType.Decimal(76, 2, 256),
        )
        for ((sourceType, resultType) in cases) {
            DecimalVector(allocator, "values", true, sourceType).use { input ->
                input.writeObject(BigDecimal("1.50"))
                input.writeNull()
                input.writeObject(BigDecimal("-0.25"))
                DecimalVector(allocator, "sum", true, resultType).use { result ->
                    result.writeNull()
                    val summer = input.sumInto(result)
                    repeat(input.valueCount) { summer.sumRow(it, 0) }
                    assertEquals(BigDecimal("1.25").setScale(resultType.scale), result.getDecimal(0))
                }
            }
        }
    }

    @Test
    fun `decimal256 Sum reports signed overflow without replacing the accumulator`() {
        val decimalType = ArrowType.Decimal(76, 2, 256)
        val limit = BigInteger.ONE.shiftLeft(255)
        val cases = listOf(limit - BigInteger.ONE to BigInteger.ONE, limit.negate() to BigInteger.valueOf(-1))
        for ((coefficient, offset) in cases) {
            val original = BigDecimal(coefficient, decimalType.scale)
            val addend = BigDecimal(offset, decimalType.scale)
            DecimalVector(allocator, "values", true, decimalType).use { input ->
                input.setBigDecimal(0, addend)
                DecimalVector(allocator, "sum", true, decimalType).use { result ->
                    result.setBigDecimal(0, original)
                    val expected = assertThrows<UnsupportedOperationException> { result.increment(0, addend) }
                    val summer = input.sumInto(result)
                    val actual = assertThrows<UnsupportedOperationException> { summer.sumRow(0, 0) }
                    assertEquals(expected.message, actual.message)
                    assertEquals(original, result.getDecimal(0))
                }
            }
        }
    }

    @Test
    fun `Average calculates mean of decimal values`() {
        val decimalType = scalar(ArrowType.Decimal(10, 2, 128))
        Vector.fromList(allocator, "values", decimalType,
            listOf(BigDecimal("10.00"), BigDecimal("20.00"), BigDecimal("30.00"), BigDecimal("40.00"))).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 4)
                val avgFactory = Average("values", valuesVec.type, "avg", false)
                avgFactory.build(allocator, RelationReader.DUAL).use { avgAgg ->
                    avgAgg.aggregate(inRel, groupMapping, RowMask.all(inRel.rowCount))
                    avgAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(15.0, result.getDouble(0), 0.0001)
                        assertEquals(35.0, result.getDouble(1), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Sum excludes rows the mask does not set`() {
        val mask = RowMask.ofWords(longArrayOf(0b0101L), 4)
        Vector.fromList(allocator, "values", I32, listOf(10, 20, 30, 40)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 4)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping, mask)
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(10, result.getInt(0))
                        assertEquals(30, result.getInt(1))
                    }
                }
            }
        }
    }

    @Test
    fun `Sum reads NULL for a group the mask excludes entirely`() {
        val mask = RowMask.ofWords(longArrayOf(0b011L), 3)
        Vector.fromList(allocator, "values", I32, listOf(10, 20, 30)).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, listOf(0, 0, 1)).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), 3)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping, mask)
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(30, result.getInt(0))
                        assertEquals(true, result.isNull(1))
                    }
                }
            }
        }
    }

    private fun decimalMinMax(
        decimalType: ArrowType.Decimal, values: List<BigDecimal?>, groups: List<Int>, mask: RowMask, isMin: Boolean,
        valuesType: VectorType = maybe(scalar(decimalType)),
    ): List<Any?> =
        Vector.fromList(allocator, "values", valuesType, values).use { valuesVec ->
            Vector.fromList(allocator, "group-mapping", I32, groups).use { groupMapping ->
                val inRel = RelationReader.from(listOf(valuesVec), values.size)
                DecimalMinMax("values", "out", decimalType, false, isMin).build(allocator, RelationReader.DUAL).use { agg ->
                    agg.aggregate(inRel, groupMapping, mask)
                    agg.openFinishedVector().use { result ->
                        assertEquals(maybe(scalar(decimalType)), result.type)
                        result.asList
                    }
                }
            }
        }

    @Test
    fun `DecimalMinMax picks the signed extreme coefficient per group across words`() {
        for ((decimalType, scale) in listOf(ArrowType.Decimal(38, 2, 128) to 2, ArrowType.Decimal(76, 0, 256) to 0)) {
            fun dec(unscaled: String) = BigDecimal(BigInteger(unscaled), scale)

            val twoTo64 = "18446744073709551616"
            val twoTo64Less1 = "18446744073709551615"
            val values = listOf(
                dec(twoTo64Less1), dec(twoTo64), dec("-1"), null,
                dec("-$twoTo64"), dec("-$twoTo64Less1"), dec("0"),
                null, null,
                dec("-999"), dec("350"), dec("999"), dec("350"),
            )
            val groups = listOf(0, 0, 0, 0, 1, 1, 1, 2, 2, 3, 3, 3, 3)
            val mask = RowMask.Builder(values.size).apply { (0 until 9).forEach(this::add); add(10); add(12) }.build()

            assertEquals(
                listOf(dec("-1"), dec("-$twoTo64"), null, dec("350")),
                decimalMinMax(decimalType, values, groups, mask, isMin = true), "min $decimalType"
            )
            assertEquals(
                listOf(dec(twoTo64), dec("0"), null, dec("350")),
                decimalMinMax(decimalType, values, groups, mask, isMin = false), "max $decimalType"
            )
        }
    }

    @Test
    fun `DecimalMinMax compares a union reader through its values`() {
        val decimalType = ArrowType.Decimal(10, 2, 128)
        val values = listOf(BigDecimal("3.50"), BigDecimal("-1.25"), BigDecimal("7.10"))

        assertEquals(
            listOf(BigDecimal("-1.25")),
            decimalMinMax(decimalType, values, listOf(0, 0, 0), RowMask.all(3), isMin = true, valuesType = fromLegs(scalar(decimalType), UTF8))
        )
    }
}
