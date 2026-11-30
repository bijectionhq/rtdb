package xtdb.arrow

import com.carrotsearch.hppc.DoubleArrayList
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.ArrowType.Decimal
import xtdb.api.query.IKeyFn
import xtdb.arrow.agg.VectorSummer
import xtdb.arrow.metadata.MetadataFlavour
import xtdb.api.error.Unsupported
import xtdb.hash.addDoubles
import xtdb.util.Hasher
import java.math.BigDecimal
import java.math.BigInteger
import java.nio.ByteOrder

private const val DECIMAL_ERROR_KEY = "xtdb.error/decimal-error"
private val LITTLE_ENDIAN = ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN

// `DecimalUtility` stores a 128-bit coefficient as one native-endian two's-complement integer
private val LOW_WORD = if (LITTLE_ENDIAN) 0 else 1
private val HIGH_WORD = 1 - LOW_WORD

private val EXACT_DOUBLE_POWERS_OF_TEN = DoubleArray(23) { "1e$it".toDouble() }
private const val MAX_EXACT_DOUBLE_INT = 1L shl 53

class DecimalVector private constructor(
    override val al: BufferAllocator,
    override var name: String, override var valueCount: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer,
    private val decimalType: Decimal
) : NumericVector(), MetadataFlavour.Number {

    companion object {
        private val BIT_WIDTHS = setOf(32, 64, 128, 256)
    }

    val precision = decimalType.precision
    val scale = decimalType.scale
    val bitWidth = decimalType.bitWidth

    init {
        require(bitWidth in BIT_WIDTHS) { "Invalid bit width for DecimalVector: $bitWidth" }
    }

    constructor(al: BufferAllocator, name: String, nullable: Boolean, decimalType: Decimal)
            : this(al, name, 0, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al), decimalType)

    override val byteWidth = (bitWidth / 8)

    private val coefficientBounds by lazy(LazyThreadSafetyMode.NONE) {
        if (precision < 1 || precision >= bitWidth) null
        else {
            val max = BigInteger.TEN.pow(precision) - BigInteger.ONE
            if (max.bitLength() >= bitWidth) null else max.negate().toByteArray() to max.toByteArray()
        }
    }

    override val arrowType: ArrowType = Decimal(precision, scale, bitWidth)

    fun getDecimal(idx: Int) = dataBuffer.readBigDecimal(idx, scale, byteWidth)

    override fun getAsFloat(idx: Int): Float = getDecimal(idx).toFloat()
    private val exactScaleDivisor =
        if (bitWidth <= 128 && scale in EXACT_DOUBLE_POWERS_OF_TEN.indices) EXACT_DOUBLE_POWERS_OF_TEN[scale] else 0.0

    override fun getAsDouble(idx: Int): Double {
        if (exactScaleDivisor != 0.0) {
            val coefficient = when (bitWidth) {
                32, 64 -> narrowCoefficient(idx)
                else -> {
                    val low = dataBuffer.getLong(idx * 2 + LOW_WORD)
                    if (dataBuffer.getLong(idx * 2 + HIGH_WORD) != (low shr 63)) return getDecimal(idx).toDouble()
                    low
                }
            }

            // a coefficient and divisor both exact as doubles: one correctly-rounded division, as `BigDecimal.doubleValue` gives
            if (coefficient in -MAX_EXACT_DOUBLE_INT..MAX_EXACT_DOUBLE_INT)
                return coefficient.toDouble() / exactScaleDivisor
        }
        return getDecimal(idx).toDouble()
    }

    override fun setBigDecimal(idx: Int, v: BigDecimal) {
        ensureCapacity(idx + 1)
        setNotNull(idx)
        dataBuffer.setBigDecimal(idx, v, byteWidth)
        valueCount = maxOf(valueCount, idx + 1)
    }

    internal fun setCoefficient(idx: Int, src: ArrowBufPointer) {
        require(src.length == byteWidth.toLong()) { "coefficient of ${src.length} bytes into a $byteWidth-byte decimal" }
        ensureCapacity(idx + 1)
        setNotNull(idx)
        dataBuffer.ensureCapacity((idx + 1).toLong() * byteWidth)
            .setBytes(idx.toLong() * byteWidth, src.buf!!, src.offset, src.length)
        valueCount = maxOf(valueCount, idx + 1)
    }

    fun increment(idx: Int, v: BigDecimal) {
        ensureCapacity(idx + 1)
        setBigDecimal(idx, (if (isNull(idx)) BigDecimal.ZERO.setScale(scale) else getDecimal(idx)).add(v))
    }

    private fun narrowCoefficient(idx: Int): Long =
        if (bitWidth == 32) dataBuffer.getInt(idx).toLong() else dataBuffer.getLong(idx)

    private fun addNarrowCoefficient(idx: Int, src: DecimalVector, srcIdx: Int, scaleMultiplier: Long) {
        ensureCapacity(idx + 1)
        val coefficient = src.narrowCoefficient(srcIdx)
        val input = try {
            if (scaleMultiplier == 1L) coefficient else Math.multiplyExact(coefficient, scaleMultiplier)
        } catch (_: ArithmeticException) {
            increment(idx, src.getDecimal(srcIdx))
            return
        }
        val accumulator = if (isNull(idx)) 0L else narrowCoefficient(idx)
        val sum = accumulator + input
        val overflow =
            if (bitWidth == 32) sum != sum.toInt().toLong()
            else ((accumulator xor sum) and (input xor sum)) < 0
        if (overflow) {
            increment(idx, src.getDecimal(srcIdx))
            return
        }

        if (bitWidth == 32) dataBuffer[idx] = sum.toInt() else dataBuffer[idx] = sum
        setNotNull(idx)
        valueCount = maxOf(valueCount, idx + 1)
    }

    /**
     * Adds the 128-bit coefficient at [srcIdx] of [src] to the one at [idx], both at the same scale.
     */
    private fun addCoefficient128(idx: Int, src: DecimalVector, srcIdx: Int) {
        ensureCapacity(idx + 1)
        val srcLow = src.dataBuffer.getLong(srcIdx * 2 + LOW_WORD)
        val srcHigh = src.dataBuffer.getLong(srcIdx * 2 + HIGH_WORD)

        val low: Long
        val high: Long
        if (isNull(idx)) {
            low = srcLow
            high = srcHigh
        } else {
            val accLow = dataBuffer.getLong(idx * 2 + LOW_WORD)
            val accHigh = dataBuffer.getLong(idx * 2 + HIGH_WORD)
            low = accLow + srcLow
            high = accHigh + srcHigh + (if (low.toULong() < accLow.toULong()) 1L else 0L)

            // the signed sum overflows 128 bits: the BigDecimal route raises its error for a coefficient that does not fit
            if (((accHigh xor high) and (srcHigh xor high)) < 0) {
                increment(idx, src.getDecimal(srcIdx))
                return
            }
        }

        dataBuffer[idx * 2 + LOW_WORD] = low
        dataBuffer[idx * 2 + HIGH_WORD] = high
        setNotNull(idx)
        valueCount = maxOf(valueCount, idx + 1)
    }

    private fun addCoefficient256(idx: Int, src: DecimalVector, srcIdx: Int) {
        ensureCapacity(idx + 1)
        val lowWord = if (LITTLE_ENDIAN) 0 else 3
        val step = if (LITTLE_ENDIAN) 1 else -1
        val srcBase = srcIdx.toLong() * 4 + lowWord
        val accBase = idx.toLong() * 4 + lowWord
        val hasAccumulator = !isNull(idx)

        fun source(word: Int) = src.dataBuffer.getLong(srcBase + word * step)
        fun accumulator(word: Int) = if (hasAccumulator) dataBuffer.getLong(accBase + word * step) else 0L

        val accLow = accumulator(0)
        val low = accLow + source(0)
        val lowCarry = carryOut(accLow, low, 0L)
        val accMiddleLow = accumulator(1)
        val middleLow = accMiddleLow + source(1) + lowCarry
        val middleLowCarry = carryOut(accMiddleLow, middleLow, lowCarry)
        val accMiddleHigh = accumulator(2)
        val middleHigh = accMiddleHigh + source(2) + middleLowCarry
        val middleHighCarry = carryOut(accMiddleHigh, middleHigh, middleLowCarry)
        val accHigh = accumulator(3)
        val srcHigh = source(3)
        val high = accHigh + srcHigh + middleHighCarry

        if (((accHigh xor high) and (srcHigh xor high)) < 0) {
            increment(idx, src.getDecimal(srcIdx))
            return
        }

        dataBuffer[accBase] = low
        dataBuffer[accBase + step] = middleLow
        dataBuffer[accBase + 2 * step] = middleHigh
        dataBuffer[accBase + 3 * step] = high
        setNotNull(idx)
        valueCount = maxOf(valueCount, idx + 1)
    }

    // An all-ones source word with a carry-in wraps to the accumulator word and carries out.
    private fun carryOut(accumulator: Long, sum: Long, carryIn: Long): Long =
        if (sum.toULong() < accumulator.toULong() || (carryIn != 0L && sum == accumulator)) 1L else 0L

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>): BigDecimal = getDecimal(idx)

    override fun writeObject0(value: Any) {
        if (value is BigDecimal) {
            if (value.precision() > precision || value.scale() != scale) {
                throw InvalidWriteObjectException(this, value)
            }

            // HACK, we throw unsupported here, but it should likely be dealt with in the EE if an object doesn't fit
            try {
                dataBuffer.writeBigDecimal(value, byteWidth)
            } catch (e: UnsupportedOperationException) {
                throw Unsupported(e.message, DECIMAL_ERROR_KEY, cause = e)
            }
            writeNotNull()
        } else throw InvalidWriteObjectException(this, value)
    }

    internal fun acceptsValue(src: DecimalVector, idx: Int): Boolean =
        scale == src.scale && bitWidth == src.bitWidth && precision >= 1 && fitsPrecision(src, idx)

    internal fun tryCopyValue(src: DecimalVector, idx: Int): Boolean {
        if (!acceptsValue(src, idx)) return false
        copyNonNullValue(src, idx)
        return true
    }

    private fun fitsPrecision(src: DecimalVector, idx: Int): Boolean {
        val (min, max) = coefficientBounds ?: return true
        val offset = idx.toLong() * byteWidth

        fun readByte(i: Int): Int {
            val physicalIndex = if (LITTLE_ENDIAN) i else byteWidth - 1 - i
            return src.dataBuffer.getByte(offset + physicalIndex).toInt() and 0xff
        }

        val highByte = readByte(byteWidth - 1)
        val negative = highByte >= 0x80
        val bound = if (negative) min else max
        val signExtension = if (negative) 0xff else 0
        for (i in byteWidth - 1 downTo 0) {
            val coefficientByte = if (i == byteWidth - 1) highByte else readByte(i)
            val boundByte = if (i < bound.size) (bound[bound.lastIndex - i].toInt() and 0xff) else signExtension
            if (coefficientByte != boundByte) {
                return if (negative) coefficientByte > boundByte else coefficientByte < boundByte
            }
        }
        return true
    }

    override fun writeValue0(v: ValueReader) {
        if (!v.copyIdentityTo(this)) writeObject(v.readObject())
    }

    override fun sumInto(outVec: Vector): VectorSummer {
        if (outVec !is DecimalVector) return super.sumInto(outVec)

        val scaleIncrease = outVec.scale.toLong() - scale
        if (bitWidth <= 64 && outVec.bitWidth <= 64 && scaleIncrease in 0L..18L) {
            var multiplier = 1L
            repeat(scaleIncrease.toInt()) { multiplier *= 10L }
            val scaleMultiplier = multiplier
            return VectorSummer { idx, groupIdx ->
                if (!isNull(idx))
                    outVec.addNarrowCoefficient(groupIdx, this, idx, scaleMultiplier)
            }
        }

        if (outVec.scale == scale && outVec.bitWidth == bitWidth) {
            when (bitWidth) {
                128 -> return VectorSummer { idx, groupIdx ->
                    if (!isNull(idx))
                        outVec.addCoefficient128(groupIdx, this, idx)
                }

                256 -> return VectorSummer { idx, groupIdx ->
                    if (!isNull(idx))
                        outVec.addCoefficient256(groupIdx, this, idx)
                }
            }
        }

        return VectorSummer { idx, groupIdx ->
            if (!isNull(idx))
                outVec.increment(groupIdx, getDecimal(idx))
        }
    }

    override fun hashCode0(idx: Int, hasher: Hasher) = hasher.hash(getAsDouble(idx))

    override fun openSlice(al: BufferAllocator) =
        DecimalVector(al, name, valueCount, validityBuffer?.openSlice(al), dataBuffer.openSlice(al), decimalType)

    override fun doublesTo(out: DoubleArrayList, sel: IntArray?) = out.addDoubles(valueCount, sel) { if (isNull(it)) 0.0 else getAsDouble(it) }
}
