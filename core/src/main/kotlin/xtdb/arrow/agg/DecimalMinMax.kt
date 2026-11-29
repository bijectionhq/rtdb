package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.arrow.DecimalVector
import xtdb.arrow.FieldName
import xtdb.arrow.RelationReader
import xtdb.arrow.RowMask
import xtdb.arrow.VectorType
import java.math.BigDecimal
import java.math.RoundingMode
import java.nio.ByteOrder

private val LITTLE_ENDIAN = ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN

/**
 * Compares two signed coefficients of [byteWidth] bytes, stored in the layout `DecimalUtility` writes.
 */
private fun compareCoefficients(left: ArrowBufPointer, right: ArrowBufPointer, byteWidth: Int): Int {
    val leftBuf = left.buf!!
    val rightBuf = right.buf!!

    if (byteWidth == Int.SIZE_BYTES)
        return leftBuf.getInt(left.offset).compareTo(rightBuf.getInt(right.offset))

    val words = byteWidth / Long.SIZE_BYTES
    for (w in words - 1 downTo 0) {
        val physicalOffset = (if (LITTLE_ENDIAN) w else words - 1 - w).toLong() * Long.SIZE_BYTES
        val l = leftBuf.getLong(left.offset + physicalOffset)
        val r = rightBuf.getLong(right.offset + physicalOffset)
        // only the most significant word carries the sign
        if (l != r) return if (w == words - 1) l.compareTo(r) else l.toULong().compareTo(r.toULong())
    }

    return 0
}

/**
 * MIN/MAX over a column whose only non-null type is [decimalType]: the winner's coefficient is compared and copied in place.
 */
class DecimalMinMax(
    private val fromName: FieldName,
    override val colName: FieldName,
    private val decimalType: ArrowType.Decimal,
    private val hasZeroRow: Boolean,
    private val isMin: Boolean,
) : AggregateSpec.Factory {

    override val type: VectorType = VectorType.maybe(VectorType.scalar(decimalType))

    override fun build(al: BufferAllocator, args: RelationReader) = object : AggregateSpec {
        private val acc = DecimalVector(al, colName, true, decimalType)
        private val candidate = ArrowBufPointer()
        private val current = ArrowBufPointer()

        private fun beats(cmp: Int) = if (isMin) cmp < 0 else cmp > 0

        override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: RowMask) {
            val inVec = inRel.vectorForOrNull(fromName)
            // a reader of another type (a union, say) holds the same values, but not at a coefficient pointer
            val inPlace = inVec?.arrowType == decimalType

            repeat(inRel.rowCount) { idx ->
                val groupIdx = groupMapping.getInt(idx)

                if (groupIdx >= acc.valueCount) acc.setNull(groupIdx)

                if (inVec == null || !mask.isSet(idx) || inVec.isNull(idx)) return@repeat

                if (inPlace) {
                    inVec.getPointer(idx, candidate)
                    if (acc.isNull(groupIdx) || beats(compareCoefficients(candidate, acc.getPointer(groupIdx, current), acc.byteWidth)))
                        acc.setCoefficient(groupIdx, candidate)
                } else {
                    val v = (inVec.getObject(idx) as BigDecimal).setScale(acc.scale, RoundingMode.HALF_EVEN)
                    if (acc.isNull(groupIdx) || beats(v.compareTo(acc.getDecimal(groupIdx))))
                        acc.setBigDecimal(groupIdx, v)
                }
            }
        }

        override fun openFinishedVector(): DecimalVector {
            if (hasZeroRow && acc.valueCount == 0) acc.writeNull()
            return acc.openSlice(al)
        }

        override fun close() = acc.close()
    }
}
