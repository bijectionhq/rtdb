package xtdb.arrow

import xtdb.InternalApi
import xtdb.api.query.IKeyFn.KeyFn.SNAKE_CASE_STRING

/** A non-null scalar cell borrowed from an open argument relation. */
@InternalApi
class PositionedScalar private constructor(private val reader: Vector, private val index: Int) {
    fun readObject(): Any? = reader.getObject(index, SNAKE_CASE_STRING)

    fun tryWriteTo(relation: RelationWriter, name: String): Boolean {
        val type = reader.arrowType
        val target = when (val existing = relation.vectorForOrNull(name)) {
            null, is NullVector -> relation.vectorFor(name, type, false)
            is DenseUnionVector -> existing.vectorFor(type, false)
            else -> existing.takeIf { it.arrowType == type } ?: return false
        }
        if (reader.hasCanonicalTemporalLayout()) {
            val storage = if (target is DenseUnionVector.LegVector) target.inner else target
            if (!storage.hasCanonicalTemporalLayout()) return false
        }
        target.writeValue0(reader.valueReader().also { it.pos = index })
        return true
    }

    companion object {
        @JvmStatic
        fun read(reader: VectorReader, index: Int): Any? = read(reader, index, keepPosition = true)

        @JvmStatic
        fun checkRead(reader: VectorReader, index: Int) {
            read(reader, index, keepPosition = false)
        }

        private tailrec fun read(reader: VectorReader, index: Int, keepPosition: Boolean): Any? {
            val source = VectorReader.unwrapRenamed(reader)
            if (source is IndirectVector) return read(source.inner, source.sourceIndex(index), keepPosition)
            if (source !is MonoVector) return reader.getObject(index, SNAKE_CASE_STRING)

            if (source.isNull(index)) return null
            // Even unreferenced cells are read before the static-op visitor can decline expansion.
            when (source) {
                is BitVector -> source.getBoolean(index)
                is ByteVector -> source.getByte(index)
                is ShortVector -> source.getShort(index)
                is IntVector -> source.getInt(index)
                is DateDayVector -> source.getInt(index)
                is LongVector -> source.getLong(index)
                is FloatVector -> source.getFloat(index)
                is DoubleVector -> source.getDouble(index)
                is Utf8Vector -> {
                    if (!source.getBytes(index).isWellFormedUtf8())
                        return reader.getObject(index, SNAKE_CASE_STRING)
                }
                is VarBinaryVector -> source.getBytes(index)
                // static DML infers a BigDecimal's field type from its precision, so only this layout reads back as itself
                is DecimalVector -> {
                    if (source.precision != 32 || source.bitWidth != 128 || !source.acceptsValue(source, index))
                        return reader.getObject(index, SNAKE_CASE_STRING)
                }
                // static DML infers an interval's field type from its value, so only cells that read back as their own layout keep their position
                is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector, is IntervalMonthDayMicroVector -> {
                    val value = source.getObject(index, SNAKE_CASE_STRING)
                    if (value.toArrowType() != source.arrowType) return value
                }
                is UuidVector -> {
                    if (!source.hasCanonicalWidth) return reader.getObject(index, SNAKE_CASE_STRING)
                    source.getBytes(index)
                }
                else -> {
                    if (!source.hasCanonicalTemporalLayout()) return reader.getObject(index, SNAKE_CASE_STRING)
                    val ticks = source.getLong(index)
                    if (source is Time64Vector && !ticks.isNanoTimeOfDay()) return reader.getObject(index, SNAKE_CASE_STRING)
                }
            }
            return if (keepPosition) PositionedScalar(source, index) else null
        }
    }
}
