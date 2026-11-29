package xtdb.arrow

import clojure.lang.IExceptionInfo
import clojure.lang.IPersistentMap
import clojure.lang.PersistentArrayMap
import com.google.protobuf.UnsafeByteOperations
import org.apache.arrow.vector.types.DateUnit
import org.apache.arrow.vector.types.TimeUnit.MICROSECOND
import org.apache.arrow.vector.types.TimeUnit.MILLISECOND
import org.apache.arrow.vector.types.TimeUnit.SECOND
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.InternalApi
import xtdb.arrow.extensions.IntervalMDMType
import xtdb.arrow.extensions.UuidType
import xtdb.kw
import xtdb.time.hz
import java.nio.ByteBuffer
import java.time.LocalTime

internal data class InvalidWriteObjectException(
    val vec: VectorWriter, val obj: Any?
) : IllegalStateException("invalid writeObject"), IExceptionInfo {
    override fun getData(): IPersistentMap =
        PersistentArrayMap.create(mapOf("target".kw to vec::class.simpleName, "obj".kw to obj))
}

private val VectorReader.typeAsString get() =
    "${if (nullable) "?" else ""}$arrowType"

internal data class InvalidCopySourceException(
    val src: VectorReader, val dest: VectorWriter
) : IllegalStateException("illegal copy src vector: ${src.typeAsString} -> ${dest.typeAsString}")

interface VectorWriter : VectorReader, AutoCloseable {

    override val nullable: Boolean

    fun writeUndefined()
    fun writeNull()

    fun writeBoolean(v: Boolean): Unit = unsupported("writeBoolean")
    fun writeByte(v: Byte): Unit = unsupported("writeByte")
    fun writeShort(v: Short): Unit = unsupported("writeShort")
    fun writeInt(v: Int): Unit = unsupported("writeInt")
    fun writeLong(v: Long): Unit = unsupported("writeLong")
    fun writeFloat(v: Float): Unit = unsupported("writeFloat")
    fun writeDouble(v: Double): Unit = unsupported("writeDouble")
    fun writeBytes(v: ByteBuffer): Unit = unsupported("writeBytes")
    fun writeBytes(v: ByteArray) = writeBytes(ByteBuffer.wrap(v))
    fun writeLongLong(high: Long, low: Long): Unit = unsupported("writeLongLong")
    fun writeObject(obj: Any?)

    fun writeValue(v: ValueReader) = if (v.isNull) writeNull() else writeValue0(v)
    fun writeValue0(v: ValueReader)

    override fun vectorForOrNull(name: String): VectorWriter? = unsupported("vectorFor")

    override fun vectorFor(name: String): VectorWriter = vectorForOrNull(name) ?: error("missing vector: $name")
    override fun get(name: String) = vectorFor(name)

    /**
     * @return a vector with the given name, creating/promoting if necessary
     */
    fun vectorFor(name: String, arrowType: ArrowType, nullable: Boolean): VectorWriter = unsupported("vectorFor")

    fun endStruct(): Unit = unsupported("endStruct")

    override val listElements: VectorWriter get() = unsupported("listElements")
    fun getListElements(arrowType: ArrowType, nullable: Boolean): VectorWriter = unsupported("getListElements")
    fun endList(): Unit = unsupported("endList")

    override val mapKeys: VectorWriter get() = unsupported("mapKeys")
    fun getMapKeys(arrowType: ArrowType, nullable: Boolean): VectorWriter = unsupported("mapKeys")
    override val mapValues: VectorWriter get() = unsupported("mapValues")
    fun getMapValues(arrowType: ArrowType, nullable: Boolean): VectorWriter = unsupported("getMapValues")

    fun clear()

    fun writeAll(vals: Iterable<Any?>) = apply { vals.forEach { writeObject(it) } }

    fun append(r: VectorReader) = appendRange(r, 0, r.valueCount)

    fun appendRows(r: VectorReader, sel: IntArray) = r.rowCopier(this).copyRows(sel)

    fun appendRange(r: VectorReader, startIdx: Int, length: Int) =
        r.rowCopier(this).copyRange(startIdx, length)
}

internal fun ArrowType.hasScalarObjectIdentity() = when (this) {
    BOOL_TYPE, I8_TYPE, I16_TYPE, I32_TYPE, I64_TYPE, F32_TYPE, F64_TYPE, VAR_BINARY_TYPE -> true
    else -> false
}

/** @suppress */
@InternalApi
fun VectorWriter.acceptsScalarProjection(resultType: VectorType, canonicalUuid: Boolean): Boolean =
    this is Vector && arrowType == resultType.arrowType && when (this) {
        is DateDayVector, is DecimalVector,
        is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector, is IntervalMonthDayMicroVector ->
            resultType.encoding == Encoding.Plain
        is UuidVector -> resultType.encoding == Encoding.Plain && canonicalUuid && hasCanonicalWidth
        is TimestampLocalVector, is TimestampTzVector, is DurationVector ->
            resultType.encoding == Encoding.Plain && hasCanonicalTemporalLayout()
        else -> arrowType.hasScalarObjectIdentity()
    }

/** @suppress */
@InternalApi
fun VectorWriter.acceptsListProjection(resultType: VectorType): Boolean {
    if (this !is ListVector || !hasPrimitiveElements) return false
    val result = if (resultType is VectorType.Maybe) resultType.mono else resultType
    return monoType == result
}

internal fun ByteBuffer.isWellFormedUtf8() = UnsafeByteOperations.unsafeWrap(this).isValidUtf8

internal fun VectorReader.hasCanonicalTemporalLayout() = when (this) {
    is TimestampLocalVector -> unit == MICROSECOND
    is TimestampTzVector -> unit == MICROSECOND
    is DurationVector -> unit == MICROSECOND
    is Time64Vector -> arrowType == VectorType.TIME_NANO.arrowType
    else -> false
}

internal fun Long.isNanoTimeOfDay() = this in 0L..LocalTime.MAX.toNanoOfDay()

private fun Any?.isIntervalVector() = when (this) {
    is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector, is IntervalMonthDayMicroVector -> true
    else -> false
}

private tailrec fun unwrapCellSource(reader: VectorReader): VectorReader = when (val source = VectorReader.unwrapRenamed(reader)) {
    is IndirectVector -> unwrapCellSource(source.inner)
    else -> source
}

private tailrec fun cellSourceIndex(reader: VectorReader, idx: Int): Int = when (val source = VectorReader.unwrapRenamed(reader)) {
    is IndirectVector -> cellSourceIndex(source.inner, source.sourceIndex(idx))
    else -> idx
}

private fun VectorWriter.acceptsExactTemporalBinding(src: VectorReader, idx: Int): Boolean {
    if (arrowType != src.arrowType || this::class != unwrapCellSource(src)::class) return false
    return when (this) {
        is Time32Vector -> (unit == SECOND || unit == MILLISECOND) &&
            (src.isNull(idx) || src.getInt(idx).toLong() in 0L..<(SECONDS_PER_DAY * unit.hz))
        is Time64Vector -> arrowType.unit == MICROSECOND &&
            (src.isNull(idx) || src.getLong(idx) in 0L..<(SECONDS_PER_DAY * MICROSECOND.hz))
        is DateMilliVector -> src.isNull(idx) || src.getLong(idx) % MILLIS_PER_DAY == 0L
        else -> false
    }
}

internal fun VectorWriter.scalarObjectTarget(src: VectorReader, idx: Int): VectorWriter? {
    val sourceType = src.arrowType
    if (src.type.encoding != Encoding.Plain) return null
    if ((sourceType is ArrowType.Time && sourceType != VectorType.TIME_NANO.arrowType) ||
        (sourceType is ArrowType.Date && sourceType.unit == DateUnit.MILLISECOND)
    ) return takeIf { acceptsExactTemporalBinding(src, idx) }
    if (sourceType is ArrowType.Decimal) {
        val source = unwrapCellSource(src) as? DecimalVector ?: return null
        return takeIf {
            it is DecimalVector && it.arrowType == sourceType &&
                (src.isNull(idx) || it.acceptsValue(source, cellSourceIndex(src, idx)))
        }
    }
    if (sourceType is ArrowType.Interval || sourceType == IntervalMDMType) {
        if (!unwrapCellSource(src).isIntervalVector()) return null
        return takeIf { it.isIntervalVector() && it.arrowType == sourceType }
    }

    val hasIdentity = when (sourceType) {
        VectorType.DATE_DAY.arrowType -> unwrapCellSource(src) is DateDayVector
        UuidType -> (unwrapCellSource(src) as? UuidVector)?.hasCanonicalWidth == true
        UTF8_TYPE -> src.isNull(idx) || src.getBytes(idx).isWellFormedUtf8()
        is ArrowType.Timestamp, is ArrowType.Duration, is ArrowType.Time -> unwrapCellSource(src).let { source ->
            source.hasCanonicalTemporalLayout() &&
                (source !is Time64Vector || src.isNull(idx) || src.getLong(idx).isNanoTimeOfDay())
        }
        else -> sourceType.hasScalarObjectIdentity()
    }
    if (!hasIdentity) return null

    val target = (if (this is DenseUnionVector) vectorForOrNull(sourceType.toLeg()) else this) ?: return null
    if (target.arrowType != sourceType) return null
    val storage = if (target is DenseUnionVector.LegVector) target.inner else target
    when (sourceType) {
        UuidType -> if (storage !is UuidVector || !storage.hasCanonicalWidth) return null
        is ArrowType.Timestamp, is ArrowType.Duration, is ArrowType.Time ->
            if (!storage.hasCanonicalTemporalLayout()) return null
    }
    return target
}

internal fun VectorWriter.tableCellObjectTarget(src: VectorReader, idx: Int): VectorWriter? {
    if (src.arrowType == STRUCT) {
        val source = unwrapCellSource(src) as? StructVector ?: return null
        return takeIf { it is StructVector && source.canCopyObjectValueTo(it, cellSourceIndex(src, idx)) }
    }
    if (src.arrowType != LIST) return scalarObjectTarget(src, idx)
    if (unwrapCellSource(src) !is ListVector) return null

    val target = (if (this is DenseUnionVector) vectorForOrNull(LIST.toLeg()) else this) ?: return null
    val storage = if (target is DenseUnionVector.LegVector) target.inner else target
    return if (storage is ListVector && storage.acceptsPrimitiveCell(src, idx)) target else null
}

internal fun VectorWriter.copyNonNullCell(src: VectorReader, idx: Int) {
    if (src.arrowType != LIST && src.nullable && !nullable) writeValue(src.valueReader().also { it.pos = idx })
    else src.rowCopier(this).copyRow(idx)
}

fun VectorWriter.writeScalarCell(src: VectorReader, idx: Int) {
    val target = scalarObjectTarget(src, idx)
    if (target == null) writeObject(src.getObject(idx))
    else if (src.isNull(idx)) writeObject(null)
    else target.copyNonNullCell(src, idx)
}

/** @suppress */
@InternalApi
fun VectorWriter.writeTableCell(src: VectorReader, idx: Int) {
    val target = tableCellObjectTarget(src, idx)
    if (target == null) writeObject(src.getObject(idx))
    else if (src.isNull(idx)) writeObject(null)
    else target.copyNonNullCell(src, idx)
}
