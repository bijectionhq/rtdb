package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xtdb.InternalApi
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorType.Listy
import xtdb.arrow.extensions.IntervalMDMType
import xtdb.hash.perRowHashes
import xtdb.util.Hasher

class MapVector(private val listVector: ListVector, private val keysSorted: Boolean) : MonoVector() {

    override var name
        get() = listVector.name
        set(value) {
            listVector.name = value
        }

    override val arrowType = ArrowType.Map(keysSorted)
    override val monoType get() = Listy( ArrowType.Map(keysSorted), listVector.monoType.elType )

    override var nullable: Boolean
        get() = listVector.nullable
        set(value) {
            listVector.nullable = value
        }

    override val vectors get() = listVector.vectors

    override var valueCount: Int
        get() = listVector.valueCount
        set(value) {
            listVector.valueCount = value
        }

    override fun isNull(idx: Int) = listVector.isNull(idx)
    override fun writeUndefined() = listVector.writeUndefined()
    override fun writeNull() = listVector.writeNull()

    override fun getListCount(idx: Int) = listVector.getListCount(idx)
    override fun getListStartIndex(idx: Int) = listVector.getListStartIndex(idx)

    // this should technically be an unsorted hash, because maps are unordered
    // but Type Java does it this way, so for now we'll be consistent with them.
    // this is no longer true as we are doing our own hashing
    override fun hashCode0(idx: Int, hasher: Hasher) = listVector.hashCode(idx, hasher)

    override fun rowCopier0(src: VectorReader): RowCopier {
        require(src is MapVector)
        return listVector.rowCopier0(src.listVector)
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>): Any {
        val startIdx = listVector.getListStartIndex(idx)
        val entryCount = listVector.getListCount(idx)

        val elReader = listVector.listElements
        val keyReader = elReader.mapKeys
        val valueReader = elReader.mapValues

        return (0 until entryCount).associate { elIdx ->
            (startIdx + elIdx).let { entryIdx ->
                keyReader.getObject(entryIdx, keyFn) to valueReader.getObject(entryIdx, keyFn)
            }
        }
    }

    override fun writeObject0(value: Any) = when (value) {
        is Map<*, *> -> {
            val elWriter = listVector.listElements
            val keyWriter = elWriter.mapKeys
            val valueWriter = elWriter.mapValues

            value.forEach { k, v ->
                keyWriter.writeObject(k)
                valueWriter.writeObject(v)
                elWriter.endStruct()
            }

            listVector.endList()
        }

        else -> throw InvalidWriteObjectException(this, value)
    }

    internal fun tryCopyValue(src: MapVector, idx: Int): Boolean {
        if (src.arrowType != arrowType || src.childFields != childFields || (src.nullable && !nullable)) return false
        val entries = src.listElements as? StructVector ?: return false
        if (entries.nullable || entries.keyNames.size != 2) return false

        val keys = src.mapKeys
        val values = src.mapValues
        if (keys.nullable || keys.name != MAP_KEYS_NAME || values.name != MAP_VALUES_NAME) return false

        val keyType = keys.arrowType
        val valueType = values.arrowType
        when (keyType) {
            BOOL_TYPE, I8_TYPE, I16_TYPE, I32_TYPE, I64_TYPE, UTF8_TYPE -> Unit
            VAR_BINARY_TYPE -> if (keys !is VarBinaryVector) return false
            else -> return false
        }
        val checkedTarget = when {
            valueType is ArrowType.Decimal || valueType is ArrowType.Interval || valueType == IntervalMDMType -> mapValues
            else -> null
        }
        if (!valueType.hasScalarObjectIdentity() && valueType != UTF8_TYPE && checkedTarget == null) return false
        if (keys.type.encoding != Encoding.Plain || values.type.encoding != Encoding.Plain) return false

        val start = src.getListStartIndex(idx)
        val count = src.getListCount(idx)
        // Decoding allocates a fresh ByteArray for each binary key, including keys with identical bytes.
        val seen = if (count > 1 && keyType != VAR_BINARY_TYPE) HashSet<Any>() else null
        for (i in start until start + count) {
            when (keyType) {
                UTF8_TYPE -> {
                    val bytes = keys.getBytes(i)
                    if (!bytes.isWellFormedUtf8() || seen?.add(bytes) == false) return false
                }
                VAR_BINARY_TYPE -> keys.getBytes(i)
                BOOL_TYPE -> if (seen?.add(keys.getBoolean(i)) == false) return false
                else -> if (seen?.add(keys.getAsLong(i)) == false) return false
            }

            if (valueType == UTF8_TYPE && !values.isNull(i) && !values.getBytes(i).isWellFormedUtf8()) return false
            if (checkedTarget != null && checkedTarget.scalarObjectTarget(values, i) == null) return false
        }

        src.rowCopier(this).copyRow(idx)
        return true
    }

    override fun writeValue0(v: ValueReader) {
        if (!v.copyIdentityTo(this)) writeObject(v.readObject())
    }

    override val listElements get() = listVector.listElements
    override fun getListElements(arrowType: ArrowType, nullable: Boolean) = listVector.getListElements(arrowType, nullable)

    override fun endList() = listVector.endList()

    override val mapKeys get() = listElements.mapKeys
    override fun getMapKeys(arrowType: ArrowType, nullable: Boolean) = listElements.getMapKeys(arrowType, nullable)
    override val mapValues get() = listElements.mapValues
    override fun getMapValues(arrowType: ArrowType, nullable: Boolean) = listElements.getMapValues(arrowType, nullable)

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) =
        listVector.unloadPage(nodes, buffers)

    override fun unloadPage(target: Field, unloader: ConformingUnloader) =
        if (target.type == arrowType) listVector.unloadPageWithElements(target.children.single(), unloader)
        else unloader.copy(this, target)

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) = listVector.write(out, startIdx, len)

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>, sourceField: Field?) =
        listVector.loadPage(nodes, buffers, sourceField)

    override fun loadFromArrow(vec: ValueVector) = listVector.loadFromArrow(vec)

    override fun openSlice(al: BufferAllocator) = MapVector(listVector.openSlice(al), keysSorted)

    override fun clear() = listVector.clear()
    override fun close() = listVector.close()

    override fun hashTo(out: IntVector, hasher: Hasher, sel: IntArray?) = perRowHashes(this, out, sel, hasher)
}
