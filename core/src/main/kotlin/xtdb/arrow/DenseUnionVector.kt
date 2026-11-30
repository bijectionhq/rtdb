package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xtdb.InternalApi
import xtdb.TaggedValue
import xtdb.api.error.Incorrect
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorType.Companion.fromLegs
import xtdb.arrow.agg.VectorSummer
import xtdb.arrow.metadata.MetadataFlavour
import xtdb.arrow.metadata.MetadataFlavour.Companion.translatingRows
import xtdb.api.error.Unsupported
import xtdb.hash.perRowHashes
import xtdb.kw
import xtdb.util.Hasher
import xtdb.util.safeMap
import xtdb.util.safelyOpening
import java.nio.ByteBuffer
import java.util.BitSet
import org.apache.arrow.vector.complex.DenseUnionVector as ArrowDenseUnionVector

class DenseUnionVector private constructor(
    private val allocator: BufferAllocator,
    override var name: String, legVectors: List<Vector> = emptyList(),
    internal val typeBuffer: ExtensibleBuffer = ExtensibleBuffer(allocator),
    internal val offsetBuffer: ExtensibleBuffer = ExtensibleBuffer(allocator),
    override var valueCount: Int = 0
) : Vector() {

    @JvmOverloads
    constructor(
        al: BufferAllocator, name: String, legVectors: List<Vector> = emptyList(), valueCount: Int = 0
    ) : this(
        al, name, legVectors,
        ExtensibleBuffer(al), ExtensibleBuffer(al),
        valueCount
    )

    override var nullable: Boolean
        get() = false
        set(_) {
            error("can't set DUV nullable")
        }

    override val arrowType = UNION_TYPE
    override val type get() = fromLegs(vectors.map { it.type })

    private val legVectors = legVectors.toMutableList()

    override val vectors: Iterable<Vector> get() = legVectors

    internal class LegReader(
        override val valueCount: Int,
        private val typeBuffer: ExtensibleBuffer, private val offsetBuffer: ExtensibleBuffer,
        private val closeBuffers: Boolean,
        val typeId: Byte, val inner: VectorReader, val nested: Boolean = false
    ) : VectorReader {
        override val name get() = inner.name
        override val nullable get() = inner.nullable
        override val arrowType: ArrowType get() = inner.arrowType
        override val field get() = inner.field
        override val childFields get() = inner.childFields
        override val type: VectorType get() = inner.type

        private fun unionTypeId(idx: Int) = typeBuffer.getByte(idx)
        fun getOffset(idx: Int) = offsetBuffer.getInt(idx)

        override fun isNull(idx: Int) = unionTypeId(idx) != typeId || inner.isNull(getOffset(idx))
        override fun getBoolean(idx: Int) = inner.getBoolean(getOffset(idx))
        override fun getByte(idx: Int) = inner.getByte(getOffset(idx))
        override fun getShort(idx: Int) = inner.getShort(getOffset(idx))
        override fun getInt(idx: Int) = inner.getInt(getOffset(idx))
        override fun getLong(idx: Int) = inner.getLong(getOffset(idx))
        override fun getFloat(idx: Int) = inner.getFloat(getOffset(idx))
        override fun getDouble(idx: Int) = inner.getDouble(getOffset(idx))
        override fun getAsLong(idx: Int) = inner.getAsLong(getOffset(idx))
        override fun getAsDouble(idx: Int) = inner.getAsDouble(getOffset(idx))
        override fun getBytes(idx: Int): ByteBuffer = inner.getBytes(getOffset(idx))
        override fun getObject(idx: Int, keyFn: IKeyFn<*>) = inner.getObject(getOffset(idx), keyFn)

        override fun hashCode(idx: Int, hasher: Hasher) = inner.hashCode(getOffset(idx), hasher)

        override val listElements get() = inner.listElements

        override fun getListCount(idx: Int) = inner.getListCount(getOffset(idx))
        override fun getListStartIndex(idx: Int) = inner.getListStartIndex(getOffset(idx))

        override val keyNames: Set<String>? get() = inner.keyNames
        override val legNames get() = inner.legNames

        override val mapKeys get() = inner.mapKeys
        override val mapValues get() = inner.mapValues

        override fun getLeg(idx: Int) = inner.getLeg(getOffset(idx))

        override fun rowCopier(dest: VectorWriter): RowCopier {
            val innerCopier = inner.rowCopier(dest)
            return RowCopier { srcIdx -> innerCopier.copyRow(getOffset(srcIdx)) }
        }

        override fun valueReader(): RowValueReader {
            val inner = inner.valueReader()
            val offLegReader = ValueReader.ForVector(this)

            return object : RowValueReader {
                lateinit var rdr: ValueReader

                private val rowCount = valueCount
                override fun hasNext() = pos + 1 < rowCount

                override var pos: Int = -1
                    set(value) {
                        field = value
                        rdr =
                            if (unionTypeId(value) == typeId) inner.also { it.pos = getOffset(value) }
                            else offLegReader.also { it.pos = value }
                    }

                override val leg get() = rdr.leg
                override val isNull get() = rdr.isNull
                override fun readBoolean() = rdr.readBoolean()
                override fun readByte() = rdr.readByte()
                override fun readShort() = rdr.readShort()
                override fun readInt() = rdr.readInt()
                override fun readLong() = rdr.readLong()
                override fun readFloat() = rdr.readFloat()
                override fun readDouble() = rdr.readDouble()
                override fun readAsLong() = rdr.readAsLong()
                override fun readAsDouble() = rdr.readAsDouble()
                override fun readBytes() = rdr.readBytes()
                override fun readObject(keyFn: IKeyFn<*>) = rdr.readObject(keyFn)
                override fun readList() = rdr.readList()
                override fun readStruct() = rdr.readStruct()
                override fun readField(name: String) = rdr.readField(name)
                override fun copyIdentityTo(dest: VectorWriter) = rdr.copyIdentityTo(dest)
            }
        }

        override fun select(idxs: IntArray): VectorReader =
            inner.select(IntArray(idxs.size) { selIdx -> getOffset(idxs[selIdx]) })

        override fun select(startIdx: Int, len: Int): VectorReader =
            select(IntArray(len) { startIdx + it })

        override fun openSlice(al: BufferAllocator): VectorReader = safelyOpening {
            val typeSlice = open { typeBuffer.openSlice(al) }
            val offsetSlice = open { offsetBuffer.openSlice(al) }
            val innerSlice = open { inner.openSlice(al) }
            LegReader(valueCount, typeSlice, offsetSlice, true, typeId, innerSlice, nested)
        }

        override val metadataFlavours get() = inner.metadataFlavours

        override fun close() {
            if (closeBuffers) {
                typeBuffer.close()
                offsetBuffer.close()
                inner.close()
            }
        }

        override val asList get() = inner.asList
    }

    internal inner class LegVector(
        internal val typeId: Byte, internal val inner: VectorWriter, private val nested: Boolean = false,
        private val reader: LegReader = LegReader(valueCount, typeBuffer, offsetBuffer, false, typeId, inner, nested)
    ) : VectorReader by reader, VectorWriter {

        override val listElements get() = inner.listElements

        override fun vectorForOrNull(name: String) =
            inner.vectorForOrNull(name)?.let { LegVector(typeId, it, true) }

        override fun vectorFor(name: String) = vectorForOrNull(name) ?: error("missing vector: $name")
        override fun get(name: String) = vectorFor(name)

        override fun vectorFor(name: String, arrowType: ArrowType, nullable: Boolean) =
            LegVector(typeId, inner.vectorFor(name, arrowType, nullable), true)

        override val mapKeys get() = inner.mapKeys
        override val mapValues get() = inner.mapValues

        private fun writeValueThen(): VectorWriter {
            if (!nested) {
                typeBuffer.writeByte(typeId)
                offsetBuffer.writeInt(inner.valueCount)
                this@DenseUnionVector.valueCount++
            }

            return inner
        }

        override fun writeUndefined() = writeValueThen().writeUndefined()
        override fun writeNull() = writeValueThen().writeNull()

        override fun writeBoolean(v: Boolean) = writeValueThen().writeBoolean(v)
        override fun writeByte(v: Byte) = writeValueThen().writeByte(v)
        override fun writeShort(v: Short) = writeValueThen().writeShort(v)
        override fun writeInt(v: Int) = writeValueThen().writeInt(v)
        override fun writeLong(v: Long) = writeValueThen().writeLong(v)
        override fun writeFloat(v: Float) = writeValueThen().writeFloat(v)
        override fun writeDouble(v: Double) = writeValueThen().writeDouble(v)

        override fun writeBytes(v: ByteBuffer) = writeValueThen().writeBytes(v)
        override fun writeObject(obj: Any?) = writeValueThen().writeObject(obj)

        override fun writeValue0(v: ValueReader) = writeValueThen().writeValue0(v)

        override fun endStruct() = writeValueThen().endStruct()

        override fun getListElements(arrowType: ArrowType, nullable: Boolean) = inner.getListElements(arrowType, nullable)
        override fun endList() = writeValueThen().endList()

        override fun getMapKeys(arrowType: ArrowType, nullable: Boolean) = inner.getMapKeys(arrowType, nullable)
        override fun getMapValues(arrowType: ArrowType, nullable: Boolean) = inner.getMapValues(arrowType, nullable)

        override fun openSlice(al: BufferAllocator) = reader.openSlice(al)
        override fun valueReader() = reader.valueReader()

        fun rowCopierFrom(src: VectorReader): RowCopier {
            val innerCopier = src.rowCopier(inner)
            return RowCopier { srcIdx -> writeValueThen(); innerCopier.copyRow(srcIdx) }
        }

        override fun clear() = inner.clear()
        override fun close() = reader.close()
    }

    override fun getTypeId(idx: Int) = typeBuffer.getByte(idx)
    internal fun typeIds() = (0 until valueCount).map { typeBuffer.getByte(it) }

    private fun getOffset(idx: Int) = offsetBuffer.getInt(idx)
    internal fun offsets() = (0 until valueCount).map { offsetBuffer.getInt(it) }

    private fun leg(idx: Int) = getTypeId(idx).takeIf { it >= 0 }?.let { legVectors[it.toInt()] }

    override fun isNull(idx: Int) = leg(idx)?.isNull(getOffset(idx)) ?: true

    override fun getBoolean(idx: Int): Boolean = leg(idx)!!.getBoolean(getOffset(idx))
    override fun getByte(idx: Int): Byte = leg(idx)!!.getByte(getOffset(idx))
    override fun getShort(idx: Int): Short = leg(idx)!!.getShort(getOffset(idx))
    override fun getInt(idx: Int): Int = leg(idx)!!.getInt(getOffset(idx))
    override fun getLong(idx: Int): Long = leg(idx)!!.getLong(getOffset(idx))
    override fun getFloat(idx: Int): Float = leg(idx)!!.getFloat(getOffset(idx))
    override fun getDouble(idx: Int): Double = leg(idx)!!.getDouble(getOffset(idx))
    override fun getAsLong(idx: Int): Long = leg(idx)!!.getAsLong(getOffset(idx))
    override fun getAsDouble(idx: Int): Double = leg(idx)!!.getAsDouble(getOffset(idx))
    override fun getBytes(idx: Int): ByteBuffer = leg(idx)!!.getBytes(getOffset(idx))

    override fun writeUndefined() {
        typeBuffer.writeByte(-1)
        offsetBuffer.writeInt(0)
        valueCount++
    }

    override fun writeNull() {
        legWriter(NULL_TYPE, true).writeNull()
    }

    override fun getObject(idx: Int, keyFn: IKeyFn<*>): Any? {
        val leg = leg(idx) ?: error("no leg for index $idx")
        val legName = leg.name
        val value = leg.getObject(getOffset(idx), keyFn)

        return if (legName == leg.arrowType.toLeg()) value else TaggedValue(legName.kw, value)
    }

    override fun writeObject(obj: Any?) =
        legWriter(obj.toArrowType(), false).writeObject(obj)

    // DUV overrides the nullable one because DUVs themselves can't be null.
    override fun writeValue(v: ValueReader) {
        if (v is ValidityWordRows) {
            if (v.isNull) writeNull() else legWriter(v.arrowType, false).writeValue(v)
        } else {
            vectorFor(v.leg!!).writeValue(v)
        }
    }

    override fun writeValue0(v: ValueReader) = throw UnsupportedOperationException()

    override fun getLeg(idx: Int) = leg(idx)?.name

    override val legNames get() = legVectors.mapTo(mutableSetOf()) { it.name }

    override fun vectorForOrNull(name: String): VectorWriter? {
        for (i in legVectors.indices) {
            val leg = legVectors[i]
            if (leg.name == name) return LegVector(i.toByte(), leg)
        }

        return null
    }

    private fun legVectorFor(name: String, arrowType: ArrowType, nullable: Boolean): LegVector {
        for (i in legVectors.indices) {
            val leg = legVectors[i]
            if (leg.name == name) {
                if (leg.arrowType != arrowType) throw Unsupported("cannot promote DUV leg")
                if (nullable && !leg.nullable) leg.nullable = true

                return LegVector(i.toByte(), leg)
            }
        }

        val typeId = legVectors.size.toByte()
        val legVec = allocator.openVector(name, arrowType, nullable).also { legVectors.add(it) }
        return LegVector(typeId, legVec)
    }

    override fun vectorFor(name: String, arrowType: ArrowType, nullable: Boolean): VectorWriter = legVectorFor(name, arrowType, nullable)
    fun vectorFor(arrowType: ArrowType, nullable: Boolean) = vectorFor(arrowType.toLeg(), arrowType, nullable)

    private fun legWriter(arrowType: ArrowType, nullable: Boolean) = vectorFor(arrowType.toLeg(), arrowType, nullable)

    override fun valueReader(): RowValueReader {
        val legReaders = Array(legVectors.size) { legVectors[it].valueReader() }
        val legNames = Array(legVectors.size) { legVectors[it].name }
        val absentReader = ValueReader.ForVector(this)

        return object : RowValueReader {
            lateinit var legReader: ValueReader

            private val rowCount = valueCount
            override fun hasNext() = pos + 1 < rowCount
            override var leg: String? = null

            override var pos = -1
                set(value) {
                    field = value
                    val typeId = typeBuffer.getByte(value).toInt()
                    if (typeId < 0) {
                        leg = null
                        legReader = absentReader.also { it.pos = value }
                    } else {
                        leg = legNames[typeId]
                        legReader = legReaders[typeId].also { it.pos = getOffset(value) }
                    }
                }

            override val isNull: Boolean get() = legReader.isNull
            override fun readBoolean() = legReader.readBoolean()
            override fun readByte() = legReader.readByte()
            override fun readShort() = legReader.readShort()
            override fun readInt() = legReader.readInt()
            override fun readLong() = legReader.readLong()
            override fun readFloat() = legReader.readFloat()
            override fun readDouble() = legReader.readDouble()
            override fun readAsLong() = legReader.readAsLong()
            override fun readAsDouble() = legReader.readAsDouble()
            override fun readBytes() = legReader.readBytes()
            override fun readObject(keyFn: IKeyFn<*>) = legReader.readObject(keyFn)
            override fun readList() = legReader.readList()
            override fun readStruct() = legReader.readStruct()
            override fun readField(name: String) = legReader.readField(name)
            override fun copyIdentityTo(dest: VectorWriter) = legReader.copyIdentityTo(dest)
        }
    }

    override val metadataFlavours: Collection<MetadataFlavour>
        get() = legVectors.flatMapIndexed { typeId, leg ->
            leg.metadataFlavours.map { it.translatingRows({ mask -> legMask(typeId, mask) }, { sel -> legSel(typeId, sel) }) }
        }

    private fun legSel(typeId: Int, sel: IntArray): IntArray {
        val legRows = IntArray(sel.size)
        var n = 0
        for (idx in sel) if (getTypeId(idx).toInt() == typeId) legRows[n++] = getOffset(idx)
        return legRows.copyOf(n)
    }

    private fun legMask(typeId: Int, mask: RowMask): RowMask {
        val legRowCount = legVectors[typeId].valueCount
        if (mask.cardinality == mask.rowCount) return RowMask.all(legRowCount)

        val legRows = BitSet()
        repeat(valueCount) { idx ->
            if (mask.isSet(idx) && getTypeId(idx).toInt() == typeId) legRows.set(getOffset(idx))
        }

        // `toLongArray` drops trailing zero words, so pad back out to the one word per 64 leg rows that `ofWords` requires
        return RowMask.ofWords(legRows.toLongArray().copyOf((legRowCount + 63) ushr 6), legRowCount)
    }

    override fun hashCode(idx: Int, hasher: Hasher) = leg(idx)!!.hashCode(getOffset(idx), hasher)

    override fun rowCopier0(src: VectorReader): RowCopier =
        when {
            src is DenseUnionVector -> {
                class LegCopier(val src: VectorReader, val dest: LegVector) {
                    // TODO cut down on double rowCopiers here
                    val copier = this.src.rowCopier(this.dest)
                    val innerCopier = this.src.rowCopier(this.dest.inner)
                }

                object : RowCopier {
                    val pairs = src.legVectors.map { it to legVectorFor(it.name, it.arrowType, it.nullable) }
                    val destTypeIds = ByteArray(pairs.size) { pairs[it].second.typeId }
                    val copiers = pairs.map { (srcLeg, destLeg) -> LegCopier(srcLeg, destLeg) }

                    override fun copyRow(srcIdx: Int) {
                        val typeId = src.getTypeId(srcIdx).toInt()

                        if (typeId < 0) writeUndefined() else copiers[typeId].copier.copyRow(src.getOffset(srcIdx))
                    }

                    override fun copyRows(sel: IntArray) {
                        val destTypeBuffer = this@DenseUnionVector.typeBuffer
                        val destOffsetBuffer = this@DenseUnionVector.offsetBuffer

                        val legSelSizes = IntArray(copiers.size)
                        for (srcIdx in sel) {
                            val srcTypeId = src.getTypeId(srcIdx).toInt()
                            if (srcTypeId >= 0) legSelSizes[srcTypeId]++
                        }

                        val legSels = Array(copiers.size) { IntArray(legSelSizes[it]) }
                        val legSelIdxs = IntArray(copiers.size)
                        val destOffsets = IntArray(copiers.size) { copiers[it].dest.inner.valueCount }

                        for (srcIdx in sel) {
                            val srcTypeId = src.getTypeId(srcIdx).toInt()
                            if (srcTypeId < 0) {
                                destTypeBuffer.writeByte(-1)
                                destOffsetBuffer.writeInt(0)
                            } else {
                                val legSelIdx = legSelIdxs[srcTypeId]++
                                destTypeBuffer.writeByte(destTypeIds[srcTypeId])
                                destOffsetBuffer.writeInt(destOffsets[srcTypeId] + legSelIdx)
                                legSels[srcTypeId][legSelIdx] = src.getOffset(srcIdx)
                            }
                        }

                        copiers.forEachIndexed { srcTypeId, legCopier -> legCopier.innerCopier.copyRows(legSels[srcTypeId]) }

                        this@DenseUnionVector.valueCount += sel.size
                    }

                    override fun copyRange(startIdx: Int, len: Int) {
                        if (startIdx == 0 && len == src.valueCount) {
                            val srcTypeBuffer = src.typeBuffer
                            val destTypeBuffer = this@DenseUnionVector.typeBuffer
                            val srcOffsetBuffer = src.offsetBuffer
                            val destOffsetBuffer = this@DenseUnionVector.offsetBuffer
                            val destOffsets = IntArray(pairs.size) { pairs[it].second.inner.valueCount }

                            repeat(len) { srcIdx -> 
                                val srcTypeId = srcTypeBuffer.getByte(srcIdx).toInt()
                                if (srcTypeId < 0) {
                                    destTypeBuffer.writeByte(-1)
                                    destOffsetBuffer.writeInt(0)
                                } else {
                                    val destTypeId = destTypeIds[srcTypeId]
                                    destTypeBuffer.writeByte(destTypeId)
                                    destOffsetBuffer.writeInt(srcOffsetBuffer.getInt(srcIdx) + destOffsets[srcTypeId])
                                }
                            }

                            copiers.forEach {
                                it.innerCopier.copyRange(0, it.src.valueCount)
                            }

                            this@DenseUnionVector.valueCount += len
                        } else {
                            copyRows(IntArray(len) { startIdx + it })
                        }
                    }
                }}
            

            else -> src.rowCopier(legVectorFor(src.arrowType.toLeg(), src.arrowType, src.nullable))
        }

    override fun rowCopier(dest: VectorWriter) =
        when {
            dest is DenseUnionVector && field == dest.field -> super.rowCopier(dest)
            dest is LegVector && dest.inner is DenseUnionVector && field == dest.inner.field -> super.rowCopier(dest)

            legVectors.size == 1 -> LegVector(0, legVectors.first()).rowCopier(dest)

            legVectors.size == 2 && legVectors.filter { it.arrowType == NULL_TYPE }.size == 1 -> {
                val copier = legVectors
                    .mapIndexed { i, v -> Pair(i, v) }
                    .first { it.second.arrowType != NULL_TYPE }
                    .let { (i, v) -> LegVector(i.toByte(), v).rowCopier(dest) }

                RowCopier { srcIdx ->
                    if (isNull(srcIdx)) dest.writeNull() else copier.copyRow(srcIdx)
                }
            }

            else -> super.rowCopier(dest)
        }

    override fun sumInto(outVec: Vector) = object : VectorSummer {
        val legSummers = legVectors.map { it.sumInto(outVec) }

        override fun sumRow(idx: Int, groupIdx: Int) {
            val leg = getTypeId(idx).toInt()
            if (leg >= 0) legSummers[leg].sumRow(getOffset(idx), groupIdx)
        }
    }

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        nodes.add(ArrowFieldNode(valueCount.toLong(), -1))
        typeBuffer.unloadBuffer(buffers)
        offsetBuffer.unloadBuffer(buffers)

        legVectors.forEach { it.unloadPage(nodes, buffers) }
    }

    override fun unloadPage(target: Field, unloader: ConformingUnloader) {
        if (target.type !is ArrowType.Union) return unloader.copy(this, target)

        val targetLegIdxs = legVectors.map { leg ->
            target.children.indexOfFirst { it.name == leg.name }.also { if (it < 0) unloader.notInTarget(leg, target) }
        }

        unloader.nodes.add(ArrowFieldNode(valueCount.toLong(), -1))

        val nullTargetIdx = target.children.indexOfFirst { it.type == NULL_TYPE && it.isNullable }
        if (nullTargetIdx >= 0) {
            val compactOffsets = legVectors.mapIndexed { idx, leg ->
                val targetLeg = target.children[targetLegIdxs[idx]]
                if (leg.arrowType == NULL_TYPE || targetLeg.type != leg.arrowType || !leg.nullable || targetLeg.isNullable ||
                    (0 until leg.valueCount).none(leg::isNull)
                ) null
                else {
                    var nextOffset = 0
                    IntArray(leg.valueCount) { if (leg.isNull(it)) -1 else nextOffset++ }
                }
            }
            if (compactOffsets.any { it != null }) {
                unloadWithNullsRemapped(target, unloader, targetLegIdxs, nullTargetIdx, compactOffsets)
                return
            }
        }

        if (targetLegIdxs == targetLegIdxs.indices.toList()) typeBuffer.unloadBuffer(unloader.buffers)
        else unloader.unloadTypeIds(valueCount) { idx ->
            // a negative type-id is an undefined row, which has no leg
            typeBuffer.getByte(idx).let { if (it < 0) it else targetLegIdxs[it.toInt()].toByte() }
        }

        offsetBuffer.unloadBuffer(unloader.buffers)

        for ((idx, leg) in target.children.withIndex()) {
            val legIdx = targetLegIdxs.indexOf(idx)
            if (legIdx >= 0) unloader.unload(legVectors[legIdx], leg) else unloader.empty(leg)
        }
    }

    private fun unloadWithNullsRemapped(
        target: Field, unloader: ConformingUnloader, targetLegIdxs: List<Int>, nullTargetIdx: Int,
        compactOffsets: List<IntArray?>,
    ) {
        val nullSourceIdx = targetLegIdxs.indexOf(nullTargetIdx)
        if (nullSourceIdx >= 0 && legVectors[nullSourceIdx].arrowType != NULL_TYPE)
            unloader.notInTarget(legVectors[nullSourceIdx], target)

        var nullCount = 0
        unloader.unloadUnionBuffers { tags, offsets ->
            repeat(valueCount) { row ->
                val sourceLegIdx = getTypeId(row).toInt()
                val sourceOffset = getOffset(row)
                if (sourceLegIdx < 0) {
                    tags.writeByte(sourceLegIdx.toByte())
                    offsets.writeInt(sourceOffset)
                } else {
                    val offset = compactOffsets[sourceLegIdx]?.get(sourceOffset) ?: sourceOffset
                    val targetLegIdx = if (offset < 0) nullTargetIdx else targetLegIdxs[sourceLegIdx]
                    tags.writeByte(targetLegIdx.toByte())
                    offsets.writeInt(if (targetLegIdx == nullTargetIdx) nullCount++ else offset)
                }
            }
        }

        for ((idx, targetLeg) in target.children.withIndex()) {
            val sourceLegIdx = targetLegIdxs.indexOf(idx)
            when {
                idx == nullTargetIdx -> unloader.nulls(targetLeg, nullCount)
                sourceLegIdx < 0 -> unloader.empty(targetLeg)
                else -> {
                    val sourceLeg = legVectors[sourceLegIdx]
                    val offsets = compactOffsets[sourceLegIdx]
                    if (offsets == null) unloader.unload(sourceLeg, targetLeg)
                    else {
                        val selectedRows = IntArray(offsets.count { it >= 0 })
                        offsets.forEachIndexed { old, new -> if (new >= 0) selectedRows[new] = old }
                        unloader.unloadSelected(sourceLeg, targetLeg, selectedRows)
                    }
                }
            }
        }
    }

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) {
        if (len == 0) {
            out.writeNode(0, -1)
            out.writeEmptyBuffer()
            out.writeEmptyBuffer()
            legVectors.forEach { it.write(out, 0, 0) }
            return
        }

        if (startIdx == 0 && len == valueCount) {
            out.writeNode(len, -1)
            typeBuffer.writePage(out, 0, len.toLong())
            offsetBuffer.writePage(out)
            legVectors.forEach { it.write(out) }
            return
        }

        val legStarts = IntArray(legVectors.size) { -1 }
        val legLens = IntArray(legVectors.size)
        val gappedLegs = BooleanArray(legVectors.size)

        for (idx in startIdx until startIdx + len) {
            val typeId = getTypeId(idx).toInt()
            if (typeId < 0) continue

            val offset = getOffset(idx)
            if (legStarts[typeId] < 0) legStarts[typeId] = offset

            if (offset != legStarts[typeId] + legLens[typeId]) gappedLegs[typeId] = true

            legLens[typeId]++
        }

        val offsetBytes = len.toLong() * Int.SIZE_BYTES
        val selections = if (gappedLegs.any { it }) {
            Array(legVectors.size) { typeId -> if (gappedLegs[typeId]) IntArray(legLens[typeId]) else null }
        } else null
        out.writeNode(len, -1)
        typeBuffer.writePage(out, startIdx.toLong(), len.toLong())

        if (startIdx == 0 && selections == null && legStarts.all { it <= 0 })
            offsetBuffer.writePage(out, 0, offsetBytes)
        else
            out.writeBuffer(offsetBytes) { dst ->
                val nextLegOffset = IntArray(legVectors.size)
                for (i in 0 until len) {
                    val row = startIdx + i
                    val typeId = getTypeId(row).toInt()
                    val offset = if (typeId < 0) 0 else nextLegOffset[typeId]++
                    if (typeId >= 0) selections?.get(typeId)?.set(offset, getOffset(row))
                    dst.setIntLE(i * Int.SIZE_BYTES, offset)
                }
            }

        legVectors.forEachIndexed { typeId, leg ->
            val selection = selections?.get(typeId)
            if (selection == null) {
                leg.write(out, legStarts[typeId].coerceAtLeast(0), legLens[typeId])
            } else {
                allocator.openVector(leg.field).use { compact ->
                    compact.rowCopier0(leg).copyRows(selection)
                    compact.write(out)
                }
            }
        }
    }

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>, sourceField: Field?) {
        val node = nodes.removeFirstOrNull() ?: throw IllegalStateException("missing node")

        val types = buffers.removeFirstOrNull() ?: throw IllegalStateException("missing type buffer")
        val sourceIds = (sourceField?.type as? ArrowType.Union)?.typeIds
        if (sourceIds == null || sourceIds.isEmpty()) typeBuffer.loadBuffer(types, node.length.toLong())
        else loadTypeIds(types, node.length, sourceIds) { it }
        offsetBuffer.loadBuffer(buffers.removeFirstOrNull() ?: throw IllegalStateException("missing offset buffer"))
        legVectors.forEachIndexed { idx, leg -> leg.loadPage(nodes, buffers, sourceField?.children?.get(idx)) }

        valueCount = node.length
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is ArrowDenseUnionVector)
        val vc = vec.valueCount

        loadArrowTypeIds(vec)
        offsetBuffer.loadBuffer(vec.offsetBuffer, vc.toLong() * Int.SIZE_BYTES)

        legVectors.forEach { it.loadFromArrow(vec.getChild(it.name)) }

        valueCount = vc
    }

    private fun loadArrowTypeIds(vec: ArrowDenseUnionVector) {
        val field = vec.field
        val sourceIds = (field.type as ArrowType.Union).typeIds?.takeUnless { it.isEmpty() }
            ?: IntArray(field.children.size) { it }
        loadTypeIds(vec.typeBuffer, vec.valueCount, sourceIds) { idx ->
            legVectors.indexOfFirst { it.name == field.children[idx].name }
        }
    }

    private inline fun loadTypeIds(buf: ArrowBuf, rowCount: Int, sourceIds: IntArray, ordinalAt: (Int) -> Int) {
        val alreadyOrdinal = sourceIds.size == legVectors.size && legVectors.indices.all { idx ->
            sourceIds[idx] == idx && ordinalAt(idx) == idx
        }
        if (alreadyOrdinal) {
            typeBuffer.loadBuffer(buf, rowCount.toLong())
            return
        }

        val ordinals = ByteArray(Byte.MAX_VALUE + 1) { -1 }
        for ((idx, id) in sourceIds.withIndex()) {
            if (id !in ordinals.indices || ordinals[id] >= 0)
                throw Incorrect("Invalid dense union type ID $id in '$name'", "xtdb/invalid-arrow-union-type-id")
            ordinals[id] = ordinalAt(idx).toByte()
        }

        allocator.buffer(rowCount.toLong()).use { remapped ->
            repeat(rowCount) { row ->
                val id = buf.getByte(row.toLong())
                val ordinal = if (id < 0) id else ordinals[id.toInt()]
                if (id >= 0 && ordinal < 0)
                    throw Incorrect("Unexpected dense union type ID $id in '$name'", "xtdb/invalid-arrow-union-type-id")

                remapped.writeByte(ordinal.toInt())
            }
            typeBuffer.loadBuffer(remapped)
        }
    }

    override fun openSlice(al: BufferAllocator) = safelyOpening {
        val legSlices = openAll { legVectors.safeMap { it.openSlice(al) } }
        val typeSlice = open { typeBuffer.openSlice(al) }
        val offsetSlice = open { offsetBuffer.openSlice(al) }
        DenseUnionVector(al, name, legSlices.toList(), typeSlice, offsetSlice, valueCount)
    }

    override fun maybePromote(al: BufferAllocator, targetType: ArrowType, targetNullable: Boolean) = apply {
        if (targetType != arrowType)
            legWriter(targetType, targetNullable)
    }

    override fun clear() {
        typeBuffer.clear()
        offsetBuffer.clear()
        legVectors.forEach { it.clear() }
        valueCount = 0
    }

    override fun close() {
        typeBuffer.close()
        offsetBuffer.close()
        legVectors.forEach { it.close() }
        valueCount = 0
    }

    override fun hashTo(out: IntVector, hasher: Hasher, sel: IntArray?) = perRowHashes(this, out, sel, hasher)
}
