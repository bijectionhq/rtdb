package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.TypeLayout
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import org.apache.arrow.vector.types.UnionMode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.api.error.Fault
import xtdb.arrow.Vector.Companion.openVector
import xtdb.util.closeAll

/**
 * Builds one record batch in the layout of a target schema from a page whose vectors may lack some of its struct fields
 * or union legs, hold them in another order, or hold a single type where the target has a union.
 *
 * Vectors are matched to the target by name and unload their own buffers wherever the shapes agree;
 * only what a page lacks, or can't be re-laid without rewriting values, is built here, and released once the batch holds it.
 */
internal class ConformingUnloader(private val al: BufferAllocator) : AutoCloseable {
    val nodes = mutableListOf<ArrowFieldNode>()
    val buffers = mutableListOf<ArrowBuf>()
    private val generated = mutableListOf<AutoCloseable>()

    private fun <C : AutoCloseable> generated(c: C) = c.also { generated += it }

    fun unload(vec: VectorReader, target: Field) =
        when {
            vec !is Vector -> copy(vec, target)
            target.type is ArrowType.Union && vec !is DenseUnionVector -> wrapInUnion(vec, target)
            else -> vec.unloadPage(target, this)
        }

    fun copy(src: VectorReader, target: Field) {
        if (src.arrowType is ArrowType.Union && (target.type as? ArrowType.Union)?.mode == UnionMode.Dense &&
            target.children.any { it.type == NULL_TYPE && it.isNullable } &&
            src.childFields.any { child ->
                child.isNullable && child.type != NULL_TYPE &&
                    target.children.any { it.name == child.name && it.type == child.type && !it.isNullable }
            }
        ) {
            val sourceLayout = generated(al.openVector(src.field))
            sourceLayout.append(src)
            sourceLayout.unloadPage(target, this)
            return
        }

        val out = generated(al.openVector(target))
        if (out is DenseUnionVector && src.nullable && src.arrowType !is ArrowType.Union)
            appendNullableToUnion(src, out, target)
        else out.append(src)
        out.unloadPage(nodes, buffers)
    }

    fun unloadSelected(vec: Vector, target: Field, selection: IntArray) {
        val selected = generated(al.openVector(vec.field))
        selected.appendRows(vec, selection)
        selected.unloadPage(target, this)
    }

    private fun appendNullableToUnion(src: VectorReader, out: DenseUnionVector, target: Field) {
        val typedLegName = src.arrowType.toLeg()
        val nullLeg = target.children.firstOrNull { it.type == NULL_TYPE && it.isNullable }
        val requiredTypedLeg = target.children.any { it.name == typedLegName && it.type == src.arrowType && !it.isNullable }
        if (nullLeg == null || !requiredTypedLeg) {
            out.append(src)
            return
        }

        val copyValue = src.rowCopier(out[typedLegName])
        val nulls = out[nullLeg.name]
        repeat(src.valueCount) { row ->
            if (src.isNull(row)) nulls.writeNull() else copyValue.copyRow(row)
        }
    }

    fun nulls(target: Field, valueCount: Int) {
        val isUnion = target.type is ArrowType.Union
        val nullLeg = if (isUnion)
            target.children.firstOrNull { it.type == NULL_TYPE && it.isNullable }
                ?: target.children.firstOrNull { it.type == NULL_TYPE && it.name == NULL_TYPE.toLeg() }
                ?: target.children.firstOrNull { it.type == NULL_TYPE }
        else null
        val canBeNull = if (isUnion) nullLeg != null else target.isNullable || target.type == NULL_TYPE

        if (!canBeNull) throw Fault(
            "a page has no '${target.name}', and its declared type ${target.type} can't hold the nulls that stand in for it",
            "xtdb/page-missing-non-nullable"
        )

        val out = generated(al.openVector(target))
        val nullWriter = if (nullLeg != null) (out as DenseUnionVector)[nullLeg.name] else out
        repeat(valueCount) { nullWriter.writeNull() }
        out.unloadPage(nodes, buffers)
    }

    /**
     * Fills a field no reader can reach, because its parent has no valid row:
     * a required field gets placeholder values rather than the nulls its type can't hold.
     */
    fun unobserved(target: Field, valueCount: Int) {
        if (target.isNullable || target.type == NULL_TYPE || holdsUnion(target))
            return nulls(target, valueCount)

        val out = generated(al.openVector(target))
        repeat(valueCount) { out.writeUndefined() }
        out.unloadPage(nodes, buffers)
    }

    // a placeholder union row would carry no declared type id
    private fun holdsUnion(field: Field): Boolean = field.type is ArrowType.Union || field.children.any(::holdsUnion)

    fun empty(target: Field) = generated(al.openVector(target)).unloadPage(nodes, buffers)

    fun notInTarget(vec: VectorReader, target: Any): Nothing =
        throw Fault("a page's '${vec.name}' (${vec.arrowType}) isn't in its declared type $target", "xtdb/page-outside-declared-type")

    private fun unloadBuffer(len: Int, write: ExtensibleBuffer.(Int) -> Unit) =
        generated(ExtensibleBuffer(al)).apply { repeat(len) { write(it) } }.unloadBuffer(buffers)

    fun unloadTypeIds(len: Int, typeId: (Int) -> Byte) = unloadBuffer(len) { writeByte(typeId(it)) }

    fun unloadUnionBuffers(write: (ExtensibleBuffer, ExtensibleBuffer) -> Unit) {
        val typeIds = generated(ExtensibleBuffer(al))
        val offsets = generated(ExtensibleBuffer(al))
        write(typeIds, offsets)
        typeIds.unloadBuffer(buffers)
        offsets.unloadBuffer(buffers)
    }

    private fun wrapInUnion(vec: Vector, target: Field) {
        val legIdx = target.children.indexOfFirst { it.name == vec.arrowType.toLeg() }

        if (legIdx < 0 || (vec.nullable && (0 until vec.valueCount).any(vec::isNull))) return copy(vec, target)

        nodes.add(ArrowFieldNode(vec.valueCount.toLong(), -1))
        unloadTypeIds(vec.valueCount) { legIdx.toByte() }
        unloadBuffer(vec.valueCount) { writeInt(it) }

        for ((idx, leg) in target.children.withIndex())
            if (idx == legIdx) unload(vec, leg) else empty(leg)
    }

    private fun Field.nonOrdinalUnionIds() = (type as? ArrowType.Union)?.typeIds
        ?.takeIf { ids -> ids.indices.any { ids[it] != it } }

    private fun hasNonOrdinalUnionIds(field: Field): Boolean =
        field.nonOrdinalUnionIds() != null || field.children.any(::hasNonOrdinalUnionIds)

    private fun applyUnionIds(schema: Schema) {
        var nodeIdx = 0
        var bufferIdx = 0

        fun visit(field: Field) {
            val node = nodes[nodeIdx++]
            val type = field.type.let { (it as? ArrowType.ExtensionType)?.storageType() ?: it }
            val ids = field.nonOrdinalUnionIds()
            if (ids != null && node.length > 0) {
                val ordinals = buffers[bufferIdx]
                val tags = generated(al.buffer(node.length.toLong()))
                repeat(node.length) { row ->
                    val ordinal = ordinals.getByte(row.toLong()).toInt()
                    tags.writeByte(if (ordinal < 0) ordinal else ids[ordinal])
                }
                buffers[bufferIdx] = tags
            }

            bufferIdx += TypeLayout.getTypeBufferCount(type)
            field.children.forEach(::visit)
        }

        schema.fields.forEach(::visit)
    }

    fun openRecordBatch(rowCount: Int, schema: Schema): ArrowRecordBatch {
        if (schema.fields.any(::hasNonOrdinalUnionIds)) applyUnionIds(schema)
        return ArrowRecordBatch(rowCount, nodes, buffers)
    }

    override fun close() = generated.closeAll()
}
