package xtdb.arrow

import clojure.lang.Keyword
import clojure.lang.Symbol
import org.apache.arrow.compression.CommonsCompressionFactory
import org.apache.arrow.flatbuf.BodyCompressionMethod
import org.apache.arrow.flatbuf.MessageHeader
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorLoader
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.compression.CompressionUtil.CodecType
import org.apache.arrow.vector.ipc.ReadChannel
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import org.apache.arrow.vector.ipc.message.MessageChannelReader
import org.apache.arrow.vector.ipc.message.MessageResult
import org.apache.arrow.vector.ipc.message.MessageSerializer
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.api.ICursor
import xtdb.api.error.Incorrect
import xtdb.arrow.ArrowUnloader.Mode
import xtdb.arrow.ArrowUnloader.Mode.FILE
import xtdb.arrow.ArrowUnloader.Mode.STREAM
import xtdb.arrow.Vector.Companion.openVector
import xtdb.util.*
import java.io.EOFException
import java.io.IOException
import java.nio.channels.*
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.READ
import java.util.*
import java.util.function.Consumer

class Relation(
    private val al: BufferAllocator, val vecs: SequencedMap<FieldName, Vector>, override var rowCount: Int
) : RelationWriter {

    override val schema get() = Schema(vecs.sequencedValues().map { it.field })
    override val vectors get() = vecs.values

    constructor(al: BufferAllocator) : this(al, linkedMapOf<FieldName, Vector>(), 0)

    constructor(al: BufferAllocator, vectors: List<Vector>, rowCount: Int)
            : this(al, vectors.associateByTo(linkedMapOf()) { it.name }, rowCount)

    constructor(al: BufferAllocator, schema: Schema) : this(al, schema.fields)
    constructor(al: BufferAllocator, fields: List<Field>) : this(al, fields.safeMap { al.openVector(it) }, 0)
    constructor(al: BufferAllocator, vararg fields: Field) : this(al, fields.toList())
    constructor(al: BufferAllocator, vecTypes: VectorTypes)
            : this(al, vecTypes.entries.safeMap { (name, type) -> al.openVector(name, type) }, 0)

    override fun vectorForOrNull(name: FieldName) = vecs[name]
    override fun vectorFor(name: FieldName) = vectorForOrNull(name) ?: error("missing vector: $name")
    override operator fun get(name: FieldName) = vectorFor(name)

    override fun vectorFor(name: FieldName, arrowType: ArrowType, nullable: Boolean): Vector =
        vecs.compute(name) { _, v ->
            v?.maybePromote(al, arrowType, nullable)
                ?: al.openVector(name, arrowType, nullable)
                    .also { vec -> repeat(rowCount) { vec.writeNull() } }
        }!!

    override fun endRows(rows: Int) {
        rowCount += rows
        vectors.forEach { vec -> repeat(rowCount - vec.valueCount) { vec.writeNull() } }
    }

    fun loadFromArrow(root: VectorSchemaRoot) {
        vecs.forEach { (name, vec) -> vec.loadFromArrow(root.getVector(name)) }
        rowCount = root.rowCount
    }

    fun openArrowRecordBatch(): ArrowRecordBatch {
        val nodes = mutableListOf<ArrowFieldNode>()
        val buffers = mutableListOf<ArrowBuf>()
        for (v in vecs.values)
            v.unloadPage(nodes, buffers)

        return ArrowRecordBatch(rowCount, nodes, buffers)
    }

    fun openAsRoot(al: BufferAllocator): VectorSchemaRoot =
        VectorSchemaRoot.create(Schema(schema.fields.map { it.withUnionTypeIds() }), al)
            .also { vsr ->
                openArrowRecordBatch().use { recordBatch ->
                    VectorLoader(vsr).load(recordBatch)
                }
            }

    /**
     * Writes Arrow pages to a local channel.
     *
     * Deliberately not an [xtdb.ArrowWriter] — that's a handle on an object in a [xtdb.storage.BufferPool],
     * whose backing store may be remote and whose `end` therefore suspends. This one only ever touches a
     * local channel, and its callers (query spill, shuffle, compaction output) are not coroutine-native.
     */
    inner class RelationUnloader(private val arrowUnloader: ArrowUnloader) : AutoCloseable {

        fun writePage() {
            try {
                openArrowRecordBatch().use { arrowUnloader.writeBatch(it) }
            } catch (_: ClosedByInterruptException) {
                throw InterruptedException()
            }
        }

        fun end() = arrowUnloader.end()

        override fun close() = arrowUnloader.close()
    }

    @JvmOverloads
    fun startUnload(ch: WritableByteChannel, mode: Mode = FILE) =
        RelationUnloader(ArrowUnloader.open(ch, schema, mode))

    fun startUnload(path: Path, mode: Mode = FILE) =
        path.openWritableChannel().closeOnCatch { ch -> startUnload(ch, mode) }

    val asArrowStream: ByteArray
        get() {
            val ch = ByteArrayChannel()
            startUnload(ch, STREAM).use { unl ->
                unl.writePage()
                unl.end()
            }

            return ch.toByteArray()
        }

    val asArrowFile: ByteArray
        get() {
            val ch = ByteArrayChannel()
            startUnload(ch, FILE).use { unl ->
                unl.writePage()
                unl.end()
            }

            return ch.toByteArray()
        }

    fun load(recordBatch: ArrowRecordBatch) = load(recordBatch, null)

    private fun load(recordBatch: ArrowRecordBatch, sourceSchema: Schema?) {
        val compression = recordBatch.bodyCompression
        if (compression.codec == CodecType.NO_COMPRESSION.type) {
            load(recordBatch, sourceSchema, recordBatch.buffers)
            return
        }

        if (compression.method != BodyCompressionMethod.BUFFER) throw Incorrect(
            "Unsupported Arrow IPC body compression method ${compression.method}",
            errorCode = "xtdb/unsupported-arrow-compression-method"
        )

        val codecType = CodecType.fromCompressionType(compression.codec)
        if (codecType == CodecType.NO_COMPRESSION) throw Incorrect(
            "Unsupported Arrow IPC body compression codec ${compression.codec}",
            errorCode = "xtdb/unsupported-arrow-compression-codec"
        )

        val codec = CommonsCompressionFactory.INSTANCE.createCodec(codecType)
        recordBatch.buffers.safeMap { buf ->
            if (buf.writerIndex() == 0L) al.empty
            else {
                // The codec consumes one reference on success.
                buf.referenceManager.retain()
                buf.closeOnCatch { codec.decompress(al, it) }
            }
        }.useAll { load(recordBatch, sourceSchema, it) }
    }

    private fun load(recordBatch: ArrowRecordBatch, sourceSchema: Schema?, pageBuffers: List<ArrowBuf>) {
        val nodes = recordBatch.nodes.toMutableList()
        val buffers = pageBuffers.toMutableList()
        vecs.values.forEachIndexed { idx, vec -> vec.loadPage(nodes, buffers, sourceSchema?.fields?.get(idx)) }
        require(nodes.isEmpty()) { "Unconsumed nodes: $nodes" }
        require(buffers.isEmpty()) { "Unconsumed buffers: $buffers" }

        rowCount = recordBatch.length
    }

    interface ILoader : AutoCloseable {
        val schema: Schema
        fun loadNextPage(rel: Relation): Boolean
    }

    class StreamLoader(private val al: BufferAllocator, ch: ReadableByteChannel) : ILoader {

        private val reader = MessageChannelReader(ReadChannel(ch), al)

        private fun readNext(): MessageResult? {
            val position = reader.bytesRead()
            val prefixSize = Int.SIZE_BYTES.toLong()
            return try {
                reader.readNext().also { message ->
                    if (message == null && reader.bytesRead() - position in 1L until prefixSize) {
                        throw EOFException("Unexpected end of input reading Arrow IPC message prefix")
                    }
                }
            } catch (e: IllegalArgumentException) {
                if (reader.bytesRead() - position !in prefixSize..(2 * prefixSize)) throw e
                throw IOException("Invalid or incomplete Arrow IPC message length", e)
            } catch (_: ClosedByInterruptException) {
                throw InterruptedException()
            }
        }

        override val schema: Schema = reader.closeOnCatch {
            val schemaMessage = readNext() ?: error("empty stream")
            schemaMessage.bodyBuffer.use {
                check(schemaMessage.message.headerType() == MessageHeader.Schema) { "expected schema message" }
                MessageSerializer.deserializeSchema(schemaMessage.message)
            }
        }

        override fun loadNextPage(rel: Relation): Boolean {
            val msg = readNext() ?: return false

            val batch = (msg.bodyBuffer ?: al.empty).closeOnCatch { body ->
                val headerType = msg.message.headerType()
                check(headerType == MessageHeader.RecordBatch) { "unexpected Type message type: $headerType" }
                MessageSerializer.deserializeRecordBatch(msg.message, body)
            }
            batch.use { rel.load(it, schema) }

            return true
        }

        override fun close() = reader.close()
    }

    class Loader(private val arrowFileLoader: ArrowFileLoader) : ILoader {

        override val schema: Schema get() = arrowFileLoader.schema
        val pageCount get() = arrowFileLoader.pageCount

        private var lastPageIndex = -1

        fun loadPage(idx: Int, al: BufferAllocator) = Relation(al, schema).closeOnCatch { loadPage(idx, it); it }

        fun loadPage(idx: Int, rel: Relation) {
            arrowFileLoader.openPage(idx).use { rel.load(it, schema) }
            lastPageIndex = idx
        }

        override fun loadNextPage(rel: Relation): Boolean {
            val nextPageIndex = lastPageIndex + 1
            if (nextPageIndex >= pageCount) return false

            loadPage(nextPageIndex, rel)
            return true
        }

        inner class Cursor(private val rel: Relation, private val closeRel: Boolean) : ICursor {
            private var lastPageIndex = -1

            override val cursorType: String get() = "loader"
            override val childCursors: List<ICursor> get() = emptyList()

            override fun tryAdvance(c: Consumer<in RelationReader>): Boolean {
                val nextPageIndex = lastPageIndex + 1
                if (nextPageIndex >= pageCount) return false

                loadPage(nextPageIndex, rel)
                lastPageIndex = nextPageIndex
                c.accept(rel)
                return true
            }

            override fun close() {
                if (closeRel) rel.close()
            }

        }

        fun openCursor(al: BufferAllocator): ICursor = Cursor(Relation(al, schema), true)
        fun openCursor(al: BufferAllocator, rel: Relation): ICursor = Cursor(rel, false)

        override fun close() = arrowFileLoader.close()
    }

    companion object {

        @JvmStatic
        fun loader(al: BufferAllocator, ch: SeekableByteChannel): Loader =
            Loader(ArrowFileLoader.openFromChannel(al, ch))

        @JvmStatic
        fun loader(al: BufferAllocator, bytes: ByteArray) = loader(al, bytes.asChannel)

        @JvmStatic
        fun loader(al: BufferAllocator, path: Path) = loader(al, Files.newByteChannel(path, READ))

        @JvmStatic
        fun loader(buf: ArrowBuf) = Loader(ArrowFileLoader.openFromArrowBuf(buf))

        @JvmStatic
        fun streamLoader(al: BufferAllocator, path: Path) = StreamLoader(al, path.openReadableChannel())

        @JvmStatic
        fun streamLoader(al: BufferAllocator, bytes: ByteArray) = StreamLoader(al, bytes.asChannel)

        @JvmStatic
        fun fromRoot(al: BufferAllocator, vsr: VectorSchemaRoot) =
            Relation(al, vsr.fieldVectors.safeMap(Vector::fromArrow), vsr.rowCount)

        @JvmStatic
        fun fromRecordBatch(allocator: BufferAllocator, schema: Schema, recordBatch: ArrowRecordBatch): Relation =
            Relation(allocator, schema).closeOnCatch { rel ->
                // this load retains the buffers
                rel.load(recordBatch, schema)
                rel
            }

        @JvmStatic
        fun openFromRows(al: BufferAllocator, rows: List<Map<*, *>>): Relation =
            Relation(al).closeOnCatch { rel -> rel.also { for (row in rows) it.writeRow(row) } }

        @JvmStatic
        @Suppress("unused") // used in test-util
        fun openFromCols(al: BufferAllocator, cols: Map<*, List<*>>): Relation =
            cols.entries.safeMap { col ->
                val normalKey = when (val k = col.key) {
                    is String -> k
                    is Symbol -> normalForm(k).toString()
                    is Keyword -> normalForm(k.sym).toString()
                    else -> throw IllegalArgumentException("Column name must be a string, keyword or symbol")
                }

                Vector.fromList(al, normalKey, col.value)
            }.closeAllOnCatch { Relation(al, it, it.firstOrNull()?.valueCount ?: 0) }

        @JvmStatic
        fun openFromArrowStream(al: BufferAllocator, bytes: ByteArray): Relation =
            bytes.asChannel.use { ch ->
                StreamLoader(al, ch).use { loader ->
                    Relation(al, loader.schema).closeOnCatch { rel ->
                        loader.loadNextPage(rel)
                        rel
                    }
                }
            }
    }
}
