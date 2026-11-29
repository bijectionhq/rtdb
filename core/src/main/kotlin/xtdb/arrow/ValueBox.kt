package xtdb.arrow

import java.lang.Double.doubleToLongBits
import java.lang.Double.longBitsToDouble
import java.nio.ByteBuffer

private const val NULL_LEG = "null"

class ValueBox : ValueReader {
    override var leg: String? = null
        private set

    private var prim: Long = 0
    private var obj: Any? = null
    private var reader: ValueReader? = null

    override val isNull: Boolean
        get() = leg === NULL_LEG

    override fun readBoolean() = prim != 0L
    override fun readByte() = prim.toByte()
    override fun readShort() = prim.toShort()
    override fun readInt() = prim.toInt()
    override fun readLong() = prim
    override fun readFloat() = readDouble().toFloat()
    override fun readDouble() = longBitsToDouble(prim)
    override fun readBytes(): ByteBuffer = obj as ByteBuffer
    override fun readObject(): Any? = reader.let { if (it != null) it.readObject() else obj }
    override fun readList() = obj as ListValueReader

    @Suppress("UNCHECKED_CAST")
    override fun readStruct() = obj as Map<String, ValueReader>

    override fun copyIdentityTo(dest: VectorWriter) = reader?.copyIdentityTo(dest) ?: false

    fun writeNull() {
        leg = NULL_LEG
        obj = null
        reader = null
    }

    @JvmOverloads
    fun writeBoolean(leg: String? = null, v: Boolean) = writeLong(leg, (if (v) 1 else 0).toLong())

    @JvmOverloads
    fun writeByte(leg: String? = null, v: Byte) = writeLong(leg, v.toLong())

    @JvmOverloads
    fun writeShort(leg: String? = null, v: Short) = writeLong(leg, v.toLong())

    @JvmOverloads
    fun writeInt(leg: String? = null, v: Int) = writeLong(leg, v.toLong())

    @JvmOverloads
    fun writeLong(leg: String? = null, v: Long) {
        this.leg = leg
        this.prim = v
        this.obj = null
        this.reader = null
    }

    @JvmOverloads
    fun writeFloat(leg: String? = null, v: Float) = writeDouble(leg, v.toDouble())

    @JvmOverloads
    fun writeDouble(leg: String? = null, v: Double) {
        this.leg = leg
        this.prim = doubleToLongBits(v)
        this.obj = null
        this.reader = null
    }

    @JvmOverloads
    fun writeBytes(leg: String? = null, v: ByteBuffer) {
        this.leg = leg
        this.obj = v
        this.reader = null
    }

    @JvmOverloads
    fun writeObject(leg: String? = null, obj: Any?) {
        this.leg = leg
        this.obj = obj
        this.reader = null
    }

    /**
     * Holds the non-null value at [reader]'s current position until it is next read or copied.
     * The caller must not reposition [reader] while this box is still read.
     */
    fun writeReader(leg: String?, reader: ValueReader) {
        this.leg = leg
        this.obj = null
        this.reader = reader
    }
}
