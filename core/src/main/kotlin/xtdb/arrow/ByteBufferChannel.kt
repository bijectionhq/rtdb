package xtdb.arrow

import com.google.protobuf.ByteString
import java.nio.ByteBuffer
import java.nio.channels.ReadableByteChannel
import java.nio.channels.SeekableByteChannel
import java.nio.channels.WritableByteChannel

private class ByteBufferChannel(private val buf: ByteBuffer) : SeekableByteChannel {
    override fun read(dst: ByteBuffer): Int {
        if (!dst.hasRemaining()) return 0
        if (!buf.hasRemaining()) return -1

        val count = minOf(buf.remaining(), dst.remaining())
        dst.put(buf.slice(buf.position(), count))
        buf.position(buf.position() + count)
        return count
    }

    override fun write(src: ByteBuffer) = throw UnsupportedOperationException()

    override fun isOpen() = true
    override fun close() {}
    override fun position() = buf.position().toLong()
    override fun position(newPosition: Long) = apply { buf.position(newPosition.toInt()) }
    override fun size() = buf.limit().toLong()
    override fun truncate(size: Long) = throw UnsupportedOperationException()
}

private class ByteStringChannel(bytes: ByteString) : ReadableByteChannel {
    private val pieces = bytes.asReadOnlyByteBufferList().iterator()
    private var piece: ByteBuffer? = null

    override fun read(dst: ByteBuffer): Int {
        if (!dst.hasRemaining()) return 0

        var count = 0
        while (dst.hasRemaining()) {
            val src = piece?.takeIf { it.hasRemaining() } ?: if (pieces.hasNext()) pieces.next().also { piece = it } else break
            val len = minOf(src.remaining(), dst.remaining())
            dst.put(src.slice(src.position(), len))
            src.position(src.position() + len)
            count += len
        }
        return if (count == 0) -1 else count
    }

    override fun isOpen() = true
    override fun close() {}
}

internal class ByteArrayChannel : WritableByteChannel {
    private var buf = ByteArray(1024)
    private var size = 0

    override fun write(src: ByteBuffer): Int {
        val len = src.remaining()
        if (size + len > buf.size) buf = buf.copyOf(maxOf(buf.size * 2, size + len))
        src.get(buf, size, len)
        size += len
        return len
    }

    fun toByteArray(): ByteArray = buf.copyOf(size)

    override fun isOpen() = true
    override fun close() {}
}

internal val ByteBuffer.asChannel get(): SeekableByteChannel = ByteBufferChannel(this)
internal val ByteArray.asChannel get(): SeekableByteChannel = ByteBuffer.wrap(this).asChannel

/** Reads the string's own buffers without copying them first. */
internal val ByteString.asChannel get(): ReadableByteChannel = ByteStringChannel(this)
