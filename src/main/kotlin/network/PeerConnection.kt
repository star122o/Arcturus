package network

import java.io.Closeable
import java.io.InputStream
import java.io.OutputStream
import java.net.Socket
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.sync.Mutex
import protocol.CodeWidth
import protocol.Message
import protocol.MessageRegistry
import protocol.OutgoingMessage
import protocol.peer.*

private val lastSharedFileListReply = AtomicLong(0L)
private val sharedFileListCooldown = TimeUnit.SECONDS.toNanos(60)

class PeerConnection(
    val socket: Socket,
    val input: InputStream,
    val output: OutputStream,
    val username: String,
    private val onSharedFileListRequest: suspend (String) -> SharedFileListResponse,
) : Closeable {
    private val closed = AtomicBoolean(false)
    private val writeMutex = Mutex()

    private val registry =
        MessageRegistry(
            FileSearchResult.Companion.Decoder,
            SharedFileListRequest.Decoder,
            SharedFileListResponse.Decoder,
            TransferRequest.Decoder,
            TransferResponse.Decoder,
            QueueUpload.Decoder,
            UploadDenied.Decoder,
            UploadFailed.Decoder,
            UserInfoRequest.Decoder,
            UserInfoResponse.Decoder,
            codeWidth = CodeWidth.INT,
        )

    val isClosed: Boolean
        get() = closed.get() || socket.isClosed

    suspend fun send(message: OutgoingMessage) {
        require(message.codeWidth == CodeWidth.INT) {
            "Peer connections require four-byte message codes"
        }
        check(!isClosed) { "Connection to $username is closed" }
        output.writeFrame(message, writeMutex)
    }

    suspend fun readLoop(onMessage: suspend (Message) -> Unit) {
        while (currentCoroutineContext().isActive && !isClosed) {
            val frame = input.readFrame() ?: return

            when (val message = registry.dispatch(frame)) {
                SharedFileListRequest -> {
                    val now = System.nanoTime()
                    val previous = lastSharedFileListReply.get()
                    if (
                        now - previous >= sharedFileListCooldown &&
                            lastSharedFileListReply.compareAndSet(previous, now)
                    ) {
                        send(onSharedFileListRequest(username))
                    }
                    send(onSharedFileListRequest(username))
                }
                else -> onMessage(message)
            }
        }
    }

    override fun close() {
        if (closed.compareAndSet(false, true)) {
            runCatching { socket.close() }
        }
    }
}
