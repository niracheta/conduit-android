package io.github.hasid111.conduit.data.network

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.decodeFromJsonElement
import kotlinx.serialization.json.put
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.math.min
import kotlin.math.pow
import kotlin.random.Random

enum class GatewayConnectionState {
    Disconnected,
    Connecting,
    Connected,
    Reconnecting,
}

data class ClassicServerRequest(
    val id: String,
    val method: String,
    val params: JsonObject,
)

data class HermesConnectionConfig(
    val baseUrl: String,
    val authMode: HermesAuthMode,
    val token: String? = null,
    val username: String? = null,
    val password: String? = null,
)

/**
 * JSON-RPC 2.0 WebSocket client for Hermes Agent dashboards.
 * Implements `gateway.ready` handshake, `client.capabilities`, 15s/45s heartbeat,
 * full-jitter reconnect backoff, and Classic + Canonical session authority support.
 */
class HermesGatewayClient(
    private val authClient: HermesAuthClient,
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val requestCounter = AtomicInteger(1)
    private val socketGeneration = AtomicLong(0)
    private val socketLock = Any()
    private val pendingRpc = ConcurrentHashMap<String, CompletableDeferred<JsonElement?>>()

    private val _connectionState = MutableStateFlow(GatewayConnectionState.Disconnected)
    val connectionState: StateFlow<GatewayConnectionState> = _connectionState.asStateFlow()

    private val _sessionAuthority = MutableStateFlow(false)
    val sessionAuthority: StateFlow<Boolean> = _sessionAuthority.asStateFlow()

    private val _events = MutableSharedFlow<GatewayEventEnvelope>(extraBufferCapacity = 128)
    val events: SharedFlow<GatewayEventEnvelope> = _events.asSharedFlow()

    private val _serverRequests = MutableSharedFlow<ClassicServerRequest>(extraBufferCapacity = 32)
    val serverRequests: SharedFlow<ClassicServerRequest> = _serverRequests.asSharedFlow()

    @Volatile
    private var activeConfig: HermesConnectionConfig? = null

    @Volatile
    private var activeSocket: WebSocket? = null

    @Volatile
    private var lastInboundAtMillis: Long = 0L

    @Volatile
    private var openedAtMillis: Long = 0L

    @Volatile
    private var reconnectAttempt: Int = 0

    @Volatile
    private var shouldReconnect: Boolean = false

    private var heartbeatJob: Job? = null
    private var reconnectJob: Job? = null

    fun connect(config: HermesConnectionConfig) {
        activeConfig = config
        shouldReconnect = true
        reconnectAttempt = 0
        reconnectJob?.cancel()
        scope.launch {
            dialSocket(config, isReconnect = false)
        }
    }

    fun disconnect() {
        shouldReconnect = false
        activeConfig = null
        reconnectJob?.cancel()
        heartbeatJob?.cancel()
        val socket = synchronized(socketLock) {
            socketGeneration.incrementAndGet()
            val current = activeSocket
            activeSocket = null
            current
        }
        socket?.close(1000, "User disconnected")
        failAllPending(IOException("Disconnected from Hermes"))
        _connectionState.value = GatewayConnectionState.Disconnected
    }

    suspend fun rpc(
        method: String,
        params: JsonObject = JsonObject(emptyMap()),
        timeoutMillis: Long = 120_000L,
    ): JsonElement? {
        val socket = activeSocket ?: throw IOException("Not connected to Hermes gateway")
        val id = "c${requestCounter.getAndIncrement()}"
        val deferred = CompletableDeferred<JsonElement?>()
        pendingRpc[id] = deferred

        val payload = ConduitJson.encodeToString(
            JsonRpcRequest(id = id, method = method, params = params)
        )
        if (!socket.send(payload)) {
            pendingRpc.remove(id)
            throw IOException("Failed to enqueue RPC $method")
        }

        return try {
            withTimeout(timeoutMillis) { deferred.await() }
        } finally {
            pendingRpc.remove(id)
        }
    }

    fun replyToServerRequest(requestId: String, result: JsonObject) {
        val socket = activeSocket ?: return
        val frame = buildJsonObject {
            put("jsonrpc", "2.0")
            put("id", requestId)
            put("result", result)
        }
        socket.send(ConduitJson.encodeToString(JsonObject.serializer(), frame))
    }

    fun declineServerRequest(requestId: String, code: Int = 4404, message: String = "Declined") {
        val socket = activeSocket ?: return
        val frame = buildJsonObject {
            put("jsonrpc", "2.0")
            put("id", requestId)
            put(
                "error",
                buildJsonObject {
                    put("code", code)
                    put("message", message)
                }
            )
        }
        socket.send(ConduitJson.encodeToString(JsonObject.serializer(), frame))
    }

    private suspend fun dialSocket(config: HermesConnectionConfig, isReconnect: Boolean) {
        _connectionState.value = if (isReconnect) {
            GatewayConnectionState.Reconnecting
        } else {
            GatewayConnectionState.Connecting
        }

        var generation: Long? = null
        try {
            val wsUrl = when (config.authMode) {
                HermesAuthMode.Open -> {
                    val token = authClient.fetchOpenSessionToken(config.baseUrl)
                    HermesUrlNormalizer.buildWebSocketUrl(config.baseUrl, token = token)
                }

                HermesAuthMode.Token -> {
                    authClient.setSessionToken(config.token)
                    HermesUrlNormalizer.buildWebSocketUrl(config.baseUrl, token = config.token)
                }

                HermesAuthMode.Password -> {
                    authClient.loginWithPassword(
                        baseUrl = config.baseUrl,
                        username = config.username.orEmpty(),
                        password = config.password.orEmpty(),
                    )
                    val ticket = authClient.mintWsTicket(config.baseUrl)
                    HermesUrlNormalizer.buildWebSocketUrl(config.baseUrl, ticket = ticket)
                }
            }

            val request = authClient.buildWebSocketRequest(wsUrl)
            val newGeneration: Long
            val previous: WebSocket?
            synchronized(socketLock) {
                newGeneration = socketGeneration.incrementAndGet()
                generation = newGeneration
                previous = activeSocket
                activeSocket = authClient.httpClient.newWebSocket(request, listenerFor(newGeneration))
            }
            previous?.cancel()
        } catch (t: Throwable) {
            if (generation == null || generation == socketGeneration.get()) {
                scheduleReconnect()
            }
        }
    }

    private fun listenerFor(generation: Long): WebSocketListener = object : WebSocketListener() {
        override fun onOpen(webSocket: WebSocket, response: Response) {
            if (generation != socketGeneration.get()) {
                webSocket.close(1000, "superseded")
                return
            }
            openedAtMillis = System.currentTimeMillis()
            lastInboundAtMillis = openedAtMillis
            _connectionState.value = GatewayConnectionState.Connected
        }

        override fun onMessage(webSocket: WebSocket, text: String) {
            if (generation != socketGeneration.get()) return
            lastInboundAtMillis = System.currentTimeMillis()
            val frame = runCatching {
                ConduitJson.decodeFromString<JsonRpcFrame>(text)
            }.getOrNull() ?: return

            // 1. Response to client RPC
            if (frame.id != null && frame.method == null) {
                val waiter = pendingRpc.remove(frame.id) ?: return
                if (frame.error != null) {
                    waiter.completeExceptionally(
                        IOException("RPC error ${frame.error.code}: ${frame.error.message}")
                    )
                } else {
                    waiter.complete(frame.result)
                }
                return
            }

            // 2. Server-to-client Event notification
            if (frame.method == "event" && frame.params != null) {
                val envelope = runCatching {
                    ConduitJson.decodeFromJsonElement<GatewayEventEnvelope>(frame.params)
                }.getOrNull() ?: return

                if (envelope.type == "gateway.ready") {
                    handleGatewayReady(envelope.payload)
                }
                _events.tryEmit(envelope)
                return
            }

            // 3. Classic server-to-client JSON-RPC request (approval, clarify, etc.)
            if (frame.id != null && frame.method != null) {
                _serverRequests.tryEmit(
                    ClassicServerRequest(
                        id = frame.id,
                        method = frame.method,
                        params = frame.params ?: JsonObject(emptyMap()),
                    )
                )
            }
        }

        override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
            webSocket.close(1000, null)
        }

        override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
            if (generation != socketGeneration.get()) return
            handleSocketDrop(generation)
        }

        override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
            if (generation != socketGeneration.get()) return
            handleSocketDrop(generation)
        }
    }

    private fun handleGatewayReady(payload: JsonObject) {
        val ready = runCatching {
            ConduitJson.decodeFromJsonElement<GatewayReadyPayload>(payload)
        }.getOrDefault(GatewayReadyPayload())

        _sessionAuthority.value = ready.sessionAuthority

        // Mandatory capabilities handshake so Hermes delivers approval/clarify server requests
        scope.launch {
            runCatching {
                rpc(
                    method = "client.capabilities",
                    params = buildJsonObject { put("server_requests", true) },
                    timeoutMillis = 15_000L,
                )
            }
        }

        heartbeatJob?.cancel()
        if (ready.heartbeat) {
            startHeartbeat()
        }
    }

    private fun startHeartbeat() {
        heartbeatJob = scope.launch {
            var pingSeq = 1
            while (isActive) {
                delay(HEARTBEAT_INTERVAL_MS)
                val idleMs = System.currentTimeMillis() - lastInboundAtMillis
                if (idleMs > HEARTBEAT_TIMEOUT_MS) {
                    activeSocket?.cancel()
                    break
                }
                runCatching {
                    rpc(
                        method = "gateway.ping",
                        params = buildJsonObject { put("seq", JsonPrimitive(pingSeq++)) },
                        timeoutMillis = 15_000L,
                    )
                }
            }
        }
    }

    private fun handleSocketDrop(generation: Long) {
        synchronized(socketLock) {
            if (generation != socketGeneration.get()) return
            activeSocket = null
        }
        heartbeatJob?.cancel()
        failAllPending(IOException("Connection to Hermes lost"))

        val openDuration = System.currentTimeMillis() - openedAtMillis
        if (openDuration >= RECONNECT_STABLE_OPEN_MS) {
            reconnectAttempt = 0
        }

        if (shouldReconnect) {
            scheduleReconnect()
        } else {
            _connectionState.value = GatewayConnectionState.Disconnected
        }
    }

    private fun scheduleReconnect() {
        val config = activeConfig ?: return
        if (!shouldReconnect) return
        _connectionState.value = GatewayConnectionState.Reconnecting
        reconnectJob?.cancel()
        reconnectJob = scope.launch {
            val exp = min(RECONNECT_CAP_MS.toDouble(), RECONNECT_BASE_MS * 2.0.pow(reconnectAttempt))
            val jitterDelayMs = (Random.nextDouble() * exp).toLong().coerceAtLeast(250L)
            reconnectAttempt = (reconnectAttempt + 1).coerceAtMost(10)
            delay(jitterDelayMs)
            if (shouldReconnect) {
                dialSocket(config, isReconnect = true)
            }
        }
    }

    private fun failAllPending(error: Throwable) {
        val keys = pendingRpc.keys.toList()
        keys.forEach { key ->
            pendingRpc.remove(key)?.completeExceptionally(error)
        }
    }

    companion object {
        private const val HEARTBEAT_INTERVAL_MS = 15_000L
        private const val HEARTBEAT_TIMEOUT_MS = 45_000L
        private const val RECONNECT_BASE_MS = 1_000L
        private const val RECONNECT_CAP_MS = 30_000L
        private const val RECONNECT_STABLE_OPEN_MS = 5_000L
    }
}
