package io.github.hasid111.conduit.data.network

import java.util.concurrent.atomic.AtomicInteger
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Before
import org.junit.Test

/**
 * Regression test: a second connect() while a socket is live (MainActivity's
 * LaunchedEffect and ConduitListenerService.onCreate both call
 * reconnectFromSaved(), and the activity re-runs it on every recreation, e.g.
 * fold/unfold) must replace the socket cleanly. Before the fix, the cancelled
 * socket's late onFailure ran handleSocketDrop(), nulled the NEW socket,
 * scheduled another dial, and leaked the new socket server-side.
 */
class HermesGatewayClientReconnectTest {

    private lateinit var server: MockWebServer
    private val openOnServer = AtomicInteger(0)

    private val serverListener = object : WebSocketListener() {
        override fun onOpen(webSocket: WebSocket, response: Response) {
            openOnServer.incrementAndGet()
        }

        override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
            webSocket.close(1000, null)
        }

        override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
            openOnServer.decrementAndGet()
        }

        override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
            openOnServer.decrementAndGet()
        }
    }

    @Before
    fun setUp() {
        server = MockWebServer()
        repeat(60) { server.enqueue(MockResponse().withWebSocketUpgrade(serverListener)) }
        server.start()
    }

    @After
    fun tearDown() {
        server.shutdown()
    }

    private fun waitUntil(timeoutMs: Long, condition: () -> Boolean): Boolean {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            if (condition()) return true
            Thread.sleep(25)
        }
        return condition()
    }

    private fun config() = HermesConnectionConfig(
        baseUrl = server.url("/").toString(),
        authMode = HermesAuthMode.Token,
        token = "test-token",
    )

    @Test
    fun secondConnectReplacesSocketWithoutOrphaningIt() {
        val client = HermesGatewayClient(HermesAuthClient())
        try {
            client.connect(config())
            check(waitUntil(5_000) { client.connectionState.value == GatewayConnectionState.Connected }) {
                "first connect never reached Connected"
            }
            check(waitUntil(2_000) { openOnServer.get() == 1 })

            // Second dial while the first socket is live, as the app does on launch.
            client.connect(config())

            // Long enough for the stale socket's callbacks and any buggy
            // reconnect (backoff base 1 s, min 250 ms) to play out.
            Thread.sleep(4_000)

            assertEquals(GatewayConnectionState.Connected, client.connectionState.value)
            assertEquals("exactly one socket should remain open on the server", 1, openOnServer.get())
            assertEquals("client should dial exactly twice, no extra reconnect", 2, server.requestCount)
        } finally {
            client.disconnect()
        }
    }

    @Test
    fun overlappingConnectsAtLaunchSettleOnOneLiveSocket() {
        // Activity and listener service both dial at launch, with no wait between.
        repeat(10) { attempt ->
            val client = HermesGatewayClient(HermesAuthClient())
            try {
                client.connect(config())
                client.connect(config())
                check(waitUntil(5_000) { client.connectionState.value == GatewayConnectionState.Connected }) {
                    "attempt $attempt: never reached Connected"
                }
                Thread.sleep(1_500)
                assertEquals("attempt $attempt", GatewayConnectionState.Connected, client.connectionState.value)
                assertEquals("attempt $attempt: open sockets", 1, openOnServer.get())
            } finally {
                client.disconnect()
                waitUntil(2_000) { openOnServer.get() == 0 }
            }
        }
    }

    @Test
    fun repeatedConnectsDoNotAccumulateSockets() {
        val client = HermesGatewayClient(HermesAuthClient())
        try {
            client.connect(config())
            check(waitUntil(5_000) { client.connectionState.value == GatewayConnectionState.Connected })

            repeat(5) {
                client.connect(config())
                waitUntil(3_000) { client.connectionState.value == GatewayConnectionState.Connected }
                Thread.sleep(300)
            }
            Thread.sleep(4_000)

            assertEquals(GatewayConnectionState.Connected, client.connectionState.value)
            assertEquals("leaked sockets after repeated connects", 1, openOnServer.get())
        } finally {
            client.disconnect()
        }
    }
}
