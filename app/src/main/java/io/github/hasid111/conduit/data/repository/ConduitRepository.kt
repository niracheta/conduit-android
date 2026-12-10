package io.github.hasid111.conduit.data.repository

import io.github.hasid111.conduit.data.local.BotProfileEntity
import io.github.hasid111.conduit.data.local.ChatMessageEntity
import io.github.hasid111.conduit.data.local.ChatSessionEntity
import io.github.hasid111.conduit.data.local.ConduitDao
import io.github.hasid111.conduit.data.local.ConduitPreferences
import io.github.hasid111.conduit.data.local.SavedHostProfile
import io.github.hasid111.conduit.data.local.SecureCredentialStore
import io.github.hasid111.conduit.data.network.ActiveChatMeta
import io.github.hasid111.conduit.data.network.ClassicServerRequest
import io.github.hasid111.conduit.data.network.ClarifyQuestion
import io.github.hasid111.conduit.data.network.ConduitJson
import io.github.hasid111.conduit.data.network.GatewayConnectionState
import io.github.hasid111.conduit.data.network.GatewayEventEnvelope
import io.github.hasid111.conduit.data.network.GroupChatMessage
import io.github.hasid111.conduit.data.network.GroupMemberDto
import io.github.hasid111.conduit.data.network.GroupPendingApproval
import io.github.hasid111.conduit.data.network.GroupRoomDetailState
import io.github.hasid111.conduit.data.network.GroupRoomDto
import io.github.hasid111.conduit.data.network.GroupsCapabilitiesDto
import io.github.hasid111.conduit.data.network.GroupsListResultDto
import io.github.hasid111.conduit.data.network.HermesAuthClient
import io.github.hasid111.conduit.data.network.HermesConnectionConfig
import io.github.hasid111.conduit.data.network.HermesGatewayClient
import io.github.hasid111.conduit.data.network.HermesProbeResult
import io.github.hasid111.conduit.data.network.HermesStatusResponse
import io.github.hasid111.conduit.data.network.HostDiagnostics
import io.github.hasid111.conduit.data.network.ModelOptionsResultDto
import io.github.hasid111.conduit.data.network.ModelProviderDto
import io.github.hasid111.conduit.data.network.MutationSnapshotDto
import io.github.hasid111.conduit.data.network.NeedsYouKind
import io.github.hasid111.conduit.data.network.PendingNeedsYouItem
import io.github.hasid111.conduit.data.network.PreparedAttachmentUpload
import io.github.hasid111.conduit.data.network.ProfilesListResult
import io.github.hasid111.conduit.data.network.ReadDataUrlResponse
import io.github.hasid111.conduit.data.network.SearchResultDto
import io.github.hasid111.conduit.data.network.SearchResultsResponse
import io.github.hasid111.conduit.data.network.SessionsListResponse
import io.github.hasid111.conduit.data.network.WaitingListResponse
import io.github.hasid111.conduit.service.ActiveChatTracker
import io.github.hasid111.conduit.ui.theme.ConduitAccentPreset
import io.github.hasid111.conduit.ui.theme.ThemeMode
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.decodeFromJsonElement
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import java.io.IOException
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import android.util.Base64
import android.util.LruCache

/**
 * Which previously opened chats to resume after the gateway socket is replaced: the ones still on screen, plus
 * the one with a turn in flight (so its reply and completion are not lost). Order is stable; the running
 * session goes last so its streaming state wins.
 */
internal fun sessionsToReattach(
    opened: Set<String>,
    visible: Set<String>,
    runningSessionId: String?,
): List<String> {
    val picked = opened.filter { it in visible && it != runningSessionId }.sorted().toMutableList()
    if (runningSessionId != null && runningSessionId in opened) picked += runningSessionId
    return picked
}

data class StreamingTurnState(
    val sessionId: String,
    val isRunning: Boolean = false,
    val assistantBuffer: String = "",
    val reasoningBuffer: String = "",
    val activeToolName: String? = null,
    val waitStatusLine: String? = null,
    val executionGeneration: Long? = null,
)

/**
 * Central state coordinator bridging the Hermes HTTP/WebSocket gateway,
 * Android Keystore credentials, and Room local cache.
 */
class ConduitRepository(
    val authClient: HermesAuthClient,
    val gatewayClient: HermesGatewayClient,
    private val dao: ConduitDao,
    private val credentialStore: SecureCredentialStore,
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    // Maps stored DB session IDs <-> live gateway session IDs returned by session.create / session.resume
    private val storedToLiveId = ConcurrentHashMap<String, String>()
    private val liveToStoredId = ConcurrentHashMap<String, String>()

    // Stored session id -> profile ("" = default) for every chat opened via openSession. The gateway routes a
    // session's events only to the socket that resumed it, so after a reconnect any chat still on screen (or
    // mid-turn) must be resumed again or its stream silently stops.
    private val openedSessionProfiles = ConcurrentHashMap<String, String>()

    // LRU cache for decoded host images loaded via /api/fs/read-data-url (16 MB budget)
    private val imageCache = object : LruCache<String, ByteArray>(16 * 1024 * 1024) {
        override fun sizeOf(key: String, value: ByteArray): Int = value.size
    }

    // In-memory cache for custom bot avatars fetched via profiles.get_asset
    private val botAvatarCache = ConcurrentHashMap<String, ByteArray>()
    private val missingBotAvatars = ConcurrentHashMap.newKeySet<String>()

    @Volatile
    private var serverSearchSupported: Boolean = true

    @Volatile
    private var pluginWaitingSupported: Boolean = true

    val preferences: Flow<ConduitPreferences> = credentialStore.preferences
    val connectionState: StateFlow<GatewayConnectionState> = gatewayClient.connectionState
    val activeSessions: Flow<List<ChatSessionEntity>> = dao.observeActiveSessions()
    val archivedSessions: Flow<List<ChatSessionEntity>> = dao.observeArchivedSessions()
    val bots: Flow<List<BotProfileEntity>> = dao.observeBots()

    private val _groupsSupported = MutableStateFlow(false)
    val groupsSupported: StateFlow<Boolean> = _groupsSupported.asStateFlow()

    private val _groupRooms = MutableStateFlow<List<GroupRoomDto>>(emptyList())
    val groupRooms: StateFlow<List<GroupRoomDto>> = _groupRooms.asStateFlow()

    private val _activeGroupRoom = MutableStateFlow<GroupRoomDetailState?>(null)
    val activeGroupRoom: StateFlow<GroupRoomDetailState?> = _activeGroupRoom.asStateFlow()

    private val _pendingNeedsYou = MutableStateFlow<List<PendingNeedsYouItem>>(emptyList())
    val pendingNeedsYou: StateFlow<List<PendingNeedsYouItem>> = _pendingNeedsYou.asStateFlow()

    private val _streamingTurn = MutableStateFlow<StreamingTurnState?>(null)
    val streamingTurn: StateFlow<StreamingTurnState?> = _streamingTurn.asStateFlow()

    private val _modelProviders = MutableStateFlow<List<ModelProviderDto>>(emptyList())
    val modelProviders: StateFlow<List<ModelProviderDto>> = _modelProviders.asStateFlow()

    private val _activeChatMeta = MutableStateFlow(ActiveChatMeta())
    val activeChatMeta: StateFlow<ActiveChatMeta> = _activeChatMeta.asStateFlow()

    private val _hostDiagnostics = MutableStateFlow(HostDiagnostics())
    val hostDiagnostics: StateFlow<HostDiagnostics> = _hostDiagnostics.asStateFlow()

    private val modelConfirmTokens = ConcurrentHashMap<String, String>()
    private val composerDrafts = ConcurrentHashMap<String, String>()

    fun getDraft(sessionKey: String): String = composerDrafts[sessionKey].orEmpty()

    fun saveDraft(sessionKey: String, text: String) {
        if (text.isEmpty()) composerDrafts.remove(sessionKey) else composerDrafts[sessionKey] = text
    }

    @Volatile
    private var activeBaseUrl: String? = null

    val workspace: WorkspaceRepository = WorkspaceRepository(
        authClient = authClient,
        gatewayClient = gatewayClient,
        baseUrlProvider = { activeBaseUrl },
    )

    suspend fun transcribeVoiceAudio(
        base64Audio: String,
        mimeType: String,
        profile: String?,
    ): String {
        val baseUrl = activeBaseUrl ?: return ""
        return io.github.hasid111.conduit.data.voice.HermesVoiceApi.transcribeAudio(
            authClient = authClient,
            baseUrl = baseUrl,
            base64Audio = base64Audio,
            mimeType = mimeType,
            profile = profile,
        )
    }

    suspend fun probeGeminiLiveModel(): String? {
        val baseUrl = activeBaseUrl ?: return null
        return io.github.hasid111.conduit.data.voice.HermesVoiceApi.probeGeminiLive(authClient, baseUrl)
    }

    suspend fun mintGeminiLiveSession(): io.github.hasid111.conduit.data.voice.MintedGeminiLiveSession {
        val baseUrl = activeBaseUrl ?: throw IOException("Not connected to Hermes")
        return io.github.hasid111.conduit.data.voice.HermesVoiceApi.mintGeminiLive(authClient, baseUrl)
    }

    init {
        scope.launch {
            gatewayClient.events.collect { event ->
                runCatching { handleGatewayEvent(event) }
            }
        }
        scope.launch {
            gatewayClient.serverRequests.collect { req ->
                runCatching { handleClassicServerRequest(req) }
            }
        }
        // Periodic cross-profile waiting poll when conduit_push plugin is installed
        scope.launch {
            while (isActive) {
                delay(20_000L)
                if (connectionState.value == GatewayConnectionState.Connected && pluginWaitingSupported) {
                    runCatching { refreshPluginWaiting() }
                }
            }
        }
    }

    suspend fun probeHost(rawAddress: String): HermesProbeResult = authClient.probe(rawAddress)

    suspend fun connectAndSave(
        config: HermesConnectionConfig,
        label: String? = null,
        customHeaders: Map<String, String> = emptyMap(),
    ) {
        val switchingHosts = activeBaseUrl != null && !activeBaseUrl.equals(config.baseUrl, ignoreCase = true)
        if (switchingHosts) {
            gatewayClient.disconnect()
            authClient.clearAuthState()
            clearLocalCache()
            storedToLiveId.clear()
            liveToStoredId.clear()
            _pendingNeedsYou.value = emptyList()
            _streamingTurn.value = null
        }
        activeBaseUrl = config.baseUrl
        authClient.setCustomHeaders(customHeaders)
        credentialStore.saveConnection(config, label = label, customHeaders = customHeaders)
        gatewayClient.connect(config)
    }

    suspend fun switchToSavedHost(host: SavedHostProfile) {
        val (config, headers) = credentialStore.loadSavedHostConfig(host)
        connectAndSave(config, label = host.label, customHeaders = headers)
    }

    suspend fun removeSavedHost(hostId: String) = credentialStore.removeSavedHost(hostId)

    suspend fun saveVaultPrompt(title: String, body: String) = credentialStore.saveVaultPrompt(title, body)

    suspend fun deleteVaultPrompt(promptId: String) = credentialStore.deleteVaultPrompt(promptId)

    suspend fun reconnectFromSaved(): Boolean {
        val saved = credentialStore.loadSavedConnection() ?: return false
        val headers = credentialStore.loadActiveCustomHeaders()
        activeBaseUrl = saved.baseUrl
        authClient.setCustomHeaders(headers)
        gatewayClient.connect(saved)
        return true
    }

    suspend fun disconnectAndForget() {
        gatewayClient.disconnect()
        authClient.clearAuthState()
        credentialStore.clearConnection()
        activeBaseUrl = null
        storedToLiveId.clear()
        liveToStoredId.clear()
        _pendingNeedsYou.value = emptyList()
        _streamingTurn.value = null
    }

    suspend fun setBackgroundListenerEnabled(enabled: Boolean) =
        credentialStore.setBackgroundListenerEnabled(enabled)

    suspend fun setNotifyInboxDeliveries(enabled: Boolean) =
        credentialStore.setNotifyInboxDeliveries(enabled)

    suspend fun setAppLockEnabled(enabled: Boolean) =
        credentialStore.setAppLockEnabled(enabled)

    suspend fun togglePinnedMessage(messageId: String) =
        credentialStore.togglePinnedMessage(messageId)

    suspend fun setReadAloudSpeed(speed: Float) =
        credentialStore.setReadAloudSpeed(speed)

    suspend fun setLiveVoiceBackendPref(pref: String) =
        credentialStore.setLiveVoiceBackendPref(pref)

    suspend fun createProjectFolder(name: String, icon: String = "📁", hostPath: String? = null) =
        credentialStore.createProjectFolder(name, icon, hostPath)

    suspend fun deleteProjectFolder(projectId: String) =
        credentialStore.deleteProjectFolder(projectId)

    suspend fun assignSessionProject(sessionId: String, projectId: String?) =
        credentialStore.assignSessionProject(sessionId, projectId)

    suspend fun probeLocalLiveAvailable(): Boolean {
        val baseUrl = activeBaseUrl ?: return false
        return io.github.hasid111.conduit.data.voice.HermesVoiceApi.probeLocalLive(authClient, baseUrl)
    }

    fun buildLocalLiveWsUrl(): String? {
        val baseUrl = activeBaseUrl ?: return null
        val wsBase = baseUrl.replaceFirst("https://", "wss://").replaceFirst("http://", "ws://").trimEnd('/')
        return "$wsBase/api/plugins/conduit_push/local-live/socket"
    }

    suspend fun getKnownProfileNames(): List<String> = withContext(Dispatchers.IO) {
        runCatching { dao.observeBots().first().map { it.name } }.getOrDefault(emptyList())
    }

    fun equivalentSessionIds(sessionId: String): Set<String> = buildSet {
        add(sessionId)
        storedToLiveId[sessionId]?.let { add(it) }
        liveToStoredId[sessionId]?.let { add(it) }
    }

    suspend fun setThemeMode(mode: ThemeMode) = credentialStore.setThemeMode(mode)

    suspend fun setAccentPreset(preset: ConduitAccentPreset) =
        credentialStore.setAccentPreset(preset)

    suspend fun setChatTextScale(scale: Float) = credentialStore.setChatTextScale(scale)

    suspend fun setAutoExpandThinking(enabled: Boolean) =
        credentialStore.setAutoExpandThinking(enabled)

    suspend fun setAutoExpandTools(enabled: Boolean) =
        credentialStore.setAutoExpandTools(enabled)

    suspend fun clearLocalCache() = withContext(Dispatchers.IO) {
        imageCache.evictAll()
        botAvatarCache.clear()
        missingBotAvatars.clear()
        dao.clearSessionsByArchive(false)
        dao.clearSessionsByArchive(true)
        dao.clearBots()
        runCatching { refreshSessions(archived = false) }
        runCatching { refreshBots() }
    }

    suspend fun refreshHostDiagnostics() = withContext(Dispatchers.IO) {
        val baseUrl = activeBaseUrl ?: return@withContext
        val statusVersion = runCatching {
            val raw = authClient.getString(baseUrl, "/api/status")
            ConduitJson.decodeFromString<HermesStatusResponse>(raw).version
        }.getOrNull()

        val pluginCaps = runCatching {
            val raw = authClient.getString(baseUrl, "/api/plugins/conduit_push/capabilities")
            ConduitJson.parseToJsonElement(raw) as? JsonObject
        }.getOrNull()

        _hostDiagnostics.value = HostDiagnostics(
            hermesVersion = statusVersion,
            sessionAuthority = gatewayClient.sessionAuthority.value,
            pluginInstalled = pluginCaps != null,
            pluginVersion = pluginCaps?.get("version").asStringOrNull(),
            groupsSupported = _groupsSupported.value,
        )
    }

    suspend fun refreshModelOptions(profile: String? = null, forceRefresh: Boolean = false) =
        withContext(Dispatchers.IO) {
            val params = buildJsonObject {
                if (!profile.isNullOrBlank() && profile != "default") put("profile", profile)
                if (forceRefresh) put("refresh", true)
            }
            val result = runCatching {
                gatewayClient.rpc("model.options", params, timeoutMillis = 20_000L)
            }.getOrNull() ?: return@withContext

            val parsed = runCatching {
                ConduitJson.decodeFromJsonElement<ModelOptionsResultDto>(result)
            }.getOrNull() ?: return@withContext

            _modelProviders.value = parsed.providers
            if (_activeChatMeta.value.model == null && !parsed.currentModel.isNullOrBlank()) {
                _activeChatMeta.update {
                    it.copy(
                        model = parsed.currentModel,
                        provider = parsed.currentProvider ?: it.provider,
                    )
                }
            }
        }

    /**
     * Switches the active chat's AI model. Returns a confirmation prompt string if Hermes guards
     * an expensive model (`confirm_required == true`), or `null` once switched.
     */
    suspend fun switchChatModel(
        sessionId: String?,
        model: String,
        provider: String,
        profile: String? = null,
        confirmed: Boolean = false,
    ): String? = withContext(Dispatchers.IO) {
        if (sessionId == null) {
            _activeChatMeta.update {
                it.copy(sessionId = null, model = model, provider = provider)
            }
            return@withContext null
        }

        val liveId = storedToLiveId[sessionId] ?: resumeForLiveId(sessionId, profile)
        val isCanonical = gatewayClient.sessionAuthority.value
        val tokenKey = "$liveId\n$model\n$provider"

        if (isCanonical) {
            val snap = activeBaseUrl?.let { fetchMutationSnapshot(it, sessionId, profile) }
            val payload = buildJsonObject {
                put("model", model)
                put("provider", provider)
                if (confirmed) {
                    modelConfirmTokens[tokenKey]?.let { put("confirm", it) }
                }
            }
            val params = buildJsonObject {
                put("session_id", liveId)
                put("request_id", UUID.randomUUID().toString())
                put("operation", "model")
                put("payload", payload)
                put("expected_revision", snap?.runtimeRevision ?: 0L)
                put("expected_generation", snap?.runtimeGeneration ?: 0L)
                if (!profile.isNullOrBlank() && profile != "default") put("profile", profile)
            }
            val res = gatewayClient.rpc("session.mutate", params) as? JsonObject
            if (res?.get("confirm_required").asBooleanOrNull() == true) {
                res?.get("confirm").asStringOrNull()?.let { modelConfirmTokens[tokenKey] = it }
                return@withContext res?.get("confirm_message").asStringOrNull()
                    ?: "Confirm switching to $model?"
            }
            modelConfirmTokens.remove(tokenKey)
            _activeChatMeta.update {
                it.copy(
                    sessionId = sessionId,
                    model = res?.get("model").asStringOrNull() ?: model,
                    provider = provider,
                )
            }
            return@withContext null
        }

        val params = buildJsonObject {
            put("session_id", liveId)
            put("key", "model")
            put("value", "$model --provider $provider --session")
            if (confirmed) put("confirm_expensive_model", true)
            if (!profile.isNullOrBlank() && profile != "default") put("profile", profile)
        }
        val res = gatewayClient.rpc("config.set", params) as? JsonObject
        if (res?.get("confirm_required").asBooleanOrNull() == true) {
            return@withContext res?.get("confirm_message").asStringOrNull()
                ?: "Confirm switching to $model?"
        }
        _activeChatMeta.update {
            it.copy(sessionId = sessionId, model = model, provider = provider)
        }
        null
    }

    suspend fun switchChatReasoning(
        sessionId: String?,
        effort: String,
        profile: String? = null,
    ) = withContext(Dispatchers.IO) {
        if (sessionId == null) {
            _activeChatMeta.update { it.copy(sessionId = null, reasoning = effort) }
            return@withContext
        }
        val liveId = storedToLiveId[sessionId] ?: resumeForLiveId(sessionId, profile)
        val params = buildJsonObject {
            put("session_id", liveId)
            put("key", "reasoning")
            put("value", effort)
            if (!profile.isNullOrBlank() && profile != "default") put("profile", profile)
        }
        gatewayClient.rpc("config.set", params)
        _activeChatMeta.update { it.copy(sessionId = sessionId, reasoning = effort) }
    }

    suspend fun toggleChatYolo(
        sessionId: String?,
        enabled: Boolean,
        profile: String? = null,
    ) = withContext(Dispatchers.IO) {
        if (sessionId == null) {
            _activeChatMeta.update { it.copy(sessionId = null, yolo = enabled) }
            return@withContext
        }
        val liveId = storedToLiveId[sessionId] ?: resumeForLiveId(sessionId, profile)
        val params = buildJsonObject {
            put("session_id", liveId)
            put("key", "yolo")
            put("value", if (enabled) "on" else "off")
            if (!profile.isNullOrBlank() && profile != "default") put("profile", profile)
        }
        gatewayClient.rpc("config.set", params)
        _activeChatMeta.update { it.copy(sessionId = sessionId, yolo = enabled) }
    }

    suspend fun steerActiveTurn(
        sessionId: String,
        text: String,
        profile: String? = null,
    ) = withContext(Dispatchers.IO) {
        val liveId = storedToLiveId[sessionId] ?: sessionId
        val isCanonical = gatewayClient.sessionAuthority.value
        val params = buildJsonObject {
            put("session_id", liveId)
            put("text", text)
            if (!profile.isNullOrBlank() && profile != "default") put("profile", profile)
            if (isCanonical) {
                _streamingTurn.value?.executionGeneration?.let { put("execution_generation", it) }
            }
        }
        gatewayClient.rpc("session.steer", params)
    }

    suspend fun compressSession(
        sessionId: String,
        focus: String? = null,
        profile: String? = null,
    ) = withContext(Dispatchers.IO) {
        val liveId = storedToLiveId[sessionId] ?: resumeForLiveId(sessionId, profile)
        val isCanonical = gatewayClient.sessionAuthority.value
        if (isCanonical) {
            val snap = activeBaseUrl?.let { fetchMutationSnapshot(it, sessionId, profile) }
            val params = buildJsonObject {
                put("session_id", liveId)
                put("request_id", UUID.randomUUID().toString())
                put("operation", "compress")
                put(
                    "payload",
                    buildJsonObject {
                        if (!focus.isNullOrBlank()) put("focus", focus)
                    }
                )
                put("expected_revision", snap?.runtimeRevision ?: 0L)
                put("expected_generation", snap?.runtimeGeneration ?: 0L)
                if (!profile.isNullOrBlank() && profile != "default") put("profile", profile)
            }
            gatewayClient.rpc("session.mutate", params, timeoutMillis = 660_000L)
        } else {
            val params = buildJsonObject {
                put("session_id", liveId)
                if (!focus.isNullOrBlank()) put("focus_topic", focus)
                if (!profile.isNullOrBlank() && profile != "default") put("profile", profile)
            }
            gatewayClient.rpc("session.compress", params, timeoutMillis = 660_000L)
        }
        openSession(sessionId, profile)
    }

    fun observeMessages(sessionId: String): Flow<List<ChatMessageEntity>> =
        dao.observeMessages(sessionId)

    suspend fun refreshSessions(archived: Boolean = false) {
        val baseUrl = activeBaseUrl ?: return
        val archivedParam = if (archived) "only" else "exclude"
        val path = "/api/profiles/sessions?limit=200&offset=0&min_messages=1&archived=$archivedParam&order=recent&exclude_sources=cron,kanban,oneshot,tool"

        val parsed = runCatching {
            val raw = authClient.getString(baseUrl, path)
            ConduitJson.decodeFromString<SessionsListResponse>(raw).sessions
        }.getOrElse {
            val result = runCatching {
                gatewayClient.rpc(
                    method = "session.list",
                    params = buildJsonObject { put("limit", 200) },
                )
            }.getOrNull() ?: return
            runCatching {
                ConduitJson.decodeFromJsonElement<SessionsListResponse>(result).sessions
            }.getOrDefault(emptyList())
        }

        val entities = parsed
            .filter { it.resolvedId.isNotBlank() }
            .filterNot { it.source in EXCLUDED_SOURCES }
            .map { dto ->
                ChatSessionEntity(
                    id = dto.resolvedId,
                    title = dto.title?.takeIf { it.isNotBlank() } ?: "Untitled Chat",
                    preview = dto.preview.orEmpty(),
                    profile = dto.profile,
                    source = dto.source,
                    lastActiveMillis = dto.resolvedTimestampMillis,
                    pinned = dto.pinned.asFlexBoolean(),
                    unread = dto.unread.asFlexBoolean(),
                    archived = archived || dto.archived.asFlexBoolean(),
                    messageCount = dto.messageCount ?: 0,
                )
            }

        dao.clearSessionsByArchive(archived)
        dao.upsertSessions(entities)
    }

    suspend fun refreshBots() {
        val result = runCatching {
            gatewayClient.rpc(
                method = "profiles.list",
                params = buildJsonObject { put("include_sessions", true) },
            )
        }.getOrNull() ?: return

        val parsed = runCatching {
            ConduitJson.decodeFromJsonElement<ProfilesListResult>(result)
        }.getOrNull() ?: return

        val entities = parsed.profiles.mapIndexed { idx, dto ->
            val session = dto.canonicalSession ?: dto.lastSession
            val rawTs = session?.lastActive ?: 0.0
            val tsMillis = if (rawTs > 1_000_000_000_000.0) rawTs.toLong() else (rawTs * 1000.0).toLong()
            val botsMeta = dto.uiMeta?.get("hermes-bots") as? JsonObject
            val metaFace = (botsMeta?.get("face") as? JsonPrimitive)?.intOrNull
                ?: if (dto.isDefault) 0 else idx % 12
            val metaTitle = botsMeta?.get("title").asStringOrNull()
            BotProfileEntity(
                name = dto.name,
                displayName = metaTitle?.takeIf { it.isNotBlank() }
                    ?: dto.displayName?.takeIf { it.isNotBlank() }
                    ?: dto.name,
                description = dto.description.orEmpty(),
                model = dto.model,
                isDefault = dto.isDefault,
                canonicalSessionId = dto.canonicalSession?.resolvedId ?: dto.canonicalSession?.id,
                lastActiveMillis = tsMillis,
                faceIndex = metaFace,
            )
        }
        dao.clearBots()
        dao.upsertBots(entities)
    }

    suspend fun createBot(
        slugName: String,
        displayName: String,
        description: String,
        model: String? = null,
        provider: String? = null,
        faceIndex: Int = 0,
        avatarDataUrl: String? = null,
    ) = withContext(Dispatchers.IO) {
        val cleanSlug = slugName.trim().lowercase().replace(Regex("[^a-z0-9_-]"), "-")
            .trim('-').ifBlank { "bot-${System.currentTimeMillis() % 10000}" }

        val createParams = buildJsonObject {
            put("name", cleanSlug)
            if (description.isNotBlank()) put("description", description.trim())
            if (!model.isNullOrBlank()) put("model", model)
            if (!provider.isNullOrBlank()) put("provider", provider)
        }
        gatewayClient.rpc("profiles.create", createParams)

        if (!avatarDataUrl.isNullOrBlank()) {
            runCatching {
                gatewayClient.rpc(
                    "profiles.set_asset",
                    buildJsonObject {
                        put("name", cleanSlug)
                        put("asset", "avatar")
                        put("data", avatarDataUrl)
                    },
                )
            }
            botAvatarCache.remove(cleanSlug)
            missingBotAvatars.remove(cleanSlug)
        }

        val faceHex = io.github.hasid111.conduit.ui.components.StarterFaces.hexString(
            io.github.hasid111.conduit.ui.components.StarterFaces.at(faceIndex)
        )
        runCatching {
            gatewayClient.rpc(
                "profiles.configure",
                buildJsonObject {
                    put("name", cleanSlug)
                    put(
                        "ui_meta",
                        buildJsonObject {
                            put(
                                "hermes-bots",
                                buildJsonObject {
                                    if (displayName.isNotBlank()) put("title", displayName.trim())
                                    put("face", faceIndex)
                                    put("color", faceHex)
                                },
                            )
                        },
                    )
                },
            )
        }
        refreshBots()
    }

    suspend fun updateBot(
        botName: String,
        displayName: String,
        description: String,
        model: String? = null,
        provider: String? = null,
        faceIndex: Int? = null,
        avatarDataUrl: String? = null,
        removeAvatar: Boolean = false,
    ) = withContext(Dispatchers.IO) {
        if (!avatarDataUrl.isNullOrBlank()) {
            gatewayClient.rpc(
                "profiles.set_asset",
                buildJsonObject {
                    put("name", botName)
                    put("asset", "avatar")
                    put("data", avatarDataUrl)
                },
            )
            botAvatarCache.remove(botName)
            missingBotAvatars.remove(botName)
        } else if (removeAvatar) {
            runCatching {
                gatewayClient.rpc(
                    "profiles.delete_asset",
                    buildJsonObject {
                        put("name", botName)
                        put("asset", "avatar")
                    },
                )
            }
            botAvatarCache.remove(botName)
            missingBotAvatars += botName
        }

        val configParams = buildJsonObject {
            put("name", botName)
            put("description", description.trim())
            if (!model.isNullOrBlank()) put("model", model)
            if (!provider.isNullOrBlank()) put("provider", provider)
            put(
                "ui_meta",
                buildJsonObject {
                    put(
                        "hermes-bots",
                        buildJsonObject {
                            if (displayName.isNotBlank()) put("title", displayName.trim())
                            if (faceIndex != null) {
                                val faceHex = io.github.hasid111.conduit.ui.components.StarterFaces.hexString(
                                    io.github.hasid111.conduit.ui.components.StarterFaces.at(faceIndex)
                                )
                                put("face", faceIndex)
                                put("color", faceHex)
                            }
                        },
                    )
                },
            )
        }
        gatewayClient.rpc("profiles.configure", configParams)
        refreshBots()
    }

    suspend fun duplicateBot(bot: BotProfileEntity) = withContext(Dispatchers.IO) {
        val copyName = "${bot.name}-${(System.currentTimeMillis() % 1000)}"
        gatewayClient.rpc(
            "profiles.create",
            buildJsonObject {
                put("name", copyName)
                put("clone_from", bot.name)
                if (bot.description.isNotBlank()) put("description", bot.description)
            },
        )
        runCatching {
            val asset = gatewayClient.rpc(
                "profiles.get_asset",
                buildJsonObject {
                    put("name", bot.name)
                    put("asset", "avatar")
                },
            ) as? JsonObject
            val data = asset?.get("data").asStringOrNull()
            if (asset?.get("found").asBooleanOrNull() == true && !data.isNullOrBlank()) {
                gatewayClient.rpc(
                    "profiles.set_asset",
                    buildJsonObject {
                        put("name", copyName)
                        put("asset", "avatar")
                        put("data", data)
                    },
                )
            }
        }
        refreshBots()
    }

    suspend fun deleteBot(botName: String) = withContext(Dispatchers.IO) {
        gatewayClient.rpc(
            "profiles.delete",
            buildJsonObject { put("name", botName) },
        )
        botAvatarCache.remove(botName)
        missingBotAvatars.remove(botName)
        refreshBots()
    }

    suspend fun openSession(sessionId: String, profile: String? = null) = withContext(Dispatchers.IO) {
        val params = buildJsonObject {
            put("session_id", sessionId)
            put("cols", 96)
            put("source", "desktop")
            if (!profile.isNullOrBlank()) put("profile", profile)
        }
        openedSessionProfiles[sessionId] = profile.orEmpty()
        val result = runCatching {
            gatewayClient.rpc("session.resume", params)
        }.getOrNull() as? JsonObject ?: return@withContext

        val liveId = result["session_id"].asStringOrNull() ?: sessionId
        val storedId = result["stored_session_id"].asStringOrNull() ?: sessionId
        registerSessionMapping(storedId = storedId, liveId = liveId)
        if (storedId != sessionId) {
            registerSessionMapping(storedId = sessionId, liveId = liveId)
        }

        val messages = result["messages"] as? JsonArray
        if (messages != null) {
            val entities = messages.mapIndexedNotNull { index, element ->
                val obj = element as? JsonObject ?: return@mapIndexedNotNull null
                val role = obj["role"].asStringOrNull() ?: "assistant"
                val content = extractMessageContent(obj["content"])
                    .ifEmpty { extractMessageContent(obj["text"]) }
                val reasoning = obj["reasoning"].asStringOrNull()
                val toolName = obj["tool_name"].asStringOrNull()
                    ?: obj["name"].asStringOrNull()
                val rowId = obj["id"].asStringOrNull()
                    ?: obj["row_id"].asStringOrNull()
                    ?: "$sessionId-$index"
                ChatMessageEntity(
                    id = rowId,
                    sessionId = sessionId,
                    role = role,
                    content = content,
                    reasoning = reasoning,
                    toolName = toolName,
                    toolStatus = if (role == "tool") "done" else null,
                    timestampMillis = System.currentTimeMillis() - ((messages.size - index) * 1000L),
                    sortOrder = index,
                )
            }
            dao.clearMessagesForSession(sessionId)
            dao.upsertMessages(entities)
        }

        val isRunning = result["running"].asBooleanOrNull() == true
        val execGen = result["execution_generation"].asLongOrNull()
        val infoObj = result["info"] as? JsonObject
        val usageObj = infoObj?.get("usage") as? JsonObject
        _activeChatMeta.value = ActiveChatMeta(
            sessionId = sessionId,
            model = infoObj?.get("model").asStringOrNull(),
            provider = infoObj?.get("provider").asStringOrNull(),
            reasoning = infoObj?.get("reasoning_effort").asStringOrNull()
                ?: infoObj?.get("reasoning").asStringOrNull(),
            yolo = infoObj?.get("yolo").asBooleanOrNull() == true,
            contextPercent = extractContextPercent(usageObj),
            cwd = infoObj?.get("cwd").asStringOrNull(),
        )
        _streamingTurn.value = StreamingTurnState(
            sessionId = sessionId,
            isRunning = isRunning,
            executionGeneration = execGen,
        )
    }

    suspend fun sendMessage(
        sessionId: String?,
        text: String,
        profile: String? = null,
        attachments: List<PreparedAttachmentUpload> = emptyList(),
    ): String = withContext(Dispatchers.IO) {
        val (storedId, liveId) = if (sessionId == null) {
            createNewSession(profile = profile)
        } else {
            val existingLive = storedToLiveId[sessionId]
            if (existingLive != null) {
                sessionId to existingLive
            } else {
                val resumedLive = resumeForLiveId(sessionId = sessionId, profile = profile)
                sessionId to resumedLive
            }
        }

        val isCanonical = gatewayClient.sessionAuthority.value
        val attachedImageRefs = mutableListOf<Pair<String, String>>() // path to mime
        val attachedFileRefs = mutableListOf<String>()

        for (item in attachments) {
            val uploadTimeoutMs = maxOf(120_000L, (item.base64Content.length / 64L) + 15_000L)
            var uploadedAsImage = false
            if (item.isImage) {
                val imgParams = buildJsonObject {
                    put("session_id", liveId)
                    put("content_base64", item.base64Content)
                    put("filename", item.displayName)
                    if (!profile.isNullOrBlank()) put("profile", profile)
                }
                val imgRes = runCatching {
                    gatewayClient.rpc("image.attach_bytes", imgParams, timeoutMillis = uploadTimeoutMs)
                }
                val obj = imgRes.getOrNull() as? JsonObject
                val path = obj?.get("path").asStringOrNull()
                if (path != null) {
                    val mime = obj?.get("mime").asStringOrNull() ?: item.mimeType
                    attachedImageRefs += (path to mime)
                    uploadedAsImage = true
                }
            }
            if (!uploadedAsImage) {
                val fileParams = buildJsonObject {
                    put("session_id", liveId)
                    put("data_url", "data:${item.mimeType};base64,${item.base64Content}")
                    put("name", item.displayName)
                    put("path", "")
                    if (!profile.isNullOrBlank()) put("profile", profile)
                }
                val fileRes = gatewayClient.rpc("file.attach", fileParams, timeoutMillis = uploadTimeoutMs) as? JsonObject
                val refText = fileRes?.get("ref_text").asStringOrNull()
                    ?: fileRes?.get("path").asStringOrNull()?.let { "@file:$it" }
                if (!refText.isNullOrBlank()) {
                    attachedFileRefs += refText
                }
            }
        }

        val composedText = buildString {
            if (attachedFileRefs.isNotEmpty()) {
                append(attachedFileRefs.joinToString("\n"))
                if (text.isNotBlank()) append("\n\n")
            }
            append(text)
        }

        val optimisticDisplay = buildString {
            attachedImageRefs.forEach { (path, _) -> append("@image:$path\n") }
            append(composedText)
        }.trim()

        // Optimistically insert user message into Room cache under storedId
        dao.upsertMessages(
            listOf(
                ChatMessageEntity(
                    id = "local-${UUID.randomUUID()}",
                    sessionId = storedId,
                    role = "user",
                    content = optimisticDisplay.ifBlank { text },
                    timestampMillis = System.currentTimeMillis(),
                    sortOrder = Int.MAX_VALUE / 2,
                )
            )
        )

        val params = buildJsonObject {
            put("session_id", liveId)
            put("text", composedText)
            if (!profile.isNullOrBlank()) put("profile", profile)
            if (isCanonical) {
                put("submission_id", UUID.randomUUID().toString())
                if (attachedImageRefs.isNotEmpty()) {
                    put(
                        "attachments",
                        buildJsonArray {
                            attachedImageRefs.forEach { (path, mime) ->
                                add(
                                    buildJsonObject {
                                        put("path", path)
                                        put("mime", mime)
                                    }
                                )
                            }
                        }
                    )
                }
            }
        }

        try {
            gatewayClient.rpc("prompt.submit", params)
        } catch (t: Throwable) {
            if (!isCanonical && attachedImageRefs.isNotEmpty()) {
                attachedImageRefs.forEach { (path, _) ->
                    runCatching {
                        gatewayClient.rpc(
                            "image.detach",
                            buildJsonObject {
                                put("session_id", liveId)
                                put("path", path)
                                if (!profile.isNullOrBlank()) put("profile", profile)
                            },
                            timeoutMillis = 10_000L,
                        )
                    }
                }
            }
            throw t
        }

        _streamingTurn.value = StreamingTurnState(
            sessionId = storedId,
            isRunning = true,
            executionGeneration = _streamingTurn.value?.executionGeneration,
        )
        storedId
    }

    suspend fun loadHostImageBytes(path: String, profile: String? = null): ByteArray? =
        withContext(Dispatchers.IO) {
            val cacheKey = "${profile.orEmpty()}::$path"
            imageCache.get(cacheKey)?.let { return@withContext it }

            val baseUrl = activeBaseUrl ?: return@withContext null
            val encodedPath = URLEncoder.encode(path, StandardCharsets.UTF_8.name())
            val profileParam = if (!profile.isNullOrBlank()) {
                "&profile=${URLEncoder.encode(profile, StandardCharsets.UTF_8.name())}"
            } else {
                ""
            }
            val raw = runCatching {
                authClient.getString(baseUrl, "/api/fs/read-data-url?path=$encodedPath$profileParam")
            }.getOrNull() ?: return@withContext null

            val dataUrl = runCatching {
                ConduitJson.decodeFromString<ReadDataUrlResponse>(raw).dataUrl
            }.getOrNull() ?: return@withContext null

            val base64Part = dataUrl.substringAfter("base64,", "")
            if (base64Part.isBlank()) return@withContext null

            runCatching {
                val bytes = Base64.decode(base64Part, Base64.DEFAULT)
                if (bytes.isNotEmpty()) imageCache.put(cacheKey, bytes)
                bytes
            }.getOrNull()
        }

    suspend fun searchSessions(query: String): List<SearchResultDto> = withContext(Dispatchers.IO) {
        val baseUrl = activeBaseUrl ?: return@withContext emptyList()
        if (!serverSearchSupported || query.trim().length < 2) return@withContext emptyList()
        val encoded = URLEncoder.encode(query.trim(), StandardCharsets.UTF_8.name())
        val path = "/api/sessions/search?q=$encoded&limit=60&exclude_sources=kanban,oneshot,tool"
        runCatching {
            val raw = authClient.getString(baseUrl, path)
            ConduitJson.decodeFromString<SearchResultsResponse>(raw).results
        }.onFailure { err ->
            val msg = err.message.orEmpty()
            if (msg.contains("HTTP 404") || msg.contains("HTTP 405") || msg.contains("HTTP 410")) {
                serverSearchSupported = false
            }
        }.getOrDefault(emptyList())
    }

    suspend fun stopStreaming(sessionId: String, profile: String? = null) {
        val liveId = storedToLiveId[sessionId] ?: sessionId
        val isCanonical = gatewayClient.sessionAuthority.value
        val params = buildJsonObject {
            put("session_id", liveId)
            if (!profile.isNullOrBlank()) put("profile", profile)
            if (isCanonical) {
                _streamingTurn.value?.executionGeneration?.let { put("execution_generation", it) }
            }
        }
        runCatching { gatewayClient.rpc("session.interrupt", params) }
        _streamingTurn.update { current ->
            if (current?.sessionId == sessionId) current.copy(isRunning = false) else current
        }
    }

    suspend fun respondToApproval(item: PendingNeedsYouItem, choice: String) = withContext(Dispatchers.IO) {
        if (item.isPluginWaiting) {
            val baseUrl = activeBaseUrl ?: return@withContext
            val profileQuery = item.profile?.takeIf { it.isNotBlank() }?.let {
                "?profile=${URLEncoder.encode(it, StandardCharsets.UTF_8.name())}"
            }.orEmpty()
            val body = buildJsonObject {
                put("session_id", item.sessionId)
                put("choice", if (choice == "deny") "deny" else "once")
                item.commandSha?.let { put("command_sha", it) }
            }.toString()
            authClient.postJson(baseUrl, "/api/plugins/conduit_push/waiting/approval$profileQuery", body)
            _pendingNeedsYou.update { list -> list.filterNot { it.id == item.id } }
            return@withContext
        }

        val liveId = storedToLiveId[item.sessionId] ?: item.sessionId
        if (item.isCanonicalAuthority) {
            val params = buildJsonObject {
                put("session_id", liveId)
                put("prompt_id", item.id)
                put("choice", choice)
                item.executionGeneration?.let { put("execution_generation", it) }
            }
            gatewayClient.rpc("approval.respond", params, timeoutMillis = 300_000L)
        } else {
            val reqId = item.serverRequestId ?: item.id
            gatewayClient.replyToServerRequest(
                requestId = reqId,
                result = buildJsonObject { put("choice", choice) },
            )
        }
        _pendingNeedsYou.update { list -> list.filterNot { it.id == item.id } }
    }

    suspend fun answerClarifyQuestion(
        item: PendingNeedsYouItem,
        questionId: String,
        answer: String?,
    ) = withContext(Dispatchers.IO) {
        if (item.isPluginWaiting) {
            val baseUrl = activeBaseUrl ?: return@withContext
            val profileQuery = item.profile?.takeIf { it.isNotBlank() }?.let {
                "?profile=${URLEncoder.encode(it, StandardCharsets.UTF_8.name())}"
            }.orEmpty()
            val body = buildJsonObject {
                put("request_id", item.serverRequestId ?: item.id)
                put("question_id", questionId)
                if (answer == null) put("answer", kotlinx.serialization.json.JsonNull) else put("answer", answer)
            }.toString()
            authClient.postJson(baseUrl, "/api/plugins/conduit_push/waiting/answer$profileQuery", body)
            markClarifyQuestionLocked(item.id, questionId, answer ?: "(skipped)")
            return@withContext
        }

        val liveId = storedToLiveId[item.sessionId] ?: item.sessionId
        if (item.isCanonicalAuthority) {
            val params = buildJsonObject {
                put("session_id", liveId)
                put("prompt_id", item.id)
                put("answer", answer.orEmpty())
                item.executionGeneration?.let { put("execution_generation", it) }
            }
            gatewayClient.rpc("clarify.respond", params)
            _pendingNeedsYou.update { list -> list.filterNot { it.id == item.id } }
        } else {
            val reqId = item.serverRequestId ?: item.id
            val result = gatewayClient.rpc(
                method = "clarify.lock",
                params = buildJsonObject {
                    put("request_id", reqId)
                    put("question_id", questionId)
                    if (answer == null) put("answer", kotlinx.serialization.json.JsonNull) else put("answer", answer)
                },
            ) as? JsonObject
            val remaining = result?.get("remaining").asStringList()
            val status = result?.get("status").asStringOrNull()
            if (status == "expired" || remaining.isEmpty()) {
                _pendingNeedsYou.update { list -> list.filterNot { it.id == item.id } }
            } else {
                markClarifyQuestionLocked(item.id, questionId, answer ?: "(skipped)")
            }
        }
    }

    suspend fun skipAllClarify(item: PendingNeedsYouItem) = withContext(Dispatchers.IO) {
        if (item.isCanonicalAuthority) {
            answerClarifyQuestion(item, item.questions.firstOrNull()?.qid ?: "0", "")
        } else if (!item.isPluginWaiting) {
            val reqId = item.serverRequestId ?: item.id
            gatewayClient.replyToServerRequest(reqId, JsonObject(emptyMap()))
            _pendingNeedsYou.update { list -> list.filterNot { it.id == item.id } }
        } else {
            item.questions.filter { it.lockedAnswer == null }.forEach { q ->
                runCatching { answerClarifyQuestion(item, q.qid, null) }
            }
            _pendingNeedsYou.update { list -> list.filterNot { it.id == item.id } }
        }
    }

    private fun markClarifyQuestionLocked(itemId: String, qid: String, answerDisplay: String) {
        _pendingNeedsYou.update { list ->
            list.mapNotNull { current ->
                if (current.id != itemId) {
                    current
                } else {
                    val updatedQuestions = current.questions.map { q ->
                        if (q.qid == qid) q.copy(lockedAnswer = answerDisplay) else q
                    }
                    if (updatedQuestions.isNotEmpty() && updatedQuestions.all { it.lockedAnswer != null }) {
                        null
                    } else {
                        current.copy(questions = updatedQuestions)
                    }
                }
            }
        }
    }

    suspend fun loadBotAvatarBytes(profileName: String): ByteArray? = withContext(Dispatchers.IO) {
        if (profileName.isBlank() || profileName in missingBotAvatars) return@withContext null
        botAvatarCache[profileName]?.let { return@withContext it }

        val result = runCatching {
            gatewayClient.rpc(
                method = "profiles.get_asset",
                params = buildJsonObject {
                    put("name", profileName)
                    put("asset", "avatar")
                },
                timeoutMillis = 15_000L,
            )
        }.getOrNull() as? JsonObject ?: return@withContext null

        if (result["found"].asBooleanOrNull() != true) {
            missingBotAvatars += profileName
            return@withContext null
        }

        val rawData = result["data"].asStringOrNull() ?: return@withContext null
        val base64Part = rawData.substringAfter("base64,", rawData)
        runCatching {
            val bytes = Base64.decode(base64Part, Base64.DEFAULT)
            if (bytes.isNotEmpty()) botAvatarCache[profileName] = bytes
            bytes
        }.getOrNull()
    }

    suspend fun refreshPluginWaiting() = withContext(Dispatchers.IO) {
        val baseUrl = activeBaseUrl ?: return@withContext
        if (!pluginWaitingSupported) return@withContext

        val raw = runCatching {
            authClient.getString(baseUrl, "/api/plugins/conduit_push/waiting")
        }.onFailure { err ->
            if (err.message.orEmpty().contains("HTTP 404")) {
                pluginWaitingSupported = false
            }
        }.getOrNull() ?: return@withContext

        val parsed = runCatching {
            ConduitJson.decodeFromString<WaitingListResponse>(raw)
        }.getOrNull() ?: return@withContext
        if (!parsed.ok) return@withContext

        val pluginItems = parsed.waiting.mapNotNull { w ->
            val sid = w.sessionIds.firstOrNull() ?: return@mapNotNull null
            when (w.kind) {
                "approval" -> PendingNeedsYouItem(
                    id = "plugin-${w.id}",
                    sessionId = sid,
                    kind = NeedsYouKind.Approval,
                    title = w.title?.takeIf { it.isNotBlank() } ?: "Approval needed",
                    summary = w.summary ?: "Hermes wants to run a command",
                    command = w.decision?.command,
                    choices = listOf("once", "deny"),
                    isPluginWaiting = true,
                    commandSha = w.decision?.commandSha,
                )

                "question" -> {
                    val qs = w.decision?.questions?.map { q ->
                        ClarifyQuestion(
                            qid = q.qid,
                            question = q.question,
                            choices = q.choices,
                            multiSelect = q.multiSelect,
                        )
                    }.orEmpty().ifEmpty {
                        listOf(ClarifyQuestion(qid = "0", question = w.summary ?: "Hermes has a question"))
                    }
                    PendingNeedsYouItem(
                        id = "plugin-${w.id}",
                        sessionId = sid,
                        kind = NeedsYouKind.Clarify,
                        title = w.title?.takeIf { it.isNotBlank() } ?: "Question from Hermes",
                        summary = qs.first().question,
                        questions = qs,
                        serverRequestId = w.decision?.requestId ?: w.id,
                        isPluginWaiting = true,
                    )
                }

                else -> null
            }
        }

        _pendingNeedsYou.update { existing ->
            val liveItems = existing.filterNot { it.isPluginWaiting }
            val liveSessionIds = liveItems.map { it.sessionId }.toSet()
            val dedupedPlugin = pluginItems.filterNot { it.sessionId in liveSessionIds }
            liveItems + dedupedPlugin
        }
    }

    suspend fun refreshGroups() = withContext(Dispatchers.IO) {
        val capsRes = runCatching {
            gatewayClient.rpc("groups.capabilities", JsonObject(emptyMap()), timeoutMillis = 15_000L)
        }.getOrNull() ?: run {
            _groupsSupported.value = false
            return@withContext
        }

        val caps = runCatching {
            ConduitJson.decodeFromJsonElement<GroupsCapabilitiesDto>(capsRes)
        }.getOrNull()
        val supported = caps?.isSupported == true
        _groupsSupported.value = supported
        if (!supported) return@withContext

        val rooms = mutableListOf<GroupRoomDto>()
        var offset: Int? = null
        for (pageIndex in 0 until 10) {
            val params = buildJsonObject {
                put("include_disbanded", false)
                offset?.let { put("offset", it) }
            }
            val listRes = runCatching {
                gatewayClient.rpc("groups.list", params, timeoutMillis = 15_000L)
            }.getOrNull() ?: break
            val page = runCatching {
                ConduitJson.decodeFromJsonElement<GroupsListResultDto>(listRes)
            }.getOrNull() ?: break
            rooms += page.rooms
            offset = page.nextOffset
            if (offset == null) break
        }
        _groupRooms.value = rooms
            .distinctBy { it.roomId }
            .sortedByDescending { it.updatedAt ?: it.createdAt ?: 0.0 }
    }

    suspend fun createGroupRoom(name: String, selectedBots: List<BotProfileEntity>): GroupRoomDto =
        withContext(Dispatchers.IO) {
            require(selectedBots.size in 2..6) { "Group rooms require 2 to 6 bots." }
            val usedHandles = mutableSetOf<String>()
            val membersJson = buildJsonArray {
                selectedBots.forEach { bot ->
                    val baseHandle = if (bot.isDefault || bot.name == "default") "hermes" else bot.name.lowercase()
                    var handle = baseHandle
                    var suffix = 2
                    while (handle in usedHandles) {
                        handle = "$baseHandle$suffix"
                        suffix++
                    }
                    usedHandles += handle
                    add(
                        buildJsonObject {
                            put("member_id", bot.name)
                            put("profile", bot.name)
                            put("handle", handle)
                            put("display_name", bot.displayName)
                        }
                    )
                }
            }
            val params = buildJsonObject {
                put("room_id", UUID.randomUUID().toString())
                put("name", name.trim())
                put("members", membersJson)
            }
            val res = gatewayClient.rpc("groups.create", params) as? JsonObject
                ?: throw IOException("Failed to create group room")
            val roomObj = res["room"] ?: throw IOException("groups.create missing room")
            val room = ConduitJson.decodeFromJsonElement<GroupRoomDto>(roomObj)
            refreshGroups()
            room
        }

    suspend fun openGroupRoom(roomId: String) = withContext(Dispatchers.IO) {
        val room = _groupRooms.value.firstOrNull { it.roomId == roomId }
        val stateRes = runCatching {
            gatewayClient.rpc(
                "groups.state",
                buildJsonObject {
                    put("room_id", roomId)
                    put("include_disbanded", true)
                },
            )
        }.getOrNull() as? JsonObject

        val resolvedRoom = stateRes?.get("room")?.let {
            runCatching { ConduitJson.decodeFromJsonElement<GroupRoomDto>(it) }.getOrNull()
        } ?: room ?: return@withContext

        val memberById = resolvedRoom.members.associateBy { it.memberId }
        val messages = mutableListOf<GroupChatMessage>()
        var cursor = 0L

        for (pageIndex in 0 until 10) {
            val logRes = runCatching {
                gatewayClient.rpc(
                    "groups.log",
                    buildJsonObject {
                        put("room_id", roomId)
                        put("since_seq", cursor)
                        put("limit", 200)
                    },
                )
            }.getOrNull() as? JsonObject ?: break

            val events = logRes["events"] as? JsonArray ?: break
            events.forEach { el ->
                val ev = el as? JsonObject ?: return@forEach
                val kind = ev["kind"].asStringOrNull() ?: return@forEach
                val eventId = ev["event_id"].asStringOrNull() ?: UUID.randomUUID().toString()
                val seq = ev["seq"].asLongOrNull() ?: 0L
                val payload = ev["payload"] as? JsonObject ?: JsonObject(emptyMap())
                val actor = ev["actor"] as? JsonObject

                when (kind) {
                    "message.user" -> {
                        val text = payload["text"].asStringOrNull().orEmpty()
                        if (text.isNotBlank()) {
                            messages += GroupChatMessage(
                                eventId = eventId,
                                seq = seq,
                                senderName = "You",
                                senderProfile = null,
                                text = text,
                                isUser = true,
                            )
                        }
                    }

                    "message.member" -> {
                        val text = payload["text"].asStringOrNull().orEmpty()
                        val memberId = payload["member_id"].asStringOrNull() ?: actor?.get("id").asStringOrNull()
                        val member = memberId?.let { memberById[it] }
                        val senderName = actor?.get("display_name").asStringOrNull()
                            ?: member?.displayName
                            ?: member?.profile
                            ?: "Bot"
                        val senderProfile = actor?.get("profile").asStringOrNull() ?: member?.profile
                        if (text.isNotBlank()) {
                            messages += GroupChatMessage(
                                eventId = eventId,
                                seq = seq,
                                senderName = senderName,
                                senderProfile = senderProfile,
                                text = text,
                                isUser = false,
                            )
                        }
                    }

                    "turn.failed" -> {
                        val err = payload["error"].asStringOrNull() ?: "Turn failed"
                        messages += GroupChatMessage(
                            eventId = eventId,
                            seq = seq,
                            senderName = "System",
                            senderProfile = null,
                            text = err,
                            isUser = false,
                            isError = true,
                        )
                    }
                }
            }

            val nextCursor = logRes["cursor"].asLongOrNull() ?: cursor
            val hasMore = logRes["has_more"].asBooleanOrNull() == true
            if (nextCursor > cursor) cursor = nextCursor
            if (!hasMore || events.isEmpty()) break
        }

        val driver = stateRes?.get("driver_status") as? JsonObject
        val isRunning = driver?.get("running").asBooleanOrNull() == true ||
            driver?.get("working").asBooleanOrNull() == true
        val activeNames = (driver?.get("member_activity") as? JsonArray)
            ?.mapNotNull { el ->
                val obj = el as? JsonObject ?: return@mapNotNull null
                val mid = obj["member_id"].asStringOrNull() ?: return@mapNotNull null
                val status = obj["status"].asStringOrNull() ?: ""
                if (status == "running" || status == "queued") {
                    memberById[mid]?.displayName ?: mid
                } else {
                    null
                }
            }.orEmpty()

        val pendingApprovals = (driver?.get("pending_actions") as? JsonArray)
            ?.mapNotNull { el ->
                val obj = el as? JsonObject ?: return@mapNotNull null
                if (obj["kind"].asStringOrNull() != "approval") return@mapNotNull null
                val approval = obj["approval"] as? JsonObject ?: return@mapNotNull null
                GroupPendingApproval(
                    requestId = obj["request_id"].asStringOrNull() ?: return@mapNotNull null,
                    memberId = obj["member_id"].asStringOrNull() ?: return@mapNotNull null,
                    taskId = obj["task_id"].asStringOrNull() ?: return@mapNotNull null,
                    executionGeneration = obj["execution_generation"].asLongOrNull() ?: 0L,
                    command = approval["command"].asStringOrNull(),
                    description = approval["description"].asStringOrNull() ?: "Approval needed",
                    choices = approval["choices"].asStringList().ifEmpty { listOf("once", "deny") },
                )
            }.orEmpty()

        _activeGroupRoom.value = GroupRoomDetailState(
            room = resolvedRoom,
            messages = messages.distinctBy { it.eventId },
            activeMemberNames = activeNames,
            isRunning = isRunning,
            pendingApprovals = pendingApprovals,
            lastCursor = cursor,
        )
    }

    suspend fun sendGroupMessage(roomId: String, text: String) = withContext(Dispatchers.IO) {
        val eventId = UUID.randomUUID().toString()
        val params = buildJsonObject {
            put("room_id", roomId)
            put("event_id", eventId)
            put(
                "payload",
                buildJsonObject {
                    put("text", text)
                    put("thread_id", eventId)
                }
            )
        }
        gatewayClient.rpc("groups.send", params)
        openGroupRoom(roomId)
    }

    suspend fun stopGroupRoom(roomId: String) = withContext(Dispatchers.IO) {
        runCatching {
            gatewayClient.rpc("groups.stop", buildJsonObject { put("room_id", roomId) })
        }
        openGroupRoom(roomId)
    }

    suspend fun approveGroupAction(roomId: String, approval: GroupPendingApproval, choice: String) =
        withContext(Dispatchers.IO) {
            gatewayClient.rpc(
                "groups.approve",
                buildJsonObject {
                    put("room_id", roomId)
                    put("member_id", approval.memberId)
                    put("task_id", approval.taskId)
                    put("execution_generation", approval.executionGeneration)
                    put("choice", if (choice == "deny") "deny" else "once")
                    put("request_id", approval.requestId)
                },
            )
            openGroupRoom(roomId)
        }

    suspend fun setSessionArchived(sessionId: String, archived: Boolean, profile: String? = null) =
        withContext(Dispatchers.IO) {
            patchSessionWithSnapshot(sessionId, profile) { put("archived", archived) }
            refreshSessions(archived = false)
            refreshSessions(archived = true)
        }

    suspend fun togglePinSession(sessionId: String, pinned: Boolean, profile: String? = null) =
        withContext(Dispatchers.IO) {
            patchSessionWithSnapshot(sessionId, profile) { put("pinned", pinned) }
            refreshSessions(archived = false)
        }

    suspend fun renameSession(sessionId: String, newTitle: String, profile: String? = null) =
        withContext(Dispatchers.IO) {
            patchSessionWithSnapshot(sessionId, profile) { put("title", newTitle.trim()) }
            refreshSessions(archived = false)
            refreshSessions(archived = true)
        }

    suspend fun deleteSession(sessionId: String, profile: String? = null) =
        withContext(Dispatchers.IO) {
            val baseUrl = activeBaseUrl ?: return@withContext
            val snap = fetchMutationSnapshot(baseUrl, sessionId, profile)
            val queryParts = mutableListOf<String>()
            if (!profile.isNullOrBlank()) {
                queryParts += "profile=${URLEncoder.encode(profile, StandardCharsets.UTF_8.name())}"
            }
            snap?.runtimeRevision?.takeIf { it >= 0 }?.let { rev ->
                queryParts += "request_id=${UUID.randomUUID()}"
                queryParts += "expected_revision=$rev"
                snap.runtimeGeneration?.let { gen -> queryParts += "expected_generation=$gen" }
            }
            val qs = if (queryParts.isNotEmpty()) "?${queryParts.joinToString("&")}" else ""
            runCatching { authClient.delete(baseUrl, "/api/sessions/$sessionId$qs") }
            dao.clearMessagesForSession(sessionId)
            refreshSessions(archived = false)
            refreshSessions(archived = true)
        }

    private suspend fun patchSessionWithSnapshot(
        sessionId: String,
        profile: String?,
        fields: kotlinx.serialization.json.JsonObjectBuilder.() -> Unit,
    ) {
        val baseUrl = activeBaseUrl ?: return
        val profileQuery = if (!profile.isNullOrBlank()) {
            "?profile=${URLEncoder.encode(profile, StandardCharsets.UTF_8.name())}"
        } else {
            ""
        }
        repeat(2) { attempt ->
            val snap = fetchMutationSnapshot(baseUrl, sessionId, profile)
            val body = buildJsonObject {
                fields()
                if (!profile.isNullOrBlank()) put("profile", profile)
                snap?.runtimeRevision?.takeIf { it >= 0 }?.let { rev ->
                    put("request_id", UUID.randomUUID().toString())
                    put("expected_revision", rev)
                    snap.runtimeGeneration?.let { gen -> put("expected_generation", gen) }
                }
            }.toString()
            val result = runCatching {
                authClient.patchJson(baseUrl, "/api/sessions/$sessionId$profileQuery", body)
            }
            if (result.isSuccess) return
            val errMsg = result.exceptionOrNull()?.message.orEmpty()
            if (attempt > 0 || !errMsg.contains("HTTP 409")) return
        }
    }

    private suspend fun fetchMutationSnapshot(
        baseUrl: String,
        sessionId: String,
        profile: String?,
    ): MutationSnapshotDto? {
        val profileQuery = if (!profile.isNullOrBlank()) {
            "?profile=${URLEncoder.encode(profile, StandardCharsets.UTF_8.name())}"
        } else {
            ""
        }
        return runCatching {
            val raw = authClient.getString(baseUrl, "/api/sessions/$sessionId/mutation-snapshot$profileQuery")
            ConduitJson.decodeFromString<MutationSnapshotDto>(raw)
        }.getOrNull()
    }

    private suspend fun createNewSession(profile: String?): Pair<String, String> {
        val isCanonical = gatewayClient.sessionAuthority.value
        val draftMeta = _activeChatMeta.value.takeIf { it.sessionId == null }
        val params = buildJsonObject {
            put("source", if (isCanonical) "gui" else "desktop")
            if (!isCanonical) put("cols", 96)
            if (!profile.isNullOrBlank()) put("profile", profile)
            draftMeta?.model?.let { put("model", it) }
            draftMeta?.provider?.let { put("provider", it) }
            draftMeta?.reasoning?.let {
                put(if (isCanonical) "reasoning" else "reasoning_effort", it)
            }
            if (draftMeta?.yolo == true) put("yolo", true)
        }
        val result = gatewayClient.rpc("session.create", params) as? JsonObject
            ?: throw IOException("Hermes did not return a valid session from session.create")
        val liveId = result["session_id"].asStringOrNull()
            ?: throw IOException("Hermes session.create response missing session_id")
        val storedId = result["stored_session_id"].asStringOrNull() ?: liveId
        registerSessionMapping(storedId = storedId, liveId = liveId)
        return storedId to liveId
    }

    private suspend fun resumeForLiveId(sessionId: String, profile: String?): String {
        val params = buildJsonObject {
            put("session_id", sessionId)
            put("cols", 96)
            put("source", "desktop")
            put("omit_messages", true)
            if (!profile.isNullOrBlank()) put("profile", profile)
        }
        val result = gatewayClient.rpc("session.resume", params) as? JsonObject
        val liveId = result?.get("session_id").asStringOrNull() ?: sessionId
        registerSessionMapping(storedId = sessionId, liveId = liveId)
        return liveId
    }

    private fun reattachOpenSessions() {
        val targets = sessionsToReattach(
            opened = openedSessionProfiles.keys.toSet(),
            visible = ActiveChatTracker.openSessionIds,
            runningSessionId = _streamingTurn.value?.takeIf { it.isRunning }?.sessionId,
        )
        if (targets.isEmpty()) return
        scope.launch {
            for (sid in targets) {
                val profile = openedSessionProfiles[sid]?.takeIf { it.isNotEmpty() }
                runCatching { openSession(sid, profile) }
            }
        }
    }

    private fun registerSessionMapping(storedId: String, liveId: String) {
        storedToLiveId[storedId] = liveId
        liveToStoredId[liveId] = storedId
    }

    private fun resolveStoredId(liveOrStoredId: String): String =
        liveToStoredId[liveOrStoredId] ?: liveOrStoredId

    private suspend fun handleGatewayEvent(event: GatewayEventEnvelope) {
        when (event.type) {
            "gateway.ready" -> {
                storedToLiveId.clear()
                liveToStoredId.clear()
                reattachOpenSessions()
                refreshSessions(archived = false)
                refreshBots()
                refreshGroups()
                refreshPluginWaiting()
                refreshModelOptions()
                refreshHostDiagnostics()
            }

            "session.info", "session.usage" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                val info = (event.payload["info"] as? JsonObject) ?: event.payload
                val usage = (info["usage"] as? JsonObject) ?: event.payload
                val model = info["model"].asStringOrNull()
                val provider = info["provider"].asStringOrNull()
                val reasoning = info["reasoning_effort"].asStringOrNull() ?: info["reasoning"].asStringOrNull()
                val yolo = info["yolo"].asBooleanOrNull()
                val ctxPct = extractContextPercent(usage)
                if (model != null || provider != null || reasoning != null || yolo != null || ctxPct != null) {
                    _activeChatMeta.update { current ->
                        if (current.sessionId == sid || current.sessionId == null) {
                            current.copy(
                                sessionId = sid,
                                model = model ?: current.model,
                                provider = provider ?: current.provider,
                                reasoning = reasoning ?: current.reasoning,
                                yolo = yolo ?: current.yolo,
                                contextPercent = ctxPct ?: current.contextPercent,
                            )
                        } else {
                            current
                        }
                    }
                }
            }

            "sessions.changed", "session.title" -> {
                refreshSessions(archived = false)
            }

            "profiles.changed" -> {
                refreshBots()
            }

            "groups.changed" -> {
                refreshGroups()
                val activeRoomId = _activeGroupRoom.value?.room?.roomId
                if (activeRoomId != null) {
                    openGroupRoom(activeRoomId)
                }
            }

            "message.start" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                _streamingTurn.value = StreamingTurnState(
                    sessionId = sid,
                    isRunning = true,
                    executionGeneration = event.executionGeneration,
                )
            }

            "message.delta" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                val chunk = event.payload["text"].asStringOrNull()
                _streamingTurn.update { current ->
                    val base = if (current?.sessionId == sid) current else StreamingTurnState(sid, isRunning = true)
                    if (chunk == null) {
                        base
                    } else {
                        base.copy(isRunning = true, assistantBuffer = base.assistantBuffer + chunk)
                    }
                }
            }

            "reasoning.delta", "reasoning.available" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                val chunk = event.payload["text"].asStringOrNull().orEmpty()
                _streamingTurn.update { current ->
                    val base = if (current?.sessionId == sid) current else StreamingTurnState(sid, isRunning = true)
                    base.copy(reasoningBuffer = base.reasoningBuffer + chunk)
                }
            }

            "thinking.delta" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                val statusLine = event.payload["text"].asStringOrNull()
                _streamingTurn.update { current ->
                    if (current?.sessionId == sid) current.copy(waitStatusLine = statusLine) else current
                }
            }

            "tool.start" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                val name = event.payload["name"].asStringOrNull() ?: "tool"
                _streamingTurn.update { current ->
                    val base = if (current?.sessionId == sid) current else StreamingTurnState(sid, isRunning = true)
                    base.copy(activeToolName = name)
                }
            }

            "tool.complete" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                _streamingTurn.update { current ->
                    if (current?.sessionId == sid) current.copy(activeToolName = null) else current
                }
            }

            "message.complete", "message.interrupted", "session.interrupted" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                val finalText = event.payload["text"].asStringOrNull()?.takeIf { it.isNotBlank() }
                    ?: _streamingTurn.value?.takeIf { it.sessionId == sid }?.assistantBuffer
                val reasoning = event.payload["reasoning"].asStringOrNull()?.takeIf { it.isNotBlank() }
                    ?: _streamingTurn.value?.takeIf { it.sessionId == sid }?.reasoningBuffer?.takeIf { it.isNotBlank() }

                if (!finalText.isNullOrBlank()) {
                    dao.upsertMessages(
                        listOf(
                            ChatMessageEntity(
                                id = "assistant-${UUID.randomUUID()}",
                                sessionId = sid,
                                role = "assistant",
                                content = finalText,
                                reasoning = reasoning,
                                timestampMillis = System.currentTimeMillis(),
                                sortOrder = Int.MAX_VALUE / 2 + 1,
                            )
                        )
                    )
                }
                _streamingTurn.update { current ->
                    if (current?.sessionId == sid) {
                        current.copy(isRunning = false, assistantBuffer = "", reasoningBuffer = "", activeToolName = null, waitStatusLine = null)
                    } else {
                        current
                    }
                }
                refreshSessions(archived = false)
            }

            "approval.request" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                val promptId = event.payload["prompt_id"].asStringOrNull() ?: return
                val choices = event.payload["choices"].asStringList()
                    .takeIf { it.isNotEmpty() }
                    ?: listOf("once", "session", "always", "deny")
                val item = PendingNeedsYouItem(
                    id = promptId,
                    sessionId = sid,
                    kind = NeedsYouKind.Approval,
                    title = "Approval needed",
                    summary = event.payload["description"].asStringOrNull() ?: "Hermes wants to run a command",
                    command = event.payload["command"].asStringOrNull(),
                    choices = choices,
                    isCanonicalAuthority = true,
                    executionGeneration = event.payload["execution_generation"].asLongOrNull()
                        ?: event.executionGeneration,
                )
                addPendingNeedsYou(item)
            }

            "clarify.request" -> {
                val rawSid = event.sessionId ?: return
                val sid = resolveStoredId(rawSid)
                val promptId = event.payload["prompt_id"].asStringOrNull() ?: return
                val choices = event.payload["choices"].asStringList()
                val questionText = event.payload["question"].asStringOrNull() ?: "Hermes has a question"
                val multiSelect = event.payload["multi_select"].asBooleanOrNull() == true
                val item = PendingNeedsYouItem(
                    id = promptId,
                    sessionId = sid,
                    kind = NeedsYouKind.Clarify,
                    title = "Question from Hermes",
                    summary = questionText,
                    choices = choices,
                    questions = listOf(
                        ClarifyQuestion(
                            qid = promptId,
                            question = questionText,
                            choices = choices,
                            multiSelect = multiSelect,
                        )
                    ),
                    isCanonicalAuthority = true,
                    executionGeneration = event.payload["execution_generation"].asLongOrNull()
                        ?: event.executionGeneration,
                )
                addPendingNeedsYou(item)
            }

            "approval.settled", "clarify.settled" -> {
                val promptId = event.payload["prompt_id"].asStringOrNull() ?: return
                _pendingNeedsYou.update { list -> list.filterNot { it.id == promptId } }
            }

            "request.cancel" -> {
                val reqId = event.payload["id"].asStringOrNull() ?: return
                _pendingNeedsYou.update { list -> list.filterNot { it.id == reqId || it.serverRequestId == reqId } }
            }
        }
    }

    private fun handleClassicServerRequest(req: ClassicServerRequest) {
        val rawSid = req.params["session_id"].asStringOrNull() ?: return
        val sid = resolveStoredId(rawSid)
        when (req.method) {
            "approval" -> {
                val choices = req.params["choices"].asStringList()
                    .takeIf { it.isNotEmpty() }
                    ?: listOf("once", "session", "always", "deny")
                addPendingNeedsYou(
                    PendingNeedsYouItem(
                        id = req.id,
                        sessionId = sid,
                        kind = NeedsYouKind.Approval,
                        title = "Approval needed",
                        summary = req.params["description"].asStringOrNull()
                            ?: "Hermes wants to run a command",
                        command = req.params["command"].asStringOrNull(),
                        choices = choices,
                        isCanonicalAuthority = false,
                        serverRequestId = req.id,
                    )
                )
            }

            "clarify" -> {
                val parsedQuestions = parseClassicClarifyQuestions(req.params)
                val firstQuestion = parsedQuestions.firstOrNull()
                addPendingNeedsYou(
                    PendingNeedsYouItem(
                        id = req.id,
                        sessionId = sid,
                        kind = NeedsYouKind.Clarify,
                        title = if (parsedQuestions.size > 1) "${parsedQuestions.size} questions from Hermes" else "Question from Hermes",
                        summary = firstQuestion?.question ?: "Hermes has a question",
                        choices = firstQuestion?.choices.orEmpty(),
                        questions = parsedQuestions.ifEmpty {
                            listOf(ClarifyQuestion(qid = "0", question = "Hermes has a question"))
                        },
                        isCanonicalAuthority = false,
                        serverRequestId = req.id,
                    )
                )
            }
        }
    }

    private fun addPendingNeedsYou(item: PendingNeedsYouItem) {
        _pendingNeedsYou.update { existing ->
            existing.filterNot { it.id == item.id } + item
        }
    }

    companion object {
        private val EXCLUDED_SOURCES = setOf("cron", "kanban", "oneshot", "tool")

        internal fun extractContextPercent(usage: JsonObject?): Int? {
            if (usage == null) return null
            usage["context_percent"]?.let { el ->
                (el as? JsonPrimitive)?.contentOrNull?.toDoubleOrNull()?.let { return it.toInt().coerceIn(0, 100) }
            }
            val prompt = usage["prompt_tokens"].asLongOrNull() ?: usage["input_tokens"].asLongOrNull()
            val limit = usage["context_limit"].asLongOrNull() ?: usage["max_tokens"].asLongOrNull()
            if (prompt != null && limit != null && limit > 0L) {
                return ((prompt.toDouble() / limit.toDouble()) * 100.0).toInt().coerceIn(0, 100)
            }
            return null
        }

        internal fun parseClassicClarifyQuestions(params: JsonObject): List<ClarifyQuestion> {
            val answersObj = params["answers"] as? JsonObject
            val rawQuestions = params["questions"] as? JsonArray ?: return emptyList()
            return rawQuestions.mapIndexedNotNull { index, el ->
                val obj = el as? JsonObject ?: return@mapIndexedNotNull null
                val qid = obj["qid"].asStringOrNull() ?: index.toString()
                val text = obj["question"].asStringOrNull() ?: return@mapIndexedNotNull null
                val locked = answersObj?.get(qid)?.let { ans ->
                    when (ans) {
                        is JsonPrimitive -> ans.contentOrNull
                        is JsonArray -> ans.asStringList().joinToString(", ")
                        else -> null
                    }
                }
                ClarifyQuestion(
                    qid = qid,
                    question = text,
                    choices = obj["choices"].asStringList(),
                    multiSelect = obj["multi_select"].asBooleanOrNull() == true,
                    lockedAnswer = locked,
                )
            }
        }

        internal fun extractMessageContent(element: JsonElement?): String = when (element) {
            null -> ""
            is JsonPrimitive -> element.contentOrNull.orEmpty()
            is JsonArray -> element.mapNotNull { part ->
                when (part) {
                    is JsonPrimitive -> part.contentOrNull
                    is JsonObject -> part["text"].asStringOrNull() ?: part["content"].asStringOrNull()
                    else -> null
                }
            }.joinToString("\n")
            is JsonObject -> element["text"].asStringOrNull() ?: element["content"].asStringOrNull() ?: ""
        }
    }
}

private fun JsonElement?.asStringOrNull(): String? = (this as? JsonPrimitive)?.contentOrNull

private fun JsonElement?.asLongOrNull(): Long? = (this as? JsonPrimitive)?.longOrNull

private fun JsonElement?.asBooleanOrNull(): Boolean? = (this as? JsonPrimitive)?.booleanOrNull

private fun JsonElement?.asStringList(): List<String> =
    (this as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.contentOrNull }.orEmpty()

private fun JsonElement?.asFlexBoolean(): Boolean {
    val prim = this as? JsonPrimitive ?: return false
    prim.booleanOrNull?.let { return it }
    prim.intOrNull?.let { return it != 0 }
    return false
}
