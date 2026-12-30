// =============================================================================
// tcxMQTTClient.cpp - implementation (lwmqtt + TrussC TcpClient bridge;
// Web: lwmqtt + browser WebSocket)
// =============================================================================

#include "tcxMQTTClient.h"

#include "tc/network/tcTcpClient.h"
#include "tc/utils/tcLog.h"

extern "C" {
#include "lwmqtt.h"
}

#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <mutex>
#include <queue>
#include <random>
#include <thread>
#include <vector>

#ifdef __EMSCRIPTEN__
#include <emscripten.h>
#include <emscripten/websocket.h>
#endif

using namespace ::trussc;

namespace tcx::mqtt {

// =============================================================================
// Pimpl
// =============================================================================
struct MQTTClient::Impl {
    MQTTClient* owner = nullptr;

    // ---- lwmqtt state ------------------------------------------------------
    lwmqtt_client_t lw;
    static constexpr size_t BUF = 2048;
    uint8_t writeBuf[BUF];
    uint8_t readBuf[BUF];

    // lwmqtt timer callbacks need a per-timer reference; we use two ms-since-set
    // epochs (keep-alive timer + command timer).
    int64_t keepAliveDeadline = 0;
    int64_t commandDeadline = 0;

    // ---- transport ---------------------------------------------------------
    // Held by unique_ptr so the user can swap in a TlsClient (or any
    // other TcpClient subclass) via MQTTClient::setTransport(). Default
    // is plain TcpClient, constructed in MQTTClient::MQTTClient().
    // (Web: unused and never created, the transport is a browser WebSocket.)
    std::unique_ptr<TcpClient> tcp;
    EventListener tcpConnect;
    EventListener tcpReceive;
    EventListener tcpDisconnect;
    EventListener tcpError;

    std::mutex rxMutex;
    std::condition_variable rxCv;
    // Bounded inbound buffer. A misbehaving broker that flooded data faster
    // than the yield thread could consume would otherwise grow rxBuf without
    // limit and OOM the process. deque is used (not vector) so the front-
    // erase in netRead is O(1) per chunk, not O(n^2) over the buffer.
    std::deque<uint8_t> rxBuf;
    static constexpr size_t RX_BUF_MAX = 1024 * 1024;  // 1 MiB
    std::atomic<bool> rxClosed{false};

    // ---- yield worker ------------------------------------------------------
    std::thread yieldThread;
    std::atomic<bool> yieldRunning{false};

    // ---- send worker -------------------------------------------------------
    // publish() is moved off the caller's thread: it enqueues an OutMsg here
    // and a dedicated send thread drains the queue serially, taking lwMutex
    // around each lwmqtt_publish call. This unblocks render / pipeline
    // threads — wire latency stalls on slow brokers / LTE no longer pin the
    // caller. See sendLoop() for the drain. Bounded queue, drop-oldest on
    // overflow (preview state is "last value wins"; old frames are stale).
    struct OutMsg {
        // Subscribe / Unsubscribe travel through the same queue on Web only
        // (see pumpWeb()); native builds only ever queue Publish.
        enum class Kind { Publish, Subscribe, Unsubscribe };
        Kind kind = Kind::Publish;
        std::string topic;
        std::vector<uint8_t> payload;
        int  qos    = 0;
        bool retain = false;
    };
    std::deque<OutMsg> sendQueue;
    std::mutex sendMutex;
    std::condition_variable sendCv;
    std::thread sendThread;
    std::atomic<bool> sendRunning{false};
    static constexpr size_t SEND_QUEUE_MAX = 256;
    // Throttle the overflow warning so a sustained burst doesn't spam logs.
    int64_t lastOverflowLogMs = 0;
    size_t  droppedSinceLastLog = 0;

    // ---- pending dispatches (yield thread -> update()) ---------------------
    // Events are notified from update() on the main thread to keep listener
    // bodies on the main thread (drawing-friendly).
    enum class PendingKind { Message, Connect, Disconnect, Error };
    struct Pending {
        PendingKind kind;
        MQTTMessage msg;
        std::string err;
    };
    // Bounded pending queue. Without a cap a flood of broker PUBLISHes
    // delivered while the app's update() is slow would grow this queue
    // unboundedly. When full we drop the oldest message and emit at most
    // one error notification so the user can react. The cap is shared
    // with syncQueue via bufferMax (see setBufferSize()).
    std::queue<Pending> pending;
    std::mutex pendingMutex;
    bool pendingOverflowReported = false;

    // ---- sync polling queue ------------------------------------------------
    std::queue<MQTTMessage> syncQueue;
    std::mutex syncMutex;
    std::atomic<bool> bufferEnabled{false};
    // Cap shared by syncQueue and pending — see setBufferSize().
    std::atomic<size_t> bufferMax{1024};

    // ---- options -----------------------------------------------------------
    int keepAliveSec = 60;
    bool cleanSession = true;

    // ---- Last Will & Testament --------------------------------------------
    bool        willSet = false;
    std::string willTopic;
    std::string willPayload;
    int         willQos = 0;
    bool        willRetain = false;

    // ---- auto-reconnect ----------------------------------------------------
    std::atomic<bool> autoReconnect{false};
    std::atomic<int>  retryIntervalMs{5000};
    // Remembered for reconnect (last successful connect()'s args).
    std::string lastHost;
    int         lastPort = 0;
    std::string lastClientId;
    std::string lastUser;
    std::string lastPass;
    int         lastTimeoutMs = 5000;

    // ---- state -------------------------------------------------------------
    std::atomic<bool> connected{false};
    std::mutex lwMutex;  // serialize lwmqtt_* calls

#ifdef __EMSCRIPTEN__
    // ---- web: single-threaded, driven from update() -------------------------
    // No threads and no blocking calls. connect() only starts an attempt;
    // pumpWeb() (called from MQTTClient::update()) advances this state machine
    // one non-blocking step per frame. All web-only code lives together in the
    // "Web path" section at the end of this file.
    enum class WebState { Idle, TransportConnecting, AwaitConnack, Connected, RetryWait };
    WebState webState = WebState::Idle;
    bool     webUserAttempt = false;  // attempt started by connect() (publish/subscribe may queue)
    int64_t  webDeadline = 0;         // attempt timeout, or next retry time (nowMs())
    bool     webSendOnly = false;     // netRead() must not wait or consume (see netReadWeb)
    static constexpr size_t WEB_MAX_PACKETS_PER_FRAME = 1024;

    // The transport: one browser WebSocket per attempt, created with the full
    // URL and the subprotocol "mqtt". Callbacks run on the main thread, between
    // frames (never inside pumpWeb()). The socket is always closed AND deleted
    // by wsClose(); deleting clears its callbacks, so nothing can reach this
    // object after that.
    EMSCRIPTEN_WEBSOCKET_T ws = 0;   // 0 = no socket
    bool     wsOpen = false;         // onopen seen, not closed since
    bool wsStart(const std::string& url, std::string& err);
    void wsClose();
    static bool wsOnOpen(int, const EmscriptenWebSocketOpenEvent* e, void* ud);
    static bool wsOnMessage(int, const EmscriptenWebSocketMessageEvent* e, void* ud);
    static bool wsOnError(int, const EmscriptenWebSocketErrorEvent* e, void* ud);
    static bool wsOnClose(int, const EmscriptenWebSocketCloseEvent* e, void* ud);

    lwmqtt_err_t netReadWeb(uint8_t* buf, size_t len, size_t* read);
    bool webConnect(const std::string& host, int port, const std::string& clientId,
                    const std::string& username, const std::string& password, int timeoutMs);
    void webDisconnect();
    bool webStartAttempt(bool userAttempt);
    bool webAccepting() const;
    bool webEnqueue(OutMsg&& m);
    void webFail(const std::string& why);    // attempt failed or session lost
    int  webPeekPacket(size_t& total);       // 1 complete, 0 need more, -1 malformed
    bool webTakePacket(std::vector<uint8_t>& out, size_t total);
    void webFlushQueue();
    void pumpWeb();
#endif

    // ---- lwmqtt callbacks --------------------------------------------------
    static lwmqtt_err_t netRead(void* ref, uint8_t* buf, size_t len, size_t* read, uint32_t timeoutMs);
    static lwmqtt_err_t netWrite(void* ref, uint8_t* buf, size_t len, size_t* sent, uint32_t timeoutMs);
    static void timerSet(void* ref, uint32_t timeoutMs);
    static int32_t timerGet(void* ref);
    static void msgCb(lwmqtt_client_t* client, void* ref,
                      lwmqtt_string_t topic, lwmqtt_message_t message);

    // ---- helpers -----------------------------------------------------------
    void resetState();
    void pushPending(Pending&& p);
    void enqueueMessage(MQTTMessage&& m);
    void enqueueConnect();
    void enqueueDisconnect();
    void enqueueError(std::string s);
    void wireTransport();        // (re)attach event listeners to tcp.
    void yieldLoop();
    void sendLoop();             // drains sendQueue under lwMutex
    void enqueuePublish(const std::string& topic,
                        const uint8_t* data, size_t len,
                        int qos, bool retain);
    bool tryConnectInternal();   // TCP + MQTT CONNECT using saved credentials
    // Builds the CONNECT packet from the saved credentials and runs
    // lwmqtt_connect() with the given timeout.
    lwmqtt_err_t connectPacket(uint32_t timeoutMs, lwmqtt_return_code_t& rc);
    void pushOut(OutMsg&& m);    // bounded send queue, drop-oldest
};

// =============================================================================
// network read / write (called from yield thread on lwmqtt's behalf)
// =============================================================================

lwmqtt_err_t MQTTClient::Impl::netRead(void* ref, uint8_t* buf, size_t len,
                                        size_t* read, uint32_t timeoutMs) {
    auto* self = static_cast<Impl*>(ref);
    *read = 0;

#ifdef __EMSCRIPTEN__
    (void)timeoutMs;
    return self->netReadWeb(buf, len, read);
#else
    auto deadline = std::chrono::steady_clock::now()
                  + std::chrono::milliseconds(timeoutMs);

    std::unique_lock<std::mutex> lk(self->rxMutex);
    while (*read < len) {
        // Drain rxBuf BEFORE checking rxClosed: a peer that sends the
        // last bytes of a packet then immediately FINs would otherwise
        // see those bytes dropped if the close notification beat us here.
        size_t avail = self->rxBuf.size();
        if (avail > 0) {
            size_t take = std::min(avail, len - *read);
            for (size_t i = 0; i < take; i++) {
                buf[*read + i] = self->rxBuf.front();
                self->rxBuf.pop_front();
            }
            *read += take;
            continue;
        }
        if (self->rxClosed) {
            return *read > 0 ? LWMQTT_SUCCESS : LWMQTT_NETWORK_FAILED_READ;
        }

        // Wait for more data
        if (self->rxCv.wait_until(lk, deadline) == std::cv_status::timeout) {
            return *read > 0 ? LWMQTT_SUCCESS : LWMQTT_NETWORK_TIMEOUT;
        }
    }
    return LWMQTT_SUCCESS;
#endif
}

lwmqtt_err_t MQTTClient::Impl::netWrite(void* ref, uint8_t* buf, size_t len,
                                         size_t* sent, uint32_t /*timeoutMs*/) {
    auto* self = static_cast<Impl*>(ref);
    if (self->rxClosed) {
        *sent = 0;
        return LWMQTT_NETWORK_FAILED_WRITE;
    }
#ifdef __EMSCRIPTEN__
    // One MQTT packet = one binary WebSocket frame. Never sent before onopen
    // (a CONNECTING socket would throw in the browser).
    if (!self->wsOpen
        || emscripten_websocket_send_binary(self->ws, buf, (uint32_t)len) != EMSCRIPTEN_RESULT_SUCCESS) {
        *sent = 0;
        return LWMQTT_NETWORK_FAILED_WRITE;
    }
    *sent = len;
    return LWMQTT_SUCCESS;
#else
    // TrussC TcpClient::send is best-effort synchronous (writes to OS socket).
    // We treat the whole buffer as written if send returns true.
    bool ok = self->tcp->send(reinterpret_cast<const char*>(buf), len);
    *sent = ok ? len : 0;
    return ok ? LWMQTT_SUCCESS : LWMQTT_NETWORK_FAILED_WRITE;
#endif
}

// =============================================================================
// timers (monotonic ms; lwmqtt only needs relative)
// =============================================================================

static int64_t nowMs() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(
        steady_clock::now().time_since_epoch()).count();
}

void MQTTClient::Impl::timerSet(void* ref, uint32_t timeoutMs) {
    *static_cast<int64_t*>(ref) = nowMs() + (int64_t)timeoutMs;
}

int32_t MQTTClient::Impl::timerGet(void* ref) {
    int64_t remain = *static_cast<int64_t*>(ref) - nowMs();
    if (remain < INT32_MIN) remain = INT32_MIN;
    if (remain > INT32_MAX) remain = INT32_MAX;
    return (int32_t)remain;
}

// =============================================================================
// incoming PUBLISH callback (from lwmqtt_yield while holding lwMutex)
// =============================================================================

void MQTTClient::Impl::msgCb(lwmqtt_client_t* /*client*/, void* ref,
                              lwmqtt_string_t topic, lwmqtt_message_t message) {
    auto* self = static_cast<Impl*>(ref);
    MQTTMessage m;
    m.topic.assign(topic.data, topic.len);
    m.payload.assign(message.payload, message.payload + message.payload_len);
    m.qos = (int)message.qos;
    m.retained = message.retained;
    self->enqueueMessage(std::move(m));
}

// =============================================================================
// helpers
// =============================================================================

// Push a Pending onto the dispatch queue, bounded by PENDING_MAX. On
// overflow the OLDEST entry is dropped (so a slow app sees the most
// recent state) and a single overflow-error notice is queued once until
// drained. Must be called with pendingMutex NOT held.
void MQTTClient::Impl::pushPending(Pending&& p) {
    const size_t cap = bufferMax.load();
    std::lock_guard<std::mutex> lk(pendingMutex);
    if (pending.size() >= cap) {
        pending.pop();
        if (!pendingOverflowReported) {
            pendingOverflowReported = true;
            pending.push({PendingKind::Error, {},
                          "pending queue overflow — events dropped"});
        }
    } else {
        // Reset the one-shot overflow flag once we have headroom again.
        if (pending.size() < cap / 2) pendingOverflowReported = false;
    }
    pending.push(std::move(p));
}

void MQTTClient::Impl::enqueueMessage(MQTTMessage&& m) {
    // Sync queue (only if user has consulted it at least once). Bounded
    // by the same cap as pending, see bufferMax / setBufferSize().
    if (bufferEnabled) {
        const size_t cap = bufferMax.load();
        std::lock_guard<std::mutex> lk(syncMutex);
        syncQueue.push(m);
        while (syncQueue.size() > cap) syncQueue.pop();
    }
    pushPending({PendingKind::Message, std::move(m), {}});
}

void MQTTClient::Impl::enqueueConnect()    { pushPending({PendingKind::Connect,    {}, {}}); }
void MQTTClient::Impl::enqueueDisconnect() { pushPending({PendingKind::Disconnect, {}, {}}); }
void MQTTClient::Impl::enqueueError(std::string s) {
    pushPending({PendingKind::Error, {}, std::move(s)});
}

void MQTTClient::Impl::resetState() {
    {
        std::lock_guard<std::mutex> lk(rxMutex);
        rxBuf.clear();
        rxClosed = false;
    }
    connected = false;
}

// =============================================================================
// yield thread — keeps lwmqtt's state machine moving even when the app's
// update() is slow. Handles incoming PUBLISH packets and PINGREQ generation.
// =============================================================================

void MQTTClient::Impl::yieldLoop() {
    // Outer loop alternates between "session live (yield + keep_alive)" and
    // "session lost (optional auto-reconnect)". On graceful disconnect()
    // yieldRunning flips to false and we exit cleanly.
    while (yieldRunning) {
        // --- session live: drive lwmqtt until something breaks ---
        bool sessionLive = true;
        while (yieldRunning && sessionLive) {
            {
                std::lock_guard<std::mutex> lk(lwMutex);
                // 200ms slice — lwmqtt_yield blocks up to this long inside
                // netRead. The lwmqtt fork carries a fix where header reads
                // are not allowed to truncate mid-packet, so a tight slice
                // here no longer desyncs the stream parser.
                lwmqtt_err_t e = lwmqtt_yield(&lw, BUF, 200);
                if (e != LWMQTT_SUCCESS && e != LWMQTT_NETWORK_TIMEOUT) {
                    enqueueError("lwmqtt_yield: " + std::to_string((int)e));
                    sessionLive = false;
                } else {
                    e = lwmqtt_keep_alive(&lw, 1000);
                    if (e != LWMQTT_SUCCESS) {
                        enqueueError("lwmqtt_keep_alive: " + std::to_string((int)e));
                        sessionLive = false;
                    }
                }
            }
            if (sessionLive) {
                // tiny sleep so we don't pin a core when there's no traffic
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }

        // --- session dropped ---
        if (connected) {
            connected = false;
            enqueueDisconnect();
        }
        tcp->disconnect();
        {
            std::lock_guard<std::mutex> lk(rxMutex);
            rxClosed = true;
            rxCv.notify_all();
            rxBuf.clear();
        }

        if (!autoReconnect) {
            /* Mark the worker as no longer alive so a future connect()
             * can spawn a fresh one. yieldRunning otherwise stays true
             * (only disconnect() flips it externally) and connect()
             * would think the worker is up while this thread has
             * already returned. */
            yieldRunning = false;
            break;
        }

        // --- reconnect loop: retry forever (or until disconnect() / autoReconnect=false) ---
        while (yieldRunning && autoReconnect && !connected) {
            std::this_thread::sleep_for(std::chrono::milliseconds(retryIntervalMs.load()));
            if (!yieldRunning || !autoReconnect) break;
            if (tryConnectInternal()) break;  // success -> back to outer loop
        }
    }
    /* Final safety: whichever path we exit via, mark not alive. */
    yieldRunning = false;
}

// CONNECT packet from the saved credentials; shared by the native connect path
// (tryConnectInternal) and the web path (pumpWeb).
lwmqtt_err_t MQTTClient::Impl::connectPacket(uint32_t timeoutMs, lwmqtt_return_code_t& rc) {
    // Build CONNECT options
    lwmqtt_connect_options_t opts = lwmqtt_default_connect_options;
    std::string cid = lastClientId;
    if (cid.empty()) {
        std::random_device rd;
        char tmp[24];
        std::snprintf(tmp, sizeof(tmp), "tcxmqtt-%08x", (unsigned)rd());
        cid = tmp;
    }
    opts.client_id     = lwmqtt_string(cid.c_str());
    opts.keep_alive    = (uint16_t)keepAliveSec;
    opts.clean_session = cleanSession;

    if (!lastUser.empty()) {
        opts.username = lwmqtt_string(lastUser.c_str());
        if (!lastPass.empty()) {
            opts.password = lwmqtt_string(lastPass.c_str());
        }
    }

    // Last Will & Testament (optional). Build lwmqtt_string_t fields by
    // hand instead of via lwmqtt_string(c_str()) — the latter uses strlen,
    // which would silently truncate a binary payload at the first NUL.
    // MQTT 3.1.1 will payloads are arbitrary bytes per spec.
    lwmqtt_will_t will = lwmqtt_default_will;
    lwmqtt_will_t* willPtr = nullptr;
    if (willSet
        && willTopic.size()   <= UINT16_MAX
        && willPayload.size() <= UINT16_MAX) {
        will.topic.data    = const_cast<char*>(willTopic.data());
        will.topic.len     = (uint16_t)willTopic.size();
        will.qos           = (lwmqtt_qos_t)willQos;
        will.retained      = willRetain;
        will.payload.data  = const_cast<char*>(willPayload.data());
        will.payload.len   = (uint16_t)willPayload.size();
        willPtr = &will;
    }

    lwmqtt_err_t e;
    {
        std::lock_guard<std::mutex> lk(lwMutex);
        e = lwmqtt_connect(&lw, &opts, willPtr, timeoutMs);
    }
    rc = opts.return_code;
    return e;
}

// Used both by MQTTClient::connect() (initial connect) and by yieldLoop()
// (reconnect path). All connection parameters come from the saved last*
// fields; the caller is responsible for setting them before invoking us.
bool MQTTClient::Impl::tryConnectInternal() {
    if (connected) return true;
    {
        std::lock_guard<std::mutex> lk(rxMutex);
        rxBuf.clear();
        rxClosed = false;
    }

    if (!tcp->connect(lastHost, lastPort)) {
        enqueueError("transport connect failed");
        return false;
    }
    // Wait briefly for the transport (TCP/TLS handshake) to come up.
    auto deadline = std::chrono::steady_clock::now()
                  + std::chrono::milliseconds(lastTimeoutMs);
    while (!tcp->isConnected()
           && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    if (!tcp->isConnected()) {
        enqueueError("transport connect timeout");
        tcp->disconnect();
        return false;
    }

    lwmqtt_return_code_t rc = LWMQTT_UNKNOWN_RETURN_CODE;
    lwmqtt_err_t e = connectPacket((uint32_t)lastTimeoutMs, rc);
    if (e != LWMQTT_SUCCESS || rc != LWMQTT_CONNECTION_ACCEPTED) {
        enqueueError("CONNECT failed err=" + std::to_string((int)e)
                     + " rc=" + std::to_string((int)rc));
        tcp->disconnect();
        return false;
    }

    connected = true;
    enqueueConnect();
    return true;
}

// =============================================================================
// MQTTClient public methods
// =============================================================================

namespace {
// ASCII case-insensitive prefix test.
bool startsWithNoCase(const std::string& s, const char* prefix) {
    for (size_t i = 0; prefix[i]; i++) {
        if (i >= s.size()) return false;
        char c = s[i];
        if (c >= 'A' && c <= 'Z') c = (char)(c - 'A' + 'a');
        if (c != prefix[i]) return false;
    }
    return true;
}
// True when `host` starts with "ws://" or "wss://".
[[maybe_unused]] bool hasWsScheme(const std::string& host) {
    return startsWithNoCase(host, "ws://") || startsWithNoCase(host, "wss://");
}
}

// Subscribe Impl to the current transport's receive/disconnect/error events.
// Called from the constructor (default TcpClient) and from setTransport()
// (user-supplied subclass, typically TlsClient). Replaces any existing
// subscriptions — old EventListeners RAII-detach when overwritten.
void MQTTClient::Impl::wireTransport() {
#ifndef __EMSCRIPTEN__   // Web has no TcpClient transport (see the Web path section)
    tcp->setUseThread(true);
    tcpReceive = tcp->onReceive.listen(
        [this](TcpReceiveEventArgs& a) {
            bool overflow = false;
            {
                std::lock_guard<std::mutex> lk(rxMutex);
                if (rxBuf.size() + a.data.size() > RX_BUF_MAX) {
                    overflow = true;
                } else {
                    rxBuf.insert(rxBuf.end(), a.data.begin(), a.data.end());
                    rxCv.notify_all();
                }
            }
            if (overflow) {
                enqueueError("rx buffer overflow (>1MiB queued)");
                std::lock_guard<std::mutex> lk(rxMutex);
                rxClosed = true;
                rxCv.notify_all();
            }
        });
    tcpDisconnect = tcp->onDisconnect.listen(
        [this](TcpDisconnectEventArgs& /*a*/) {
            {
                std::lock_guard<std::mutex> lk(rxMutex);
                rxClosed = true;
                rxCv.notify_all();
            }
            if (connected) {
                connected = false;
                enqueueDisconnect();
            }
        });
    tcpError = tcp->onError.listen(
        [this](TcpErrorEventArgs& a) {
            enqueueError("transport: " + a.message);
        });
#endif
}

MQTTClient::MQTTClient() : impl_(std::make_unique<Impl>()) {
    impl_->owner = this;
#ifndef __EMSCRIPTEN__
    impl_->tcp = std::make_unique<TcpClient>();
#endif

    lwmqtt_init(&impl_->lw,
                impl_->writeBuf, Impl::BUF,
                impl_->readBuf,  Impl::BUF);
    lwmqtt_set_network(&impl_->lw, impl_.get(), &Impl::netRead, &Impl::netWrite);
    lwmqtt_set_timers(&impl_->lw,
                      &impl_->keepAliveDeadline, &impl_->commandDeadline,
                      &Impl::timerSet, &Impl::timerGet);
    lwmqtt_set_callback(&impl_->lw, impl_.get(), &Impl::msgCb);

    // Drop incoming packets larger than the read buffer instead of tearing
    // down the session. Without this, a single >2KB PUBLISH (e.g. a
    // retained large message on a subscribed topic) would disconnect the
    // client and, with auto-reconnect on, loop forever.
    lwmqtt_drop_overflow(&impl_->lw, true, nullptr);

    // Wire transport events: bytes in -> rxBuf, disconnect -> rxClosed,
    // errors -> onError. Sends are pushed synchronously by netWrite.
    // (Web: no-op, the WebSocket callbacks are attached per socket.)
    impl_->wireTransport();
}

MQTTClient::~MQTTClient() {
    disconnect();
}

bool MQTTClient::connect(const std::string& host, int port,
                          const std::string& clientId,
                          const std::string& username,
                          const std::string& password,
                          int timeoutMs) {
#ifdef __EMSCRIPTEN__
    return impl_->webConnect(host, port, clientId, username, password, timeoutMs);
#endif
    // ws:// and wss:// URLs are a Web-only form. Plain hosts behave as before.
    if (hasWsScheme(host)) {
        impl_->enqueueError("connect: ws:// and wss:// URLs are Web-only; on native, "
                            "use a plain host name, and for TLS (MQTTS) call "
                            "setTransport() with a tcxTls TlsClient");
        return false;
    }
    if (impl_->connected) return true;

    // Remember the credentials so the auto-reconnect path in yieldLoop()
    // can rebuild the same session without the caller having to redrive it.
    impl_->lastHost      = host;
    impl_->lastPort      = port;
    impl_->lastClientId  = clientId;
    impl_->lastUser      = username;
    impl_->lastPass      = password;
    impl_->lastTimeoutMs = timeoutMs;

    if (!impl_->tryConnectInternal()) return false;

    // Spawn the yield/reconnect worker. If a previous run already exited
    // (autoReconnect=false case where yieldLoop bails after disconnect)
    // the thread object is still joinable — assigning a fresh std::thread
    // over it would call terminate(). Join first, then replace.
    if (!impl_->yieldRunning) {
        if (impl_->yieldThread.joinable()) impl_->yieldThread.join();
        impl_->yieldRunning = true;
        impl_->yieldThread = std::thread([this]() { impl_->yieldLoop(); });
    }
    // Send worker — drains the publish queue off the caller's thread.
    if (!impl_->sendRunning) {
        if (impl_->sendThread.joinable()) impl_->sendThread.join();
        impl_->sendRunning = true;
        impl_->sendThread = std::thread([this]() { impl_->sendLoop(); });
    }
    return true;
}

void MQTTClient::disconnect() {
#ifdef __EMSCRIPTEN__
    impl_->webDisconnect();
    return;
#endif
    // Stop the send worker first so no more lwmqtt_publish calls race the
    // lwmqtt_disconnect below. Pending queued messages are dropped — caller
    // already returned from publish(), and there's no graceful way to flush
    // them once we're tearing the session down.
    if (impl_->sendRunning) {
        impl_->sendRunning = false;
        impl_->sendCv.notify_all();
        if (impl_->sendThread.joinable()) impl_->sendThread.join();
        std::lock_guard<std::mutex> lk(impl_->sendMutex);
        impl_->sendQueue.clear();
    }
    if (impl_->yieldRunning) {
        impl_->yieldRunning = false;
        if (impl_->yieldThread.joinable()) impl_->yieldThread.join();
    }
    if (impl_->connected) {
        std::lock_guard<std::mutex> lk(impl_->lwMutex);
        lwmqtt_disconnect(&impl_->lw, 200);
        impl_->connected = false;
    }
    impl_->tcp->disconnect();
    {
        std::lock_guard<std::mutex> lk(impl_->rxMutex);
        impl_->rxClosed = true;
        impl_->rxCv.notify_all();
    }
}

bool MQTTClient::isConnected() const {
#ifdef __EMSCRIPTEN__
    return impl_->connected && impl_->wsOpen;
#else
    return impl_->connected && impl_->tcp->isConnected();
#endif
}

bool MQTTClient::subscribe(const std::string& topic, int qos) {
#ifdef __EMSCRIPTEN__
    if (qos < 0 || qos > 2) return false;
    Impl::OutMsg m;
    m.kind = Impl::OutMsg::Kind::Subscribe;
    m.topic = topic;
    m.qos = qos;
    return impl_->webEnqueue(std::move(m));
#endif
    if (!impl_->connected) return false;
    if (qos < 0 || qos > 2) return false;
    lwmqtt_string_t t = lwmqtt_string(topic.c_str());
    lwmqtt_qos_t q = (lwmqtt_qos_t)qos;
    std::lock_guard<std::mutex> lk(impl_->lwMutex);
    return lwmqtt_subscribe(&impl_->lw, 1, &t, &q, 2000) == LWMQTT_SUCCESS;
}

bool MQTTClient::unsubscribe(const std::string& topic) {
#ifdef __EMSCRIPTEN__
    Impl::OutMsg m;
    m.kind = Impl::OutMsg::Kind::Unsubscribe;
    m.topic = topic;
    return impl_->webEnqueue(std::move(m));
#endif
    if (!impl_->connected) return false;
    lwmqtt_string_t t = lwmqtt_string(topic.c_str());
    std::lock_guard<std::mutex> lk(impl_->lwMutex);
    return lwmqtt_unsubscribe(&impl_->lw, 1, &t, 2000) == LWMQTT_SUCCESS;
}

bool MQTTClient::publish(const std::string& topic, const std::string& payload,
                         int qos, bool retain) {
    return publish(topic,
                   reinterpret_cast<const uint8_t*>(payload.data()),
                   payload.size(), qos, retain);
}

// Non-blocking: copies the payload into the send queue and returns. The
// dedicated send thread (see sendLoop) drains the queue and performs the
// actual lwmqtt_publish call. Pre-disconnect API behaviour preserved: a
// publish issued while not connected still returns false. Once connected,
// publish returns true as long as the message is queued — actual broker
// delivery is observed via onError if the wire write fails.
bool MQTTClient::publish(const std::string& topic,
                         const uint8_t* data, size_t len,
                         int qos, bool retain) {
#ifdef __EMSCRIPTEN__
    if (qos < 0 || qos > 2) return false;
    if (qos > 0) {
        // Not waiting for PUBACK / PUBCOMP is not an option for QoS 1/2 (the
        // guarantee is the ack), and the web path cannot block for it.
        impl_->enqueueError("publish: QoS 1 and 2 are not supported on Web, use QoS 0");
        return false;
    }
    Impl::OutMsg m;
    m.topic   = topic;
    m.payload.assign(data, data + len);
    m.retain  = retain;
    return impl_->webEnqueue(std::move(m));
#endif
    if (!impl_->connected) return false;
    if (qos < 0 || qos > 2) return false;
    impl_->enqueuePublish(topic, data, len, qos, retain);
    return true;
}

// Enqueue a publish for the send worker. Bounded queue, drop-OLDEST on
// overflow (preview-style "last value wins" producers benefit most). Caller
// must NOT hold lwMutex.
void MQTTClient::Impl::enqueuePublish(const std::string& topic,
                                      const uint8_t* data, size_t len,
                                      int qos, bool retain) {
    OutMsg m;
    m.topic   = topic;
    m.payload.assign(data, data + len);
    m.qos     = qos;
    m.retain  = retain;
    pushOut(std::move(m));
}

// Bounded queue, drop-oldest. Shared by publish() on native and by publish /
// subscribe / unsubscribe on Web.
void MQTTClient::Impl::pushOut(OutMsg&& m) {
    size_t dropped = 0;
    size_t toLog   = 0;
    bool   doLog   = false;
    {
        std::lock_guard<std::mutex> lk(sendMutex);
        while (sendQueue.size() >= SEND_QUEUE_MAX) {
            sendQueue.pop_front();
            ++dropped;
        }
        sendQueue.push_back(std::move(m));
        if (dropped > 0) {
            droppedSinceLastLog += dropped;
            int64_t now = nowMs();
            if (now - lastOverflowLogMs > 1000) {
                lastOverflowLogMs = now;
                toLog = droppedSinceLastLog;
                droppedSinceLastLog = 0;
                doLog = true;
            }
        }
    }
    sendCv.notify_one();
    // Log outside the lock — formatting + I/O shouldn't extend the critical
    // section that publish() callers wait on.
    if (doLog) {
        logWarning("tcxMQTT") << "send queue overflow: dropped " << toLog
                              << " oldest message(s) (queue cap "
                              << SEND_QUEUE_MAX << ")";
    }
}

// Send worker — single thread, the only place lwmqtt_publish runs from. Wakes
// on sendCv when the queue grows or when shutting down. Holds lwMutex only
// while inside the lwmqtt call so it cooperates with yieldLoop (which holds
// the same mutex for its 200ms slice). When disconnected, drains and DROPS
// queued messages so producers don't pile up — the contract is fire-and-
// forget for QoS 0; QoS 1/2 in-flight bookkeeping happens inside lwmqtt and
// the worker is allowed to block waiting for PUBACK without affecting the
// caller.
void MQTTClient::Impl::sendLoop() {
    while (sendRunning) {
        OutMsg m;
        {
            std::unique_lock<std::mutex> lk(sendMutex);
            sendCv.wait(lk, [this] {
                return !sendRunning || !sendQueue.empty();
            });
            if (!sendRunning && sendQueue.empty()) return;
            if (sendQueue.empty()) continue;
            m = std::move(sendQueue.front());
            sendQueue.pop_front();
        }
        // Drop while disconnected — matches the old publish() pre-check
        // semantics (return false then; here we silently discard since the
        // caller already returned true). Same overflow policy applies.
        if (!connected) continue;

        lwmqtt_string_t t = lwmqtt_string(m.topic.c_str());
        lwmqtt_message_t lm = lwmqtt_default_message;
        lm.qos         = (lwmqtt_qos_t)m.qos;
        lm.retained    = m.retain;
        lm.payload     = m.payload.data();
        lm.payload_len = m.payload.size();
        lwmqtt_publish_options_t pubOpts = lwmqtt_default_publish_options;
        lwmqtt_err_t e;
        {
            std::lock_guard<std::mutex> lk(lwMutex);
            e = lwmqtt_publish(&lw, &pubOpts, t, lm, 2000);
        }
        if (e != LWMQTT_SUCCESS) {
            enqueueError("lwmqtt_publish: " + std::to_string((int)e));
        }
    }
}

void MQTTClient::update() {
#ifdef __EMSCRIPTEN__
    impl_->pumpWeb();
#endif
    // Drain pending events to the main thread.
    std::queue<Impl::Pending> local;
    {
        std::lock_guard<std::mutex> lk(impl_->pendingMutex);
        std::swap(local, impl_->pending);
    }
    while (!local.empty()) {
        auto& p = local.front();
        switch (p.kind) {
            case Impl::PendingKind::Message:
                onMessage.notify(p.msg);
                break;
            case Impl::PendingKind::Connect:
                onConnect.notify();
                break;
            case Impl::PendingKind::Disconnect:
                onDisconnect.notify();
                break;
            case Impl::PendingKind::Error:
                onError.notify(p.err);
                break;
        }
        local.pop();
    }
}

// ---- sync polling --------------------------------------------------------

bool MQTTClient::hasNewMessage() {
    impl_->bufferEnabled = true;
    std::lock_guard<std::mutex> lk(impl_->syncMutex);
    return !impl_->syncQueue.empty();
}

bool MQTTClient::getNextMessage(MQTTMessage& out) {
    impl_->bufferEnabled = true;
    std::lock_guard<std::mutex> lk(impl_->syncMutex);
    if (impl_->syncQueue.empty()) return false;
    out = std::move(impl_->syncQueue.front());
    impl_->syncQueue.pop();
    return true;
}

size_t MQTTClient::numNewMessages() const {
    std::lock_guard<std::mutex> lk(impl_->syncMutex);
    return impl_->syncQueue.size();
}

void MQTTClient::setBufferSize(size_t size) {
    if (size == 0) size = 1;  // 0 would silently drop everything; not useful.
    impl_->bufferMax = size;
    {
        std::lock_guard<std::mutex> lk(impl_->syncMutex);
        while (impl_->syncQueue.size() > size) impl_->syncQueue.pop();
    }
    {
        std::lock_guard<std::mutex> lk(impl_->pendingMutex);
        while (impl_->pending.size() > size) impl_->pending.pop();
    }
}

size_t MQTTClient::getBufferSize() const { return impl_->bufferMax.load(); }

void MQTTClient::setKeepAlive(int seconds) { impl_->keepAliveSec = seconds; }
void MQTTClient::setCleanSession(bool clean) { impl_->cleanSession = clean; }

void MQTTClient::setWill(const std::string& topic, const std::string& payload,
                         int qos, bool retain) {
    if (qos < 0 || qos > 2) qos = 0;
    impl_->willSet     = true;
    impl_->willTopic   = topic;
    impl_->willPayload = payload;
    impl_->willQos     = qos;
    impl_->willRetain  = retain;
}

void MQTTClient::clearWill() {
    impl_->willSet = false;
    impl_->willTopic.clear();
    impl_->willPayload.clear();
}

void MQTTClient::setAutoReconnect(bool enable, int retryIntervalMs) {
    impl_->autoReconnect    = enable;
    impl_->retryIntervalMs  = retryIntervalMs > 0 ? retryIntervalMs : 5000;
}

bool MQTTClient::setTransport(std::unique_ptr<TcpClient> transport) {
#ifdef __EMSCRIPTEN__
    if (transport) {
        // The browser does TLS itself: a TLS client inside a WebSocket would
        // be TLS-in-ws://, which no broker speaks.
        impl_->enqueueError("setTransport: a custom transport (TLS) is not available on Web; "
                            "put wss:// in the host string instead, "
                            "connect(\"wss://host/path\", port) (see README, Web section)");
        return false;
    }
    return true;   // nullptr = default transport, which is the only one on Web
#endif
    // Reject while connected — swapping a live transport out from under
    // the yield thread would race with netRead/netWrite.
    if (isConnected() || impl_->yieldRunning) return false;
    impl_->tcp = transport ? std::move(transport)
                            : std::make_unique<TcpClient>();
    impl_->wireTransport();  // re-attach listeners; old ones detach via RAII.
    return true;
}

// =============================================================================
// Web path (Emscripten) — single-threaded, driven from update()
// =============================================================================
// The browser needs the main thread to complete a WebSocket, and there are no
// threads, so none of the blocking calls above can be used. Instead of
// threads, update() runs pumpWeb() once per frame:
//
//   Idle -> TransportConnecting -> AwaitConnack -> Connected
//             ^                                        |
//             +------ RetryWait <---- (lost / failed) -+   (only with autoReconnect)
//
// lwmqtt still builds and parses every packet, but is never allowed to wait:
//   - netReadWeb() serves bytes from rxBuf and never blocks. lwmqtt is only
//     asked to read when a COMPLETE packet is already buffered, so a read can
//     never run dry in the middle of a packet.
//   - CONNECT / SUBSCRIBE / UNSUBSCRIBE are sent with webSendOnly set: lwmqtt
//     writes the packet, then its wait for the ack ends at once (the command
//     timer is expired by netReadWeb) and returns LWMQTT_MISSING_OR_WRONG_PACKET,
//     which here means "sent". CONNACK / SUBACK / UNSUBACK are consumed by
//     pumpWeb() itself.
//   - QoS 1/2 publish is refused (see publish()); QoS 0 needs no ack.
//
// Transport: Emscripten's WebSocket API (emscripten/websocket.h, link
// -lwebsocket.js), NOT the core TcpClient. The URL (ws:// or wss://), the path
// and the subprotocol "mqtt" are per socket, so clients in one app can use
// different schemes. Incoming bytes go to rxBuf (bounded by RX_BUF_MAX), as
// the native TcpClient receive callback does.
#ifdef __EMSCRIPTEN__

namespace {
// MQTT 3.1.1 control packet types (high nibble of the first byte).
constexpr uint8_t PKT_CONNACK  = 2;
constexpr uint8_t PKT_SUBACK   = 9;
constexpr uint8_t PKT_UNSUBACK = 11;

// Browser check run before emscripten_websocket_new(): that call does
// `new WebSocket(url)`, and a malformed URL or a blocked mixed-content ws://
// makes the browser THROW, which would unwind straight through the wasm frames.
// Returns 0 = ok, 1 = malformed URL, 2 = ws:// from an https page.
EM_JS(int, tcxmqtt_ws_precheck, (const char* url), {
    var u = UTF8ToString(url);
    var p;
    try { p = new URL(u); } catch (e) { return 1; }
    if (p.protocol !== 'ws:' && p.protocol !== 'wss:') return 1;
    if (p.protocol === 'ws:' && typeof location !== 'undefined' && location.protocol === 'https:') {
        var h = p.hostname;
        var local = (h === 'localhost' || h === '127.0.0.1' || h === '[::1]'
                     || h.slice(-10) === '.localhost');
        if (!local) return 2;
    }
    return 0;
});

// "[ws[s]://]host[/path]" + port -> "ws[s]://host:port[/path]".
// Returns false with `err` set when the host string cannot be used.
bool buildWsUrl(const std::string& hostArg, int port, std::string& url, std::string& err) {
    std::string scheme = "ws";
    std::string rest = hostArg;
    if (startsWithNoCase(rest, "wss://"))      { scheme = "wss"; rest = rest.substr(6); }
    else if (startsWithNoCase(rest, "ws://"))  { rest = rest.substr(5); }
    else if (rest.find("://") != std::string::npos) {
        err = "connect: unsupported URL scheme in \"" + hostArg + "\" (use ws:// or wss://, or none)";
        return false;
    }
    const size_t slash = rest.find('/');
    const std::string hostPart = slash == std::string::npos ? rest : rest.substr(0, slash);
    const std::string path     = slash == std::string::npos ? "" : rest.substr(slash);
    if (hostPart.empty() || port < 1 || port > 65535) {
        err = "connect: malformed WebSocket URL (host \"" + hostArg + "\", port " + std::to_string(port) + ")";
        return false;
    }
    for (char c : hostPart + path) {
        if ((unsigned char)c <= 0x20 || c == 0x7f || c == '@' || c == '?' || c == '#' || c == '\\') {
            err = "connect: malformed WebSocket URL (invalid character in \"" + hostArg + "\")";
            return false;
        }
    }
    url = scheme + "://" + hostPart + ":" + std::to_string(port) + path;
    return true;
}
}

// ---- WebSocket callbacks (main thread, between frames) ---------------------
// userData is the Impl. The socket handle is compared as well, so an event of
// a socket that is no longer the current one is ignored.

bool MQTTClient::Impl::wsOnOpen(int, const EmscriptenWebSocketOpenEvent* e, void* ud) {
    auto* self = static_cast<Impl*>(ud);
    if (e->socket == self->ws) self->wsOpen = true;
    return true;
}

bool MQTTClient::Impl::wsOnMessage(int, const EmscriptenWebSocketMessageEvent* e, void* ud) {
    auto* self = static_cast<Impl*>(ud);
    if (e->socket != self->ws) return true;
    if (e->isText) {
        // MQTT over WebSocket is binary only. The session cannot continue.
        self->enqueueError("WebSocket: text frame received, MQTT needs binary frames");
        std::lock_guard<std::mutex> lk(self->rxMutex);
        self->rxClosed = true;
        return true;
    }
    bool overflow = false;
    {
        std::lock_guard<std::mutex> lk(self->rxMutex);
        if (self->rxClosed) return true;   // already ending: drop, do not grow
        if (self->rxBuf.size() + e->numBytes > RX_BUF_MAX) {
            overflow = true;
            self->rxClosed = true;
        } else {
            self->rxBuf.insert(self->rxBuf.end(), e->data, e->data + e->numBytes);
        }
    }
    if (overflow) self->enqueueError("rx buffer overflow (>1MiB queued)");
    return true;
}

bool MQTTClient::Impl::wsOnError(int, const EmscriptenWebSocketErrorEvent* e, void* ud) {
    // The browser gives no detail; onclose follows. Just end the session.
    auto* self = static_cast<Impl*>(ud);
    if (e->socket != self->ws) return true;
    std::lock_guard<std::mutex> lk(self->rxMutex);
    self->rxClosed = true;
    return true;
}

bool MQTTClient::Impl::wsOnClose(int, const EmscriptenWebSocketCloseEvent* e, void* ud) {
    auto* self = static_cast<Impl*>(ud);
    if (e->socket != self->ws) return true;
    self->wsOpen = false;
    std::lock_guard<std::mutex> lk(self->rxMutex);
    self->rxClosed = true;
    return true;
}

// Create the socket for `url` (full ws:// or wss:// URL). On failure `err`
// says why and no socket is left behind.
bool MQTTClient::Impl::wsStart(const std::string& url, std::string& err) {
    const int pre = tcxmqtt_ws_precheck(url.c_str());
    if (pre == 1) { err = "transport connect failed: malformed WebSocket URL " + url; return false; }
    if (pre == 2) {
        err = "transport connect failed: " + url + " is blocked from an https page "
              "(mixed content), use wss://";
        return false;
    }
    EmscriptenWebSocketCreateAttributes attr;
    emscripten_websocket_init_create_attributes(&attr);
    attr.url = url.c_str();
    attr.protocols = "mqtt";   // brokers require this subprotocol
    EMSCRIPTEN_WEBSOCKET_T h = emscripten_websocket_new(&attr);
    if (h <= 0) {
        err = "transport connect failed: WebSocket could not be created for " + url
              + " (code " + std::to_string((int)h) + ")";
        return false;
    }
    ws = h;
    wsOpen = false;
    emscripten_websocket_set_onopen_callback(h, this, &Impl::wsOnOpen);
    emscripten_websocket_set_onmessage_callback(h, this, &Impl::wsOnMessage);
    emscripten_websocket_set_onerror_callback(h, this, &Impl::wsOnError);
    emscripten_websocket_set_onclose_callback(h, this, &Impl::wsOnClose);
    return true;
}

// Close and delete the current socket (safe when there is none). Deleting
// clears the browser-side callbacks, so none can fire afterwards, even though
// the close handshake finishes in the background.
void MQTTClient::Impl::wsClose() {
    if (ws > 0) {
        emscripten_websocket_close(ws, 1000, nullptr);
        emscripten_websocket_delete(ws);
    }
    ws = 0;
    wsOpen = false;
}

lwmqtt_err_t MQTTClient::Impl::netReadWeb(uint8_t* buf, size_t len, size_t* read) {
    *read = 0;
    if (!webSendOnly) {
        std::lock_guard<std::mutex> lk(rxMutex);
        if (rxBuf.size() >= len) {
            for (size_t i = 0; i < len; i++) {
                buf[i] = rxBuf.front();
                rxBuf.pop_front();
            }
            *read = len;
            return LWMQTT_SUCCESS;
        }
    }
    // Nothing to read now: end lwmqtt's wait for the rest of this command
    // (its loops run until the command timer expires).
    commandDeadline = 0;
    return LWMQTT_NETWORK_TIMEOUT;
}

bool MQTTClient::Impl::webAccepting() const {
    if (webState == WebState::Connected) return true;
    // Between connect() and CONNACK a publish / subscribe is queued and sent
    // on connect. During auto-reconnect it is refused, like on native.
    return webUserAttempt && (webState == WebState::TransportConnecting
                              || webState == WebState::AwaitConnack);
}

// publish / subscribe / unsubscribe: queue now, send from pumpWeb(). Bounded
// (SEND_QUEUE_MAX, drop-oldest) while the connection is still coming up.
bool MQTTClient::Impl::webEnqueue(OutMsg&& m) {
    if (!webAccepting()) return false;
    pushOut(std::move(m));
    return true;
}

bool MQTTClient::Impl::webConnect(const std::string& host, int port,
                                  const std::string& clientId,
                                  const std::string& username,
                                  const std::string& password, int timeoutMs) {
    if (webState == WebState::Connected || webState == WebState::TransportConnecting
        || webState == WebState::AwaitConnack) {
        return true;  // already connected, or an attempt is running
    }
    lastHost      = host;
    lastPort      = port;
    lastClientId  = clientId;
    lastUser      = username;
    lastPass      = password;
    lastTimeoutMs = timeoutMs > 0 ? timeoutMs : 5000;
    return webStartAttempt(true);
}

// Start the transport (WebSocket) connect. It does not wait here;
// pumpWeb() watches it.
bool MQTTClient::Impl::webStartAttempt(bool userAttempt) {
    {
        std::lock_guard<std::mutex> lk(rxMutex);
        rxBuf.clear();
        rxClosed = false;
    }
    connected = false;
    webUserAttempt = userAttempt;
    wsClose();
    std::string url, err;
    if (!buildWsUrl(lastHost, lastPort, url, err) || !wsStart(url, err)) {
        webFail(err);
        return false;
    }
    webState = WebState::TransportConnecting;
    webDeadline = nowMs() + lastTimeoutMs;
    return true;
}

// The attempt failed or the session was lost: report, then retry later (only
// with auto-reconnect) or go idle. A first attempt that fails also retries when
// auto-reconnect is on, because without a blocking connect() the app cannot
// react to a return value.
void MQTTClient::Impl::webFail(const std::string& why) {
    if (!why.empty()) enqueueError(why);
    if (connected.exchange(false)) enqueueDisconnect();
    wsClose();
    {
        std::lock_guard<std::mutex> lk(rxMutex);
        rxBuf.clear();
        rxClosed = true;
    }
    {
        std::lock_guard<std::mutex> lk(sendMutex);
        sendQueue.clear();
    }
    webUserAttempt = false;
    if (autoReconnect) {
        webState = WebState::RetryWait;
        webDeadline = nowMs() + retryIntervalMs.load();
    } else {
        webState = WebState::Idle;
    }
}

void MQTTClient::Impl::webDisconnect() {
    if (webState == WebState::Connected) {
        lwmqtt_disconnect(&lw, 200);   // writes DISCONNECT; never waits
    }
    connected = false;
    webState = WebState::Idle;
    webUserAttempt = false;
    wsClose();
    {
        std::lock_guard<std::mutex> lk(rxMutex);
        rxBuf.clear();
        rxClosed = true;
    }
    std::lock_guard<std::mutex> lk(sendMutex);
    sendQueue.clear();
}

// Looks at the head of rxBuf. Returns 1 and the packet's total size when a
// whole packet is buffered, 0 when more bytes are needed, -1 when the header
// is malformed or the packet can never fit in rxBuf (RX_BUF_MAX).
int MQTTClient::Impl::webPeekPacket(size_t& total) {
    std::lock_guard<std::mutex> lk(rxMutex);
    if (rxBuf.size() < 2) return 0;
    size_t rem = 0, mult = 1, n = 0;
    for (;;) {
        if (1 + n >= rxBuf.size()) return 0;       // remaining length not complete yet
        const uint8_t b = rxBuf[1 + n];
        rem += (size_t)(b & 0x7f) * mult;
        n++;
        if (!(b & 0x80)) break;
        if (n == 4) return -1;                      // MQTT allows at most 4 bytes
        mult *= 128;
    }
    total = 1 + n + rem;
    if (total > RX_BUF_MAX) return -1;
    return rxBuf.size() >= total ? 1 : 0;
}

bool MQTTClient::Impl::webTakePacket(std::vector<uint8_t>& out, size_t total) {
    std::lock_guard<std::mutex> lk(rxMutex);
    if (rxBuf.size() < total) return false;
    out.assign(rxBuf.begin(), rxBuf.begin() + total);
    rxBuf.erase(rxBuf.begin(), rxBuf.begin() + total);
    return true;
}

// Send what publish() / subscribe() / unsubscribe() queued. Nothing here waits.
void MQTTClient::Impl::webFlushQueue() {
    for (;;) {
        OutMsg m;
        {
            std::lock_guard<std::mutex> lk(sendMutex);
            if (sendQueue.empty()) return;
            m = std::move(sendQueue.front());
            sendQueue.pop_front();
        }
        lwmqtt_string_t t = lwmqtt_string(m.topic.c_str());
        lwmqtt_err_t e = LWMQTT_SUCCESS;
        const char* what = "publish";
        if (m.kind == OutMsg::Kind::Publish) {
            lwmqtt_message_t lm = lwmqtt_default_message;
            lm.qos         = LWMQTT_QOS0;
            lm.retained    = m.retain;
            lm.payload     = m.payload.data();
            lm.payload_len = m.payload.size();
            lwmqtt_publish_options_t po = lwmqtt_default_publish_options;
            e = lwmqtt_publish(&lw, &po, t, lm, 1000);
        } else {
            webSendOnly = true;
            if (m.kind == OutMsg::Kind::Subscribe) {
                what = "subscribe";
                lwmqtt_qos_t q = (lwmqtt_qos_t)m.qos;
                e = lwmqtt_subscribe(&lw, 1, &t, &q, 1000);
            } else {
                what = "unsubscribe";
                e = lwmqtt_unsubscribe(&lw, 1, &t, 1000);
            }
            webSendOnly = false;
            if (e == LWMQTT_MISSING_OR_WRONG_PACKET) e = LWMQTT_SUCCESS;  // sent, ack comes later
        }
        if (e == LWMQTT_NETWORK_FAILED_WRITE) {
            webFail(std::string(what) + ": write failed, connection lost");
            return;
        }
        if (e != LWMQTT_SUCCESS) {
            enqueueError(std::string(what) + ": lwmqtt error " + std::to_string((int)e));
        }
    }
}

void MQTTClient::Impl::pumpWeb() {
    switch (webState) {
        case WebState::Idle:
            return;

        case WebState::RetryWait:
            if (nowMs() >= webDeadline) webStartAttempt(false);
            return;

        case WebState::TransportConnecting: {
            if (wsOpen) {
                // The WebSocket is open: send CONNECT. lwmqtt would now wait
                // for CONNACK; webSendOnly makes it return right after the write.
                lwmqtt_return_code_t rc = LWMQTT_UNKNOWN_RETURN_CODE;
                webSendOnly = true;
                lwmqtt_err_t e = connectPacket(1000, rc);
                webSendOnly = false;
                if (e != LWMQTT_MISSING_OR_WRONG_PACKET) {
                    webFail("CONNECT failed err=" + std::to_string((int)e));
                    return;
                }
                webState = WebState::AwaitConnack;
                webDeadline = nowMs() + lastTimeoutMs;
            } else if (rxClosed) {
                webFail("transport connect failed: the WebSocket closed before it opened "
                       "(broker down, wrong port or path, ws:// vs wss:// mismatch, or a TLS error)");
            } else if (nowMs() >= webDeadline) {
                webFail("transport connect timeout");
            }
            return;
        }

        case WebState::AwaitConnack: {
            size_t total = 0;
            const int r = webPeekPacket(total);
            if (r < 0) { webFail("malformed packet while waiting for CONNACK"); return; }
            if (r == 1) {
                std::vector<uint8_t> pkt;
                webTakePacket(pkt, total);
                if ((pkt[0] >> 4) != PKT_CONNACK || pkt.size() != 4) {
                    webFail("CONNECT failed: broker did not answer with CONNACK");
                } else if (pkt[3] != LWMQTT_CONNECTION_ACCEPTED) {
                    webFail("CONNECT failed rc=" + std::to_string((int)pkt[3]));
                } else {
                    connected = true;
                    webState = WebState::Connected;
                    enqueueConnect();
                    webFlushQueue();
                }
                return;
            }
            if (!wsOpen || rxClosed) {
                webFail("connection closed before CONNACK");
            } else if (nowMs() >= webDeadline) {
                webFail("CONNECT timeout (no CONNACK)");
            }
            return;
        }

        case WebState::Connected:
            break;
    }

    // ---- Connected: receive, keep-alive, send --------------------------------
    // Packets are handled before a transport close is looked at, so the last
    // PUBLISH before a FIN is not lost.
    for (size_t i = 0; i < WEB_MAX_PACKETS_PER_FRAME; i++) {
        size_t total = 0;
        const int r = webPeekPacket(total);
        if (r == 0) break;
        if (r < 0) { webFail("incoming packet malformed or larger than the receive buffer"); return; }

        uint8_t type;
        {
            std::lock_guard<std::mutex> lk(rxMutex);
            type = rxBuf[0] >> 4;
        }
        if (type == PKT_SUBACK || type == PKT_UNSUBACK || total > BUF) {
            // Acks nobody waits for here, and packets lwmqtt's read buffer
            // cannot hold (dropped, as lwmqtt_drop_overflow does on native).
            std::vector<uint8_t> pkt;
            webTakePacket(pkt, total);
            if (type == PKT_SUBACK && !pkt.empty() && pkt.back() == 0x80) {
                enqueueError("subscribe refused by the broker");
            }
            continue;
        }
        // Whole packet is buffered, so lwmqtt reads it without waiting. It
        // calls msgCb for PUBLISH and answers QoS 1/2 on its own.
        lwmqtt_err_t e = lwmqtt_yield(&lw, 0, 100);
        if (e != LWMQTT_SUCCESS) {
            webFail("lwmqtt_yield: " + std::to_string((int)e));
            return;
        }
    }

    if (!connected || rxClosed) { webFail(""); return; }   // peer closed; onDisconnect was queued

    lwmqtt_err_t e = lwmqtt_keep_alive(&lw, 100);
    if (e != LWMQTT_SUCCESS) {
        webFail("lwmqtt_keep_alive: " + std::to_string((int)e));
        return;
    }
    webFlushQueue();
}

#endif // __EMSCRIPTEN__

} // namespace tcx::mqtt
