#pragma once

// =============================================================================
// tcxMQTTClient.h - MQTT 3.1.1 client (lwmqtt + TrussC TcpClient; Web: browser WebSocket)
// =============================================================================
// Two usage patterns supported:
//   - async: register listeners on the Event<T> members (RAII, see TrussC docs)
//   - sync : call hasNewMessage() / getNextMessage() in update()
// They can be mixed freely. The sync queue is allocated lazily the first
// time hasNewMessage() is called; pure async users pay no queue cost.

#include "tcxMQTTMessage.h"
#include "tc/events/tcEvent.h"
#include "tc/events/tcEventListener.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

namespace trussc { class TcpClient; }

namespace tcx::mqtt {

class MQTTClient {
public:
    // -------------------------------------------------------------------------
    // Events (async pattern)
    // -------------------------------------------------------------------------
    ::trussc::Event<MQTTMessage> onMessage;       // Published message arrived
    ::trussc::Event<void>        onConnect;       // CONNACK accepted
    ::trussc::Event<void>        onDisconnect;    // Socket closed / lost
    ::trussc::Event<std::string> onError;         // Protocol or transport error

    // -------------------------------------------------------------------------
    // Lifecycle
    // -------------------------------------------------------------------------
    MQTTClient();
    ~MQTTClient();

    MQTTClient(const MQTTClient&) = delete;
    MQTTClient& operator=(const MQTTClient&) = delete;

    // Connect to broker. Blocks until CONNACK or timeout (default 5s).
    // clientId empty -> auto-generated. username empty -> anonymous.
    //
    // Web: never blocks. Returns true when the connection attempt has
    // STARTED; the result arrives over the next frames (call update() every
    // frame): onConnect / isConnected() on success, onError on failure.
    // publish() and subscribe() may be called right after connect() returns;
    // they are queued and sent once connected. `host` may carry a path
    // ("broker.example.com/mqtt") for brokers that serve MQTT on one.
    //
    // Web: the WebSocket scheme is written in `host`:
    //   mqtt.connect("broker.example.com", 9001);                  // ws://
    //   mqtt.connect("ws://broker.example.com/mqtt", 9001);        // ws://
    //   mqtt.connect("wss://broker.example.com/mqtt", 443);        // TLS
    // No scheme means ws://. Clients in one app can use different schemes.
    // Native: a host starting with ws:// or wss:// makes connect() return false
    // and fire one onError (WebSocket URLs are Web-only; for TLS use
    // setTransport() with tcxTls). A host without a scheme works as always.
    bool connect(const std::string& host, int port,
                 const std::string& clientId = "",
                 const std::string& username = "",
                 const std::string& password = "",
                 int timeoutMs = 5000);

    // Tear down connection. Safe to call multiple times.
    void disconnect();

    bool isConnected() const;

    // -------------------------------------------------------------------------
    // Pub/Sub
    // -------------------------------------------------------------------------
    // Web: returns true when the request is queued; the broker's refusal
    // (if any) arrives later through onError.
    bool subscribe(const std::string& topic, int qos = 0);
    bool unsubscribe(const std::string& topic);

    // Non-blocking: copies the payload into an internal send queue and
    // returns. A dedicated send thread performs the actual MQTT publish on
    // the wire, so callers are decoupled from broker / network latency.
    //   - Returns true when the message is enqueued (or false if not
    //     connected or qos is out of range).
    //   - Returned-true does NOT guarantee broker delivery — wire errors
    //     surface via onError. Suitable for fire-and-forget QoS 0; QoS 1/2
    //     in-flight bookkeeping happens internally on the send thread.
    //   - Web: only QoS 0 is supported. qos 1 or 2 returns false and fires
    //     one onError per call (no PUBACK wait is possible without blocking).
    //   - Queue is bounded (256 entries). On overflow the OLDEST queued
    //     messages are dropped, with a throttled warning log. Preview-style
    //     producers (last-value-wins) benefit; QoS 1/2 producers that need
    //     guaranteed delivery should rate-limit themselves to wire speed.
    bool publish(const std::string& topic,
                 const std::string& payload,
                 int qos = 0, bool retain = false);

    bool publish(const std::string& topic,
                 const uint8_t* data, size_t len,
                 int qos = 0, bool retain = false);

    // -------------------------------------------------------------------------
    // Polling — must be called regularly (typically in App::update())
    // -------------------------------------------------------------------------
    // Drives keep-alive PING and dispatches queued events to the main thread.
    void update();

    // -------------------------------------------------------------------------
    // Sync polling API (buffer enabled lazily on first call)
    // -------------------------------------------------------------------------
    bool   hasNewMessage();
    bool   getNextMessage(MQTTMessage& out);
    size_t numNewMessages() const;
    // Caps BOTH the sync polling queue and the async dispatch queue at
    // `size` entries each. On overflow the oldest entry is dropped.
    // Default 1024. Set higher if your app legitimately bursts more
    // events than that between update() calls; set lower for memory-
    // constrained devices.
    void   setBufferSize(size_t size);
    size_t getBufferSize() const;

    // -------------------------------------------------------------------------
    // Options (call before connect)
    // -------------------------------------------------------------------------
    void setKeepAlive(int seconds);     // default 60
    void setCleanSession(bool clean);   // default true

    // Last Will & Testament — broker publishes `payload` to `topic` if
    // this client disconnects ungracefully. Standard MQTT presence
    // pattern. Pass before connect(); takes effect on next connect.
    void setWill(const std::string& topic, const std::string& payload,
                 int qos = 0, bool retain = false);
    void clearWill();

    // Auto-reconnect — when the link drops, retry connect() on a
    // background thread with the same credentials. Disabled by default.
    // Web: same behavior from update() instead of a thread; it also retries
    // when the first attempt fails (connect() has no result to act on there).
    // On each successful reconnect, onConnect fires again; listeners
    // should re-subscribe there if they care (subscriptions are not
    // remembered by this client).
    void setAutoReconnect(bool enable, int retryIntervalMs = 5000);

    // -------------------------------------------------------------------------
    // Transport (advanced — for TLS / MQTTS)
    // -------------------------------------------------------------------------
    // Replace the default plain-TCP transport with a custom one.
    //
    // Typical use is MQTTS via the tcxTls addon:
    //
    //   #include "tcTlsClient.h"
    //   auto tls = std::make_unique<tc::TlsClient>();
    //   tls->setHostname("broker.example.com");        // SNI / cert verify
    //   // tls->setVerifyNone();                        // testing only
    //   mqtt.setTransport(std::move(tls));
    //   mqtt.connect("broker.example.com", 8883, ...);
    //
    // Must be called BEFORE connect() (or after disconnect()). Returns
    // false and ignores the transport if currently connected. Passing
    // nullptr resets to the default plain TcpClient.
    //
    // Web: a custom transport (TLS) cannot be used; this returns false and
    // fires onError. Write wss:// in the host string of connect() instead
    // (README, Web section).
    bool setTransport(std::unique_ptr<::trussc::TcpClient> transport);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace tcx::mqtt

// -----------------------------------------------------------------------------
// Backward compatibility. The canonical namespace is now `tcx::mqtt`. These
// silent aliases keep older code compiling: flat `tcx::MQTTClient` and legacy
// `trussc::MQTTClient`. DEPRECATED — removed in v1.0.0.
// (No [[deprecated]] attribute: under the usual `using namespace tc;` it would
//  warn on idiomatic unqualified use too. See tcxMQTT README for migration.)
// -----------------------------------------------------------------------------
namespace tcx    { using mqtt::MQTTClient; } // deprecated: remove at v1.0.0
namespace trussc { using tcx::mqtt::MQTTClient; } // deprecated: remove at v1.0.0
