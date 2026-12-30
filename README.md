# tcxMQTT

MQTT 3.1.1 client addon for [TrussC](https://github.com/tettou771/TrussC).
Wraps the vendored MIT-licensed [lwmqtt](https://github.com/256dpi/lwmqtt)
protocol library over TrussC's `TcpClient`, so the addon stays
platform-agnostic (Mac / Linux / Windows / iOS / Android / web — anywhere
TrussC's network layer works).

## Features

- MQTT 3.1.1 (QoS 0/1/2, retained, will, clean session)
- **Last Will & Testament** — `client.setWill(topic, payload, qos, retain)`
  for the standard online/offline presence pattern
- **Auto-reconnect** — `client.setAutoReconnect(true, retryIntervalMs)`;
  on link loss the worker thread retries `connect()` forever (or until
  `disconnect()`) and re-fires `onConnect` for each successful reattach.
  Subscriptions are not remembered — re-subscribe in your `onConnect`
  listener (see `example-asyncPubSub`).
- **Two usage patterns**, mix freely:
  - **Async**: register listeners on `Event<T>` members (`onMessage`,
    `onConnect`, `onDisconnect`, `onError`) — `EventListener` RAII
    auto-unsubscribes on destruction
  - **Sync**: poll with `hasNewMessage()` / `getNextMessage()` in your
    `update()` loop; the internal queue is allocated lazily on first
    poll, so async-only users pay no queue cost
- Username / password auth (anonymous if both empty)
- **TLS / MQTTS** via the `tcxTls` addon — see `example-tlsPubSub/`
  and the *Transport (TLS)* section below.
- **Web builds** over MQTT-over-WebSocket — see the *Web* section below.

## Install

This addon lives under `TrussC/addons/tcxMQTT/`. Add to your TrussC app's
`addons.make`:

```
tcxMQTT
```

then `trusscli update` and `trusscli build`.

## Examples

- `example-basicPubSub/` — sync polling style, plain TCP (Web: WebSocket)
- `example-asyncPubSub/` — event listener style, plain TCP (Web: WebSocket)
- `example-tlsPubSub/` — async + MQTTS over `tcxTls` (not for Web)

Both examples read broker connection details from environment variables so
passwords don't end up in the repo:

```bash
cd example-asyncPubSub
TCXMQTT_HOST=broker.example.com \
TCXMQTT_PORT=1883 \
TCXMQTT_USER=alice \
TCXMQTT_PASS=s3cret \
TCXMQTT_TOPIC=tcxMQTT/test \
  trusscli run
```

Without env vars they default to `localhost:1883` — handy for running a
throwaway `mosquitto -p 1883` locally. (Web builds have no environment
variables and default to `localhost:9001`, see *Web* below.)

## API sketch

```cpp
#include "tcxMQTT.h"
using namespace tcx;

class tcApp : public App {
    MQTTClient mqtt;
    EventListener msgListener;   // hold this — RAII unsubscribes on destruction

    void setup() override {
        msgListener = mqtt.onMessage.listen([](MQTTMessage& m){
            logNotice("MQTT") << m.topic << " -> "
                              << m.payloadAsString();
        });
        mqtt.connect("broker.example.com", 1883,
                     /*clientId*/ "", /*user*/ "alice", /*pass*/ "s3cret");
        mqtt.subscribe("hello/world");
    }

    void update() override {
        mqtt.update();           // dispatches queued events on this thread
        // or pull synchronously:
        MQTTMessage m;
        while (mqtt.getNextMessage(m)) {
            // ...
        }
    }
};
```

## Transport (TLS)

The default transport is plain TCP. To speak **MQTTS**, install the
[`tcxTls`](../tcxTls) addon (mbedTLS-based), build a `TlsClient`,
configure it, and hand it to `MQTTClient::setTransport()` BEFORE
`connect()`:

```cpp
#include "tcxMQTT.h"
#include "tcTlsClient.h"
using namespace tc;
using namespace tcx;

MQTTClient mqtt;

auto tls = std::make_unique<TlsClient>();
tls->setHostname("broker.example.com");        // SNI + cert verify
// tls->setCACertificateFile("/path/to/ca.pem"); // optional private CA
// tls->setVerifyNone();                          // testing only

mqtt.setTransport(std::move(tls));
mqtt.connect("broker.example.com", 8883, /*clientId*/ "", "alice", "s3cret");
```

`setTransport(nullptr)` resets back to plain TCP. The call is rejected
while connected — call `disconnect()` first if you want to switch
transports at runtime.

## Web (browser, Emscripten)

The addon runs in Web builds too. A browser cannot open a raw TCP socket, so
it talks to the broker over **MQTT-over-WebSocket**. The addon opens the
browser's WebSocket itself and sets the required subprotocol (`mqtt`) for
you. No link flag is needed.

**The broker needs a WebSocket listener.** For mosquitto, add two lines next
to the usual `listener 1883`:

```
listener 9001
protocol websockets
```

Then connect to that port from code (the Web build has no environment
variables, so host, port and credentials come from your code):

```cpp
// tcApp.h
MQTTClient mqtt;

// tcApp.cpp
void tcApp::setup() {
    mqtt.connect("localhost", 9001);     // returns at once
    mqtt.subscribe("hello/world");       // queued, sent when connected
}

void tcApp::update() {
    mqtt.update();                       // every frame: receives, pings, sends
}
```

`example-basicPubSub` and `example-asyncPubSub` use `localhost:9001` on Web
and run without edits against such a broker.

### How it differs from native

- **`connect()` does not block.** It returns `true` when the attempt has
  *started*; the result arrives over the next frames: `onConnect` and
  `isConnected()` on success, `onError` on failure (broker down, refused,
  wrong path, subprotocol rejected). `connect()` returns `false` only when
  the attempt could not even be started.
- **Everything is driven by `update()`.** There are no threads on the Web.
  `update()` receives, answers keep-alive pings and sends. Call it once per
  frame. Frames have to keep running: no frames means no receiving and no
  keep-alive.
- **`subscribe()` / `publish()` right after `connect()`** are queued and
  sent as soon as the broker accepts the connection (at most 256 queued
  entries, oldest dropped first). Once the connection is lost, they return
  `false` again, as on native. `subscribe()` returning `true` means "queued";
  a refusal from the broker arrives through `onError`.
- **QoS 0 only for publishing.** `publish(..., qos = 1 or 2)` returns `false`
  and fires one `onError` per call: confirming delivery would mean waiting
  for the broker's ack, which a frame-driven client cannot do without
  stalling the frame. Receiving works at any QoS (the acks are sent for you),
  so subscribing with `qos = 1` is fine.
- **Auto-reconnect** works (`setAutoReconnect(true, retryMs)`); the retry
  runs from `update()`. On Web it also retries when the *first* attempt
  fails, because `connect()` has no result to react to. Re-subscribe in
  `onConnect` as on native. Messages queued before the connection dropped
  are discarded.
- **Last Will, retained messages, wildcards, username / password** are
  unchanged.
- **Receive limits** are the same as native: packets larger than 2 KB are
  dropped, at most 1 MiB is buffered, and a malformed packet header ends
  the session.

### URL, path and TLS

On Web the WebSocket scheme is written in the host string of `connect()`.
With no scheme, or `ws://`, the page opens `ws://<host>:<port>/`. With
`wss://` it opens a TLS WebSocket. Passwords are sent in the clear over
`ws://`; use `wss://` for anything but a local broker. A page served over
`https://` is not allowed to open `ws://` (mixed content, except for
localhost), so it needs `wss://` anyway.

```cpp
// tcApp.h
MQTTClient mqtt;

// tcApp.cpp
void tcApp::setup() {
    mqtt.connect("wss://broker.example.com/mqtt", 443);
}

void tcApp::update() {
    mqtt.update();
}
```

- **A path** (brokers such as EMQX, HiveMQ or AWS IoT serve MQTT on
  `/mqtt`): put it after the host, with or without a scheme:
  `"broker.example.com/mqtt"` or `"wss://broker.example.com/mqtt"`.
- **`wss://`**: TLS is done by the browser, not by the addon, so no
  certificate code is involved. The broker needs a certificate the browser
  trusts.
- **Several clients** in one app may use different schemes, each one has its
  own WebSocket.
- **No link flag.** Older versions of this README told you to link with
  `-sWEBSOCKET_URL=wss://`. That flag is not needed and is not used any
  more; remove it from your build if you added it.
- **Native builds** do not take URLs: `connect("wss://...", port)` returns
  `false` and fires one `onError` saying WebSocket URLs are Web-only. For TLS
  on native, use `setTransport()` with `tcxTls`.
- **`setTransport()` / `tcxTls` cannot be used on Web.** `setTransport()`
  with a `TlsClient` returns `false` and fires `onError` telling you to put
  `wss://` in the host string. `example-tlsPubSub` therefore does not run on
  Web.

### Not supported / not verified on Web

- Publishing with QoS 1 / 2 (see above).
- `wss://` was tested against a local broker with a self-signed certificate
  (Chrome started with a flag that accepts it), not against a public broker
  with a certificate from a CA.
- Browsers other than Chrome, and a background tab: browsers stop calling
  `requestAnimationFrame` for hidden tabs, so no frames means no
  keep-alive pings and the broker may drop the client (with auto-reconnect it
  should come back when the tab is shown again; not tested).

## License

MIT for tcxMQTT itself (this directory).
The vendored lwmqtt is also MIT — see `src/vendor/lwmqtt/LICENSE`.
