# esp32-mqtt-broker

An MQTT 3.1.1 broker that runs **on the ESP32 itself**, written in C on ESP-IDF and FreeRTOS, with no broker library.
The ESP32 opens its own Wi-Fi access point and serves up to four MQTT clients directly; no PC, cloud or Mosquitto needed.

About 1,000 lines of C. Tested on an ESP32-WROOM-32 with ESP-IDF 5.1.

## What it does

- **Packet parser** for CONNECT, PUBLISH, PUBACK, SUBSCRIBE, UNSUBSCRIBE, PINGREQ and DISCONNECT, including the
  variable-length "remaining length" field.
- **Topic trie** for subscription matching, with the `+` (single level) and `#` (multi level) wildcards.
- **QoS 0 and QoS 1**: QoS 1 messages are acknowledged with PUBACK; the effective QoS is the lower of publish and
  subscription QoS.
- **Sessions**: client ID, clean-session flag, keep-alive (a client that stays silent for 1.5 × its keep-alive interval
  is disconnected).
- **Retained messages**, stored in NVS flash so they survive a reboot, and delivered to new matching subscribers.
- **User name and password check** in CONNECT.
- **Concurrency**: one accept task plus one FreeRTOS task per connected client, over lwIP sockets.

```
 MQTT clients ──Wi-Fi──► ESP32 access point 192.168.4.1:1883
                              │
                   accept task (lwIP socket)
                              │ one FreeRTOS task per client
                              ▼
          packet parser ──► session manager ──► topic trie ──► QoS engine ──► subscribers
                                                   │
                                          retained store (NVS)
```

## Limits (on purpose, for a microcontroller)

| | |
|---|---|
| Clients | 4 at the same time |
| Topic length / payload | 128 bytes / 512 bytes |
| QoS 2 | not implemented (no PUBREC/PUBREL flow); use QoS 0 or 1 |
| Will messages | parsed, not published |
| TLS | none: use it only on a network you trust |

## Build and flash

Needs [ESP-IDF](https://docs.espressif.com/projects/esp-idf/en/stable/esp32/get-started/) 5.1 or newer.

```bash
idf.py set-target esp32
idf.py menuconfig          # "MQTT broker": Wi-Fi name and password, MQTT user and password
idf.py build flash monitor
```

**Change the default passwords in `menuconfig` before you use the broker.** The defaults are placeholders.

## Try it

Connect a laptop to the ESP32's Wi-Fi, then in two terminals (Mosquitto client tools):

```bash
mosquitto_sub -h 192.168.4.1 -t 'sensors/#' -u admin -P <your-password> -v
mosquitto_pub -h 192.168.4.1 -t sensors/room1/temp -m 21.5 -q 1 -u admin -P <your-password>
mosquitto_pub -h 192.168.4.1 -t status/broker -m online -r -u admin -P <your-password>   # retained
```

The serial monitor shows clients connecting, subscriptions and message flow.

## Code map (`main/`)

| File | Does |
|---|---|
| `main.c` | NVS init, Wi-Fi access point, starts the TCP server |
| `tcp_server.c` | Accept task, one client task per connection, receive loop with keep-alive timeout |
| `mqtt_parser.c` | Packet decoding and responses (CONNACK, SUBACK, UNSUBACK, PINGRESP) |
| `topic_trie.c` | Subscription tree and wildcard matching |
| `qos_engine.c` | Builds and sends PUBLISH to subscribers, QoS 0/1 |
| `session_manager.c` | Client sessions |
| `retained_store.c` | Retained messages in NVS (key: CRC32 of the topic) |
| `auth.h`, `Kconfig.projbuild` | Credentials, set in menuconfig |

## Licence

MIT, see `LICENSE`.
