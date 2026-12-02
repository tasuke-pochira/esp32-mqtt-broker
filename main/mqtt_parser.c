#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include "lwip/sockets.h"
#include "freertos/FreeRTOS.h"
#include "esp_log.h"
#include "mqtt_parser.h"
#include "topic_trie.h"
#include "session_manager.h"
#include "qos_engine.h"
#include "retained_store.h"
#include "auth.h"

static const char* TAG = "mqtt";


// CONNACK return codes
#define CONNACK_ACCEPTED          0x00
#define CONNACK_BAD_PROTOCOL      0x01
#define CONNACK_ID_REJECTED       0x02
#define CONNACK_SERVER_UNAVAIL    0x03
#define CONNACK_BAD_CREDENTIALS   0x04
#define CONNACK_NOT_AUTHORIZED    0x05

/* Read exactly n bytes from socket — handles partial TCP reads */
static int recv_exact(int sock, uint8_t* buf, int n) {
    int total = 0;
    while (total < n) {
        int r = recv(sock, buf + total, n - total, 0);
        if (r <= 0) return -1;  // disconnected or error
        total += r;
    }
    return total;
}

/* Decode MQTT remaining length field (1–4 bytes, 7-bit encoding) */
static int decode_remaining_length(int sock, uint32_t* out_len) {
    uint32_t value = 0;
    uint32_t multiplier = 1;
    uint8_t  byte;
    int      count = 0;

    do {
        if (recv_exact(sock, &byte, 1) < 0) return -1;
        value += (byte & 0x7F) * multiplier;
        multiplier *= 128;
        if (++count > 4) return -1;  // malformed
    } while (byte & 0x80);          // continuation bit set

    *out_len = value;
    return count;
}

/* Read a UTF-8 string from MQTT packet (2-byte length prefix + data) */
static int read_mqtt_string(uint8_t* buf, int buf_max,
                            const uint8_t* pkt, int* offset, uint32_t pkt_len) {
    if (!pkt || *offset + 2 > pkt_len) return -1;
    uint16_t len = (pkt[*offset] << 8) | pkt[*offset + 1];
    *offset += 2;
    if (*offset + len > pkt_len) return -1;
    if (len >= buf_max) return -1;
    memcpy(buf, pkt + *offset, len);
    buf[len] = '\0';
    *offset += len;
    return len;
}

static void handle_connect(mqtt_client_t* client, uint8_t* pkt, uint32_t len) {
    int offset = 0;
    char username[32] = {0};
    char password[32] = {0};

    // Protocol name: "MQTT"
    char proto_name[16];
    if (read_mqtt_string((uint8_t*)proto_name, sizeof(proto_name), pkt, &offset, len) < 0) return;

    if (offset >= len) return;
    uint8_t proto_level = pkt[offset++];   // must be 4 for MQTT 3.1.1
    if (proto_level != 4) {
        uint8_t connack[] = {MQTT_CONNACK, 0x02, 0x00, CONNACK_BAD_PROTOCOL};
        send(client->socket, connack, sizeof(connack), 0);
        return;
    }

    if (offset >= len) return;
    uint8_t connect_flags = pkt[offset++];
    client->clean_session = (connect_flags >> 1) & 0x01;
    bool    has_will      = (connect_flags >> 2) & 0x01;
    // uint8_t will_qos    = (connect_flags >> 3) & 0x03;
    bool    has_password  = (connect_flags >> 6) & 0x01;
    bool    has_username  = (connect_flags >> 7) & 0x01;

    if (offset + 2 > len) return;
    client->keep_alive_secs = (pkt[offset] << 8) | pkt[offset+1];
    offset += 2;

    // Client ID
    if (read_mqtt_string((uint8_t*)client->client_id, sizeof(client->client_id),
                     pkt, &offset, len) < 0) return;

    // Skip Will field (must come before Username/Password in MQTT 3.1.1)
    char scratch[64];
    if (has_will) {
        if (read_mqtt_string((uint8_t*)scratch, sizeof(scratch), pkt, &offset, len) < 0) return; // topic
        if (read_mqtt_string((uint8_t*)scratch, sizeof(scratch), pkt, &offset, len) < 0) return; // message
    }

    if (has_username) {
        if (read_mqtt_string((uint8_t*)username, sizeof(username), pkt, &offset, len) < 0) return;
    }
    if (has_password) {
        if (read_mqtt_string((uint8_t*)password, sizeof(password), pkt, &offset, len) < 0) return;
    }

    // Authentication check
    if (!auth_verify(username, password)) {
        ESP_LOGW(TAG, "Authentication failed for client %s (user_len=%d, pass_len=%d)", 
                 client->client_id, (int)strlen(username), (int)strlen(password));
        uint8_t connack[] = {MQTT_CONNACK, 0x02, 0x00, CONNACK_BAD_CREDENTIALS};
        send(client->socket, connack, sizeof(connack), 0);
        client->connected = false;
        return;
    }

    bool session_present = false;
    if (!client->clean_session) {
        session_present = session_manager_restore(client);
    } else {
        session_manager_clear(client->client_id);
    }

    uint8_t connack[] = {
        MQTT_CONNACK,
        0x02,
        session_present ? 0x01 : 0x00,
        CONNACK_ACCEPTED
    };
    send(client->socket, connack, sizeof(connack), 0);

    retained_store_deliver_all(client);

    ESP_LOGI(TAG, "CONNECT: id='%s' keepalive=%ds clean=%d",
             client->client_id, client->keep_alive_secs, client->clean_session);
}

static void handle_publish(mqtt_client_t* client, uint8_t first_byte,
                            uint8_t* pkt, uint32_t len) {
    uint8_t qos    = (first_byte >> 1) & 0x03;
    bool    retain = first_byte & 0x01;
    // bool dup    = (first_byte >> 3) & 0x01;

    int offset = 0;
    char topic[MAX_TOPIC_LEN];
    if (read_mqtt_string((uint8_t*)topic, sizeof(topic), pkt, &offset, len) < 0) return;

    uint16_t packet_id = 0;
    if (qos > 0) {
        if (offset + 2 > len) return;
        packet_id = (pkt[offset] << 8) | pkt[offset+1];
        offset += 2;
    }

    uint16_t payload_len = len - offset;
    mqtt_message_t msg = {0};
    strncpy(msg.topic, topic, MAX_TOPIC_LEN - 1);
    if (payload_len > MAX_PAYLOAD_LEN) payload_len = MAX_PAYLOAD_LEN;
    memcpy(msg.payload, pkt + offset, payload_len);
    msg.payload_len = payload_len;
    msg.qos         = qos;
    msg.retain      = retain;
    msg.packet_id   = packet_id;

    ESP_LOGI(TAG, "PUBLISH: topic='%s' qos=%d len=%d retain=%d",
             topic, qos, payload_len, retain);

    if (retain) {
        if (payload_len > 0)
            retained_store_set(&msg);
        else
            retained_store_delete(topic);
    }

    topic_trie_route(&msg);

    if (qos == 1) {
        uint8_t puback[] = {MQTT_PUBACK, 0x02,
                            (packet_id >> 8) & 0xFF, packet_id & 0xFF};
        send(client->socket, puback, sizeof(puback), 0);
    }
}

static void handle_subscribe(mqtt_client_t* client, uint8_t* pkt, uint32_t len) {
    int offset = 0;
    if (offset + 2 > len) return;
    uint16_t packet_id = (pkt[offset] << 8) | pkt[offset+1];
    offset += 2;

    uint8_t suback[MAX_CLIENTS + 4];
    suback[0] = MQTT_SUBACK;
    // suback[1] = remaining length (filled later)
    suback[2] = (packet_id >> 8) & 0xFF;
    suback[3] = packet_id & 0xFF;
    int suback_payload_offset = 4;

    while (offset < len) {
        char filter[MAX_TOPIC_LEN];
        int flen = read_mqtt_string((uint8_t*)filter, sizeof(filter), pkt, &offset, len);
        if (flen < 0) break;
        if (offset >= len) break;
        uint8_t requested_qos = pkt[offset++] & 0x03;

        uint8_t granted_qos = topic_trie_subscribe(filter, client, requested_qos);
        suback[suback_payload_offset++] = granted_qos;

        ESP_LOGI(TAG, "SUBSCRIBE: client='%s' filter='%s' qos=%d",
                 client->client_id, filter, granted_qos);

        retained_store_deliver_matching(client, filter);
    }

    suback[1] = suback_payload_offset - 2;
    send(client->socket, suback, suback_payload_offset, 0);
}

static void handle_unsubscribe(mqtt_client_t* client, uint8_t* pkt, uint32_t len) {
    int offset = 0;
    if (offset + 2 > len) return;
    uint16_t packet_id = (pkt[offset] << 8) | pkt[offset+1];
    offset += 2;

    while (offset < len) {
        char filter[MAX_TOPIC_LEN];
        int flen = read_mqtt_string((uint8_t*)filter, sizeof(filter), pkt, &offset, len);
        if (flen < 0) break;

        topic_trie_unsubscribe(filter, client);
        ESP_LOGI(TAG, "UNSUBSCRIBE: client='%s' filter='%s'", client->client_id, filter);
    }

    uint8_t unsuback[] = {MQTT_UNSUBACK, 0x02, (packet_id >> 8) & 0xFF, packet_id & 0xFF};
    send(client->socket, unsuback, sizeof(unsuback), 0);
}

void mqtt_client_handler(mqtt_client_t* client) {
    uint8_t  fixed_header[1];
    uint32_t remaining_len;

    // Set socket receive timeout
    struct timeval tv = {
        .tv_sec  = (long)(client->keep_alive_secs > 0 ? client->keep_alive_secs * KEEP_ALIVE_FACTOR : 60),
        .tv_usec = 0
    };
    setsockopt(client->socket, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    while (client->connected) {
        if (recv_exact(client->socket, fixed_header, 1) < 0) break;

        if (decode_remaining_length(client->socket, &remaining_len) < 0) break;

        uint8_t* pkt = NULL;
        if (remaining_len > 0) {
            pkt = malloc(remaining_len);
            if (!pkt) {
                ESP_LOGE(TAG, "Failed to allocate memory for packet (%lu bytes)", remaining_len);
                break;
            }
            if (recv_exact(client->socket, pkt, remaining_len) < 0) {
                free(pkt);
                break;
            }
        }

        uint8_t pkt_type = fixed_header[0] & 0xF0;

        switch (pkt_type) {
            case MQTT_CONNECT:     handle_connect(client, pkt, remaining_len);      break;
            case MQTT_PUBLISH:     handle_publish(client, fixed_header[0],
                                                  pkt, remaining_len);              break;
            case MQTT_SUBSCRIBE:   handle_subscribe(client, pkt, remaining_len);    break;
            case MQTT_UNSUBSCRIBE: handle_unsubscribe(client, pkt, remaining_len);  break;
            case MQTT_PINGREQ: {
                uint8_t pingresp[] = {MQTT_PINGRESP, 0x00};
                send(client->socket, pingresp, 2, 0);
                break;
            }
            case MQTT_DISCONNECT:
                ESP_LOGI(TAG, "DISCONNECT: client='%s'", client->client_id);
                client->connected = false;
                break;
            default:
                ESP_LOGW(TAG, "Unknown packet type: 0x%02X", pkt_type);
        }
        
        if (pkt) free(pkt);
        if (!client->connected) break;
    }

    topic_trie_unsubscribe_all(client);
    if (!client->clean_session) session_manager_save(client);
    ESP_LOGI(TAG, "Client '%s' disconnected", client->client_id);
}
