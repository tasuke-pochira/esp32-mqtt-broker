#include <string.h>
#include <stdlib.h>
#include "lwip/sockets.h"
#include "esp_log.h"
#include "qos_engine.h"

static const char* TAG = "qos";

void qos_engine_deliver(mqtt_client_t* client, const mqtt_message_t* msg, uint8_t granted_qos) {
    if (!client || !client->connected) return;

    // The effective QoS is the minimum of the message QoS and the subscriber's granted QoS
    uint8_t effective_qos = (msg->qos < granted_qos) ? msg->qos : granted_qos;
    
    uint16_t topic_len = strlen(msg->topic);
    uint32_t remaining_len = 2 + topic_len + msg->payload_len;
    
    if (effective_qos > 0) {
        remaining_len += 2; // packet ID
    }

    // Fixed header + variable length field (max 4 bytes) + topic len (2) + topic + packet id (2) + payload
    uint8_t* buf = malloc(1 + 4 + remaining_len);
    if (!buf) {
        ESP_LOGE(TAG, "Failed to allocate memory for delivery");
        return;
    }

    int offset = 0;
    
    // Fixed header byte: type (PUBLISH) and flags (DUP=0, QoS, RETAIN)
    buf[offset++] = MQTT_PUBLISH | (effective_qos << 1) | (msg->retain ? 0x01 : 0x00);

    // Remaining length (variable length encoding)
    uint32_t rem = remaining_len;
    do {
        uint8_t b = rem % 128;
        rem /= 128;
        if (rem > 0) b |= 0x80;
        buf[offset++] = b;
    } while (rem > 0);

    // Topic name (UTF-8 string with 2-byte length prefix)
    buf[offset++] = (topic_len >> 8) & 0xFF;
    buf[offset++] = topic_len & 0xFF;
    memcpy(buf + offset, msg->topic, topic_len);
    offset += topic_len;

    // Packet identifier (for QoS > 0)
    if (effective_qos > 0) {
        // Use the packet ID from the original message or assign a new one for this client?
        // MQTT spec: "Each time a Client sends a new Control Packet... it MUST assign a currently unused Packet Identifier"
        // Here, the broker is sending a PUBLISH to a subscriber.
        uint16_t pid = client->next_packet_id++;
        if (client->next_packet_id == 0) client->next_packet_id = 1;
        
        buf[offset++] = (pid >> 8) & 0xFF;
        buf[offset++] = pid & 0xFF;
    }

    // Payload
    memcpy(buf + offset, msg->payload, msg->payload_len);
    offset += msg->payload_len;

    // Send the packet
    int sent = send(client->socket, buf, offset, 0);
    if (sent < 0) {
        ESP_LOGE(TAG, "Failed to send PUBLISH to client %s", client->client_id);
    } else {
        ESP_LOGI(TAG, "Delivered PUBLISH to %s (topic: %s, qos: %d, len: %d)", 
                 client->client_id, msg->topic, effective_qos, (int)msg->payload_len);
    }

    free(buf);
}
