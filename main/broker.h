#pragma once
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include "freertos/FreeRTOS.h"
#include "freertos/queue.h"
#include "freertos/semphr.h"

#define MAX_CLIENTS        4
#define MAX_CLIENT_ID_LEN  24
#define MAX_TOPIC_LEN      128
#define MAX_PAYLOAD_LEN    512
#define KEEP_ALIVE_FACTOR  1.5f

// MQTT 3.1.1 control packet types
#define MQTT_CONNECT     0x10
#define MQTT_CONNACK     0x20
#define MQTT_PUBLISH     0x30
#define MQTT_PUBACK      0x40
#define MQTT_SUBSCRIBE   0x82
#define MQTT_SUBACK      0x90
#define MQTT_UNSUBSCRIBE 0xA2
#define MQTT_UNSUBACK    0xB0
#define MQTT_PINGREQ     0xC0
#define MQTT_PINGRESP    0xD0
#define MQTT_DISCONNECT  0xE0

typedef struct {
    int      socket;
    char     client_id[MAX_CLIENT_ID_LEN];
    uint16_t keep_alive_secs;
    bool     clean_session;
    bool     connected;
    uint16_t next_packet_id;
    QueueHandle_t outbound_queue;
} mqtt_client_t;

typedef struct {
    char     topic[MAX_TOPIC_LEN];
    uint8_t  payload[MAX_PAYLOAD_LEN];
    uint16_t payload_len;
    uint8_t  qos;
    bool     retain;
    uint16_t packet_id;
} mqtt_message_t;

extern mqtt_client_t g_clients[MAX_CLIENTS];
extern portMUX_TYPE  g_clients_mux;
