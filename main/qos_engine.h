#pragma once
#include "broker.h"

void qos_engine_deliver(mqtt_client_t* client, const mqtt_message_t* msg, uint8_t granted_qos);
