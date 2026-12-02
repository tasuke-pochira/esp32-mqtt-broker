#pragma once
#include "broker.h"

void retained_store_set(const mqtt_message_t* msg);
void retained_store_delete(const char* topic);
void retained_store_deliver_all(mqtt_client_t* client);
void retained_store_deliver_matching(mqtt_client_t* client, const char* filter);
