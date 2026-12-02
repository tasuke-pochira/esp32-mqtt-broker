#pragma once
#include "broker.h"

bool session_manager_restore(mqtt_client_t* client);
void session_manager_save(mqtt_client_t* client);
void session_manager_clear(const char* client_id);
