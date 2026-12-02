#pragma once
#include <stdbool.h>
#include <string.h>

#include "sdkconfig.h"

/* Set with `idf.py menuconfig` -> "MQTT broker" (main/Kconfig.projbuild). */
#define MQTT_USER CONFIG_BROKER_MQTT_USER
#define MQTT_PASS CONFIG_BROKER_MQTT_PASSWORD

/**
 * @brief Check if the provided username and password are valid.
 */
static inline bool auth_verify(const char* username, const char* password) {
    if (username == NULL || password == NULL) return false;
    return (strcmp(username, MQTT_USER) == 0 && strcmp(password, MQTT_PASS) == 0);
}
