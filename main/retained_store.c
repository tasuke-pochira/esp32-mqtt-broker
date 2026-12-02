#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include "freertos/FreeRTOS.h"
#include "retained_store.h"
#include "nvs_flash.h"
#include "esp_log.h"
#include "qos_engine.h"
#include "topic_trie.h"

static const char* TAG = "retained";
static const char* NVS_NAMESPACE = "mqtt_retained";

// We use CRC32 of the topic as the NVS key (hex string)
static void get_nvs_key(const char* topic, char* key_out) {
    uint32_t hash = 0;
    const char* p = topic;
    while (*p) {
        hash = (hash * 31) + *p++;
    }
    snprintf(key_out, 16, "%08X", (unsigned int)hash);
}

void retained_store_set(const mqtt_message_t* msg) {
    nvs_handle_t handle;
    char key[16];
    get_nvs_key(msg->topic, key);

    esp_err_t err = nvs_open(NVS_NAMESPACE, NVS_READWRITE, &handle);
    if (err != ESP_OK) return;

    // We store the whole mqtt_message_t as a blob
    nvs_set_blob(handle, key, msg, sizeof(mqtt_message_t));
    nvs_commit(handle);
    nvs_close(handle);
    
    ESP_LOGI(TAG, "Stored retained message for topic: %s", msg->topic);
}

void retained_store_delete(const char* topic) {
    nvs_handle_t handle;
    char key[16];
    get_nvs_key(topic, key);

    esp_err_t err = nvs_open(NVS_NAMESPACE, NVS_READWRITE, &handle);
    if (err != ESP_OK) return;

    nvs_erase_key(handle, key);
    nvs_commit(handle);
    nvs_close(handle);
    
    ESP_LOGI(TAG, "Deleted retained message for topic: %s", topic);
}

void retained_store_deliver_matching(mqtt_client_t* client, const char* filter) {
    nvs_iterator_t it = NULL;
    esp_err_t res = nvs_entry_find("nvs", NVS_NAMESPACE, NVS_TYPE_BLOB, &it);
    if (res != ESP_OK || it == NULL) return;

    nvs_handle_t handle;
    if (nvs_open(NVS_NAMESPACE, NVS_READONLY, &handle) != ESP_OK) {
        nvs_release_iterator(it);
        return;
    }

    while (it != NULL) {
        nvs_entry_info_t info;
        nvs_entry_info(it, &info);
        
        mqtt_message_t msg;
        size_t size = sizeof(msg);
        if (nvs_get_blob(handle, info.key, &msg, &size) == ESP_OK) {
            if (topic_match(filter, msg.topic)) {
                 qos_engine_deliver(client, &msg, 1);
            }
        }
        
        res = nvs_entry_next(&it);
        if (res != ESP_OK) {
            it = NULL;
        }
    }

    nvs_close(handle);
    if (it != NULL) nvs_release_iterator(it);
}

void retained_store_deliver_all(mqtt_client_t* client) {
    // This would iterate all subscriptions of the client and call deliver_matching
    // Since we don't store client subscriptions yet in Phase 6, we'll implement this later.
    ESP_LOGI(TAG, "deliver_all called for client %s (not implemented yet)", client->client_id);
}
