#include <string.h>
#include "session_manager.h"
#include "nvs_flash.h"
#include "esp_log.h"

static const char* TAG = "session";
static const char* NVS_NAMESPACE = "mqtt_sessions";

// Helper to generate a 15-char NVS key from a client ID
static void get_nvs_key(const char* client_id, char* key_out) {
    // NVS keys are max 15 chars. We'll use the first 15 chars of the client ID.
    // For a more robust solution, use a hash.
    strncpy(key_out, client_id, 15);
    key_out[15] = '\0';
}

bool session_manager_restore(mqtt_client_t* client) {
    nvs_handle_t handle;
    char key[16];
    get_nvs_key(client->client_id, key);

    esp_err_t err = nvs_open(NVS_NAMESPACE, NVS_READONLY, &handle);
    if (err != ESP_OK) return false;

    uint16_t next_pid = 0;
    err = nvs_get_u16(handle, key, &next_pid);
    nvs_close(handle);

    if (err == ESP_OK) {
        client->next_packet_id = next_pid;
        ESP_LOGI(TAG, "Restored session for client %s (next_pid: %d)", client->client_id, next_pid);
        return true;
    }

    return false;
}

void session_manager_save(mqtt_client_t* client) {
    if (client->clean_session) return;

    nvs_handle_t handle;
    char key[16];
    get_nvs_key(client->client_id, key);

    esp_err_t err = nvs_open(NVS_NAMESPACE, NVS_READWRITE, &handle);
    if (err != ESP_OK) return;

    nvs_set_u16(handle, key, client->next_packet_id);
    nvs_commit(handle);
    nvs_close(handle);
    
    ESP_LOGI(TAG, "Saved session for client %s (next_pid: %d)", client->client_id, client->next_packet_id);
}

void session_manager_clear(const char* client_id) {
    nvs_handle_t handle;
    char key[16];
    get_nvs_key(client_id, key);

    esp_err_t err = nvs_open(NVS_NAMESPACE, NVS_READWRITE, &handle);
    if (err != ESP_OK) return;

    nvs_erase_key(handle, key);
    nvs_commit(handle);
    nvs_close(handle);
    
    ESP_LOGI(TAG, "Cleared session for client %s", client_id);
}
