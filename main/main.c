#include <string.h>
#include "esp_wifi.h"
#include "esp_event.h"
#include "nvs_flash.h"
#include "esp_log.h"
#include "esp_mac.h"
#include "tcp_server.h"

#include "sdkconfig.h"
#include "broker.h"

/* Set with `idf.py menuconfig` -> "MQTT broker" (main/Kconfig.projbuild). */
#define AP_SSID      CONFIG_BROKER_AP_SSID
#define AP_PASSWORD  CONFIG_BROKER_AP_PASSWORD
#define AP_CHANNEL   CONFIG_BROKER_AP_CHANNEL
#define AP_MAX_CONN  MAX_CLIENTS

static const char* TAG = "main";

static void wifi_event_handler(void* arg, esp_event_base_t base,
                               int32_t id, void* data) {
    if (id == WIFI_EVENT_AP_STACONNECTED) {
        wifi_event_ap_staconnected_t* e = (wifi_event_ap_staconnected_t*)data;
        ESP_LOGI(TAG, "Client connected: " MACSTR, MAC2STR(e->mac));
    } else if (id == WIFI_EVENT_AP_STADISCONNECTED) {
        wifi_event_ap_stadisconnected_t* e = (wifi_event_ap_stadisconnected_t*)data;
        ESP_LOGI(TAG, "Client disconnected: " MACSTR, MAC2STR(e->mac));
    }
}

void wifi_init_ap(void) {
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    esp_netif_create_default_wifi_ap();

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));

    ESP_ERROR_CHECK(esp_event_handler_register(
        WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL));

    wifi_config_t wifi_cfg = {
        .ap = {
            .channel        = AP_CHANNEL,
            .authmode       = WIFI_AUTH_WPA2_PSK,
            .max_connection = AP_MAX_CONN,
        },
    };
    memcpy(wifi_cfg.ap.ssid, AP_SSID, strlen(AP_SSID));
    wifi_cfg.ap.ssid_len = strlen(AP_SSID);
    if (strlen(AP_PASSWORD) > 0) {
        memcpy(wifi_cfg.ap.password, AP_PASSWORD, strlen(AP_PASSWORD));
    } else {
        wifi_cfg.ap.authmode = WIFI_AUTH_OPEN;
    }

    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_AP));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_AP, &wifi_cfg));
    ESP_ERROR_CHECK(esp_wifi_start());

    ESP_LOGI(TAG, "AP started - SSID: %s | IP: 192.168.4.1 | Port: 1883", AP_SSID);
}

void app_main(void) {
    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ret = nvs_flash_init();
    }
    ESP_ERROR_CHECK(ret);

    wifi_init_ap();
    tcp_server_start(1883);
}
