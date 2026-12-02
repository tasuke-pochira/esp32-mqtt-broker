#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <stdio.h>
#include "esp_log.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "broker.h"
#include "mqtt_parser.h"

static const char* TAG = "tcp";

mqtt_client_t    g_clients[MAX_CLIENTS] = {0};
portMUX_TYPE     g_clients_mux = portMUX_INITIALIZER_UNLOCKED;

static int alloc_client_slot(int sock) {
    taskENTER_CRITICAL(&g_clients_mux);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!g_clients[i].connected) {
            memset(&g_clients[i], 0, sizeof(mqtt_client_t));
            g_clients[i].socket = sock;
            g_clients[i].connected = true;
            g_clients[i].outbound_queue = xQueueCreate(16, sizeof(mqtt_message_t));
            taskEXIT_CRITICAL(&g_clients_mux);
            return i;
        }
    }
    taskEXIT_CRITICAL(&g_clients_mux);
    return -1;
}

static void client_task(void* arg) {
    int slot = (int)(intptr_t)arg;
    ESP_LOGI(TAG, "Starting client task for slot %d", slot);
    
    mqtt_client_handler(&g_clients[slot]);

    // Cleanup
    ESP_LOGI(TAG, "Cleaning up client task for slot %d", slot);
    
    int sock = g_clients[slot].socket;
    QueueHandle_t q = g_clients[slot].outbound_queue;

    taskENTER_CRITICAL(&g_clients_mux);
    g_clients[slot].socket = -1;
    g_clients[slot].outbound_queue = NULL;
    g_clients[slot].connected = false;
    taskEXIT_CRITICAL(&g_clients_mux);

    if (sock >= 0) close(sock);
    if (q) vQueueDelete(q);
    
    vTaskDelete(NULL);
}

static void accept_task(void* arg) {
    int port = (int)(intptr_t)arg;
    int server_sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (server_sock < 0) {
        ESP_LOGE(TAG, "Unable to create socket: errno %d", errno);
        vTaskDelete(NULL);
        return;
    }

    struct sockaddr_in addr = {
        .sin_family      = AF_INET,
        .sin_addr.s_addr = htonl(INADDR_ANY),
        .sin_port        = htons(port),
    };

    int opt = 1;
    setsockopt(server_sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    if (bind(server_sock, (struct sockaddr*)&addr, sizeof(addr)) != 0) {
        ESP_LOGE(TAG, "Socket unable to bind: errno %d", errno);
        close(server_sock);
        vTaskDelete(NULL);
        return;
    }

    if (listen(server_sock, MAX_CLIENTS) != 0) {
        ESP_LOGE(TAG, "Error occurred during listen: errno %d", errno);
        close(server_sock);
        vTaskDelete(NULL);
        return;
    }

    ESP_LOGI(TAG, "Listening on port %d", port);

    while (1) {
        struct sockaddr_in client_addr;
        socklen_t addr_len = sizeof(client_addr);
        int client_sock = accept(server_sock, (struct sockaddr*)&client_addr, &addr_len);
        if (client_sock < 0) {
            ESP_LOGE(TAG, "Unable to accept connection: errno %d", errno);
            continue;
        }

        int slot = alloc_client_slot(client_sock);
        if (slot < 0) {
            ESP_LOGW(TAG, "Max clients reached - rejecting connection");
            close(client_sock);
            continue;
        }

        char task_name[32];
        snprintf(task_name, sizeof(task_name), "mqtt_c%d", slot);
        xTaskCreate(client_task, task_name, 4096, (void*)(intptr_t)slot, 5, NULL);
        ESP_LOGI(TAG, "Client accepted on slot %d", slot);
    }
}

void tcp_server_start(int port) {
    xTaskCreate(accept_task, "tcp_accept", 4096, (void*)(intptr_t)port, 6, NULL);
}
