#include <string.h>
#include <stdlib.h>
#include "freertos/FreeRTOS.h"
#include "topic_trie.h"
#include "qos_engine.h"
#include "esp_log.h"

static const char* TAG = "trie";
static trie_node_t g_root = {0};
static portMUX_TYPE g_trie_mux = portMUX_INITIALIZER_UNLOCKED;

static trie_node_t* find_or_create_child(trie_node_t* node, const char* seg) {
    for (int i = 0; i < node->child_count; i++) {
        if (strcmp(node->children[i]->segment, seg) == 0)
            return node->children[i];
    }
    if (node->child_count >= MAX_TRIE_CHILDREN) return NULL;
    
    trie_node_t* child = (trie_node_t*)calloc(1, sizeof(trie_node_t));
    if (!child) return NULL;
    
    strncpy(child->segment, seg, MAX_SEGMENT_LEN - 1);
    node->children[node->child_count++] = child;
    return child;
}

uint8_t topic_trie_subscribe(const char* filter, mqtt_client_t* client, uint8_t qos) {
    taskENTER_CRITICAL(&g_trie_mux);
    trie_node_t* node = &g_root;

    char buf[MAX_TOPIC_LEN];
    strncpy(buf, filter, sizeof(buf) - 1);
    buf[sizeof(buf) - 1] = '\0';
    
    char* saveptr;
    char* seg = strtok_r(buf, "/", &saveptr);

    while (seg) {
        node = find_or_create_child(node, seg);
        if (!node) { 
            taskEXIT_CRITICAL(&g_trie_mux); 
            return 0x80; // failure code
        }
        seg = strtok_r(NULL, "/", &saveptr);
    }

    // Add subscriber to this node
    for (int i = 0; i < node->sub_count; i++) {
        if (node->subscribers[i] == client) {
            node->sub_qos[i] = qos;
            taskEXIT_CRITICAL(&g_trie_mux);
            return qos;
        }
    }
    
    if (node->sub_count < MAX_SUBSCRIBERS) {
        node->subscribers[node->sub_count] = client;
        node->sub_qos[node->sub_count]     = qos;
        node->sub_count++;
    } else {
        taskEXIT_CRITICAL(&g_trie_mux);
        return 0x80;
    }
    
    taskEXIT_CRITICAL(&g_trie_mux);
    return qos;
}

static void match_and_deliver(trie_node_t* node, char* topic_segs[],
                               int seg_idx, int seg_count,
                               const mqtt_message_t* msg) {
    // '#' matches this level and all below
    for (int i = 0; i < node->child_count; i++) {
        if (strcmp(node->children[i]->segment, "#") == 0) {
            trie_node_t* hash = node->children[i];
            for (int s = 0; s < hash->sub_count; s++) {
                qos_engine_deliver(hash->subscribers[s], msg, hash->sub_qos[s]);
            }
        }
    }

    if (seg_idx >= seg_count) {
        // Deliver to exact matches at this node
        for (int s = 0; s < node->sub_count; s++) {
            qos_engine_deliver(node->subscribers[s], msg, node->sub_qos[s]);
        }
        return;
    }

    for (int i = 0; i < node->child_count; i++) {
        trie_node_t* child = node->children[i];
        bool wildcard_plus = strcmp(child->segment, "+") == 0;
        bool exact_match   = strcmp(child->segment, topic_segs[seg_idx]) == 0;

        if (exact_match || wildcard_plus) {
            match_and_deliver(child, topic_segs, seg_idx + 1, seg_count, msg);
        }
    }
}

void topic_trie_route(const mqtt_message_t* msg) {
    char buf[MAX_TOPIC_LEN];
    strncpy(buf, msg->topic, sizeof(buf) - 1);
    buf[sizeof(buf) - 1] = '\0';

    char* segs[16];
    int   seg_count = 0;
    char* saveptr;
    char* tok = strtok_r(buf, "/", &saveptr);
    while (tok && seg_count < 16) { 
        segs[seg_count++] = tok; 
        tok = strtok_r(NULL, "/", &saveptr); 
    }

    taskENTER_CRITICAL(&g_trie_mux);
    match_and_deliver(&g_root, segs, 0, seg_count, msg);
    taskEXIT_CRITICAL(&g_trie_mux);
}

void topic_trie_unsubscribe(const char* filter, mqtt_client_t* client) {
    taskENTER_CRITICAL(&g_trie_mux);
    trie_node_t* node = &g_root;

    char buf[MAX_TOPIC_LEN];
    strncpy(buf, filter, sizeof(buf) - 1);
    buf[sizeof(buf) - 1] = '\0';
    
    char* saveptr;
    char* seg = strtok_r(buf, "/", &saveptr);

    while (seg) {
        bool found = false;
        for (int i = 0; i < node->child_count; i++) {
            if (strcmp(node->children[i]->segment, seg) == 0) {
                node = node->children[i];
                found = true;
                break;
            }
        }
        if (!found) { taskEXIT_CRITICAL(&g_trie_mux); return; }
        seg = strtok_r(NULL, "/", &saveptr);
    }

    for (int i = 0; i < node->sub_count; i++) {
        if (node->subscribers[i] == client) {
            // Shift remaining subscribers
            for (int j = i; j < node->sub_count - 1; j++) {
                node->subscribers[j] = node->subscribers[j+1];
                node->sub_qos[j]     = node->sub_qos[j+1];
            }
            node->sub_count--;
            break;
        }
    }
    taskEXIT_CRITICAL(&g_trie_mux);
}

static void recursive_unsubscribe_all(trie_node_t* node, mqtt_client_t* client) {
    for (int i = 0; i < node->sub_count; i++) {
        if (node->subscribers[i] == client) {
            for (int j = i; j < node->sub_count - 1; j++) {
                node->subscribers[j] = node->subscribers[j+1];
                node->sub_qos[j]     = node->sub_qos[j+1];
            }
            node->sub_count--;
            i--; // check the same index again
        }
    }
    for (int i = 0; i < node->child_count; i++) {
        recursive_unsubscribe_all(node->children[i], client);
    }
}

void topic_trie_unsubscribe_all(mqtt_client_t* client) {
    taskENTER_CRITICAL(&g_trie_mux);
    recursive_unsubscribe_all(&g_root, client);
    taskEXIT_CRITICAL(&g_trie_mux);
}

bool topic_match(const char* filter, const char* topic) {
    if (!filter || !topic) return false;
    
    char f[MAX_TOPIC_LEN], t[MAX_TOPIC_LEN];
    strncpy(f, filter, sizeof(f)-1); f[sizeof(f)-1] = '\0';
    strncpy(t, topic, sizeof(t)-1); t[sizeof(t)-1] = '\0';
    
    char *f_save, *t_save;
    char *f_seg = strtok_r(f, "/", &f_save);
    char *t_seg = strtok_r(t, "/", &t_save);
    
    while (f_seg && t_seg) {
        if (strcmp(f_seg, "#") == 0) return true;
        if (strcmp(f_seg, "+") != 0 && strcmp(f_seg, t_seg) != 0) return false;
        
        f_seg = strtok_r(NULL, "/", &f_save);
        t_seg = strtok_r(NULL, "/", &t_save);
    }
    
    if (f_seg && strcmp(f_seg, "#") == 0) return true;
    return (f_seg == NULL && t_seg == NULL);
}
