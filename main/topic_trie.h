#pragma once
#include <stdbool.h>
#include "broker.h"

#define MAX_TRIE_CHILDREN   16
#define MAX_SEGMENT_LEN     32
#define MAX_SUBSCRIBERS     16

typedef struct trie_node {
    char                segment[MAX_SEGMENT_LEN];
    struct trie_node*   children[MAX_TRIE_CHILDREN];
    int                 child_count;

    mqtt_client_t*      subscribers[MAX_SUBSCRIBERS];
    uint8_t             sub_qos[MAX_SUBSCRIBERS];
    int                 sub_count;
} trie_node_t;

uint8_t topic_trie_subscribe(const char* filter, mqtt_client_t* client, uint8_t qos);
void    topic_trie_unsubscribe(const char* filter, mqtt_client_t* client);
void    topic_trie_unsubscribe_all(mqtt_client_t* client);
void    topic_trie_route(const mqtt_message_t* msg);
bool    topic_match(const char* filter, const char* topic);
