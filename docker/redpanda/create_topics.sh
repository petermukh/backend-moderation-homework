#!/bin/sh
set -eu

create_topic() {
    docker compose exec -T redpanda rpk topic create "$1" -p "$2" ||
        docker compose exec -T redpanda rpk topic describe "$1"
}

create_topic moderation.requests 3
create_topic moderation.requests.dlq 1
