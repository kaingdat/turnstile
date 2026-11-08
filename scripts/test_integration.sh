#!/usr/bin/env bash
set -euo pipefail

CONTAINER_NAME="turnstile-test-kafka"
KAFKA_IMAGE="confluentinc/cp-kafka:7.5.0"
CLUSTER_ID="MkU3OEVBNTcwNTJENDM2Qk"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

CERT_DIR="$(mktemp -d)"
TLS_PASSWORD="turnstile-test"

cleanup() {
    echo "Stopping Kafka container..."
    docker rm -fv "$CONTAINER_NAME" 2>/dev/null || true
    rm -rf "$CERT_DIR"
}
trap cleanup EXIT INT TERM

docker rm -fv "$CONTAINER_NAME" 2>/dev/null || true

echo "Generating test TLS certificates..."
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=turnstile-test-ca" \
    -keyout "$CERT_DIR/ca.key" -out "$CERT_DIR/ca.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" \
    -keyout "$CERT_DIR/broker.key" -out "$CERT_DIR/broker.csr" 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > "$CERT_DIR/broker.ext"
openssl x509 -req -days 1 -in "$CERT_DIR/broker.csr" -CA "$CERT_DIR/ca.crt" -CAkey "$CERT_DIR/ca.key" \
    -CAcreateserial -extfile "$CERT_DIR/broker.ext" -out "$CERT_DIR/broker.crt" 2>/dev/null
openssl pkcs12 -export -name kafka -in "$CERT_DIR/broker.crt" -inkey "$CERT_DIR/broker.key" \
    -certfile "$CERT_DIR/ca.crt" -passout "pass:$TLS_PASSWORD" -out "$CERT_DIR/broker.p12"

BROKER_SECRETS="$CERT_DIR/broker-secrets"
mkdir "$BROKER_SECRETS"
mv "$CERT_DIR/broker.p12" "$BROKER_SECRETS/"
echo "$TLS_PASSWORD" > "$BROKER_SECRETS/keystore_creds"
echo "$TLS_PASSWORD" > "$BROKER_SECRETS/key_creds"
# docker cp keeps the host uid, so the broker (appuser) needs read-other. CERT_DIR stays
# 0700 from mktemp, which keeps these and the keys private on the host.
chmod 644 "$BROKER_SECRETS"/*

echo "Starting Kafka (KRaft mode)..."
docker create \
    --name "$CONTAINER_NAME" \
    --hostname kafka \
    -p 9092:9092 \
    -p 9093:9093 \
    -e KAFKA_NODE_ID=1 \
    -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:29093" \
    -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT,SSL:SSL,CONTROLLER:PLAINTEXT" \
    -e "KAFKA_LISTENERS=PLAINTEXT://kafka:29092,PLAINTEXT_HOST://0.0.0.0:9092,SSL://0.0.0.0:9093,CONTROLLER://kafka:29093" \
    -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092,SSL://localhost:9093" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_SSL_KEYSTORE_FILENAME=broker.p12 \
    -e KAFKA_SSL_KEYSTORE_TYPE=PKCS12 \
    -e KAFKA_SSL_KEYSTORE_CREDENTIALS=keystore_creds \
    -e KAFKA_SSL_KEY_CREDENTIALS=key_creds \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
    -e "KAFKA_LOG_DIRS=/var/lib/kafka/data" \
    -e "CLUSTER_ID=${CLUSTER_ID}" \
    "$KAFKA_IMAGE" \
    bash -c "/etc/confluent/docker/configure && kafka-storage format -t \$CLUSTER_ID -c /etc/kafka/kafka.properties --ignore-formatted && /etc/confluent/docker/ensure && exec /etc/confluent/docker/launch"

# Copied rather than bind-mounted: with a VM-backed daemon (colima, Docker Desktop) a
# bind mount resolves inside the VM, and docker creates an unshared path like macOS's
# mktemp directory there as an empty dir instead of failing.
docker cp "$BROKER_SECRETS/." "$CONTAINER_NAME:/etc/kafka/secrets/"
docker start "$CONTAINER_NAME" >/dev/null

kafka_ready() {
    docker exec "$CONTAINER_NAME" kafka-broker-api-versions --bootstrap-server localhost:9092 >/dev/null 2>&1 &&
        openssl s_client -connect localhost:9093 -CAfile "$CERT_DIR/ca.crt" \
            -verify_hostname localhost -verify_return_error </dev/null >/dev/null 2>&1
}

echo "Waiting for Kafka to be ready..."
MAX_RETRIES=30
RETRY_INTERVAL=5

for i in $(seq 1 "$MAX_RETRIES"); do
    if kafka_ready; then
        echo "Kafka is ready (${i} attempts, $((i * RETRY_INTERVAL))s elapsed)"
        break
    fi
    if [ "$i" -eq "$MAX_RETRIES" ]; then
        echo "ERROR: Kafka failed to start within $((MAX_RETRIES * RETRY_INTERVAL))s"
        echo "--- Container logs ---"
        docker logs "$CONTAINER_NAME"
        exit 1
    fi
    echo "  Waiting... attempt ${i}/${MAX_RETRIES}"
    sleep "$RETRY_INTERVAL"
done

COVERAGE="${1:-}"

export TURNSTILE_TLS_CA_FILE="$CERT_DIR/ca.crt"

echo "Running integration tests..."
cd "$PROJECT_ROOT"

if [ "$COVERAGE" = "coverage" ]; then
    go test -tags=integration -v -timeout=20m -race \
        -coverprofile=coverage_integration.out \
        -covermode=atomic \
        -coverpkg=github.com/kaingdat/turnstile \
        ./tests/...
else
    go test -tags=integration -v -timeout=20m -race ./tests/...
fi
