#!/usr/bin/env bash
set -euo pipefail

# Generate self-signed CA + broker + client PEM/PKCS12 certificates for local mTLS testing.
OUT_DIR="$(cd "$(dirname "$0")" && pwd)/certs"
mkdir -p "$OUT_DIR"

echo "Generating dev CA & mTLS certificates in $OUT_DIR ..."

openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
  -keyout "$OUT_DIR/ca.key" -out "$OUT_DIR/ca.pem" \
  -subj "/CN=KafkaUI-Dev-CA"

openssl req -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/broker.key" -out "$OUT_DIR/broker.csr" \
  -subj "/CN=localhost"

openssl x509 -req -in "$OUT_DIR/broker.csr" \
  -CA "$OUT_DIR/ca.pem" -CAkey "$OUT_DIR/ca.key" -CAcreateserial \
  -out "$OUT_DIR/broker.pem" -days 365 \
  -extfile <(printf "subjectAltName=DNS:localhost,DNS:kafka,IP:127.0.0.1")

openssl req -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/client.key" -out "$OUT_DIR/client.csr" \
  -subj "/CN=kafka-ui-client"

openssl x509 -req -in "$OUT_DIR/client.csr" \
  -CA "$OUT_DIR/ca.pem" -CAkey "$OUT_DIR/ca.key" -CAcreateserial \
  -out "$OUT_DIR/client.pem" -days 365

openssl pkcs12 -export \
  -in "$OUT_DIR/client.pem" -inkey "$OUT_DIR/client.key" -certfile "$OUT_DIR/ca.pem" \
  -out "$OUT_DIR/client.p12" -passout pass:changeit

echo "Done! Generated CA, broker, client PEMs and client.p12 (passphrase: changeit)."
