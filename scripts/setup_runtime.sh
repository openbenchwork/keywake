#!/usr/bin/env bash
# Build the pinned, broker-free driver runtime under .runtime (git-ignored).
#
#   Node 22.24.0 + kafkajs 2.2.4
#   Temurin JDK 21.0.13.1+2 + kafka-clients 3.9.2 + slf4j 1.7.36
#   librdkafka 2.16.0 built from source with minimal features (no ssl/sasl/...)
#
# Requires: curl, tar, xz, gcc, make, python3 (only for sha256sum fallback).
# Usage: scripts/setup_runtime.sh [--force-rebuild-librdkafka]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUNTIME="${KEYWAKE_RUNTIME:-$ROOT/.runtime}"
DRIVERS_DIR="${KEYWAKE_DRIVERS:-$ROOT/src/keywake/drivers}"
DL="$RUNTIME/downloads"
mkdir -p "$DL" "$RUNTIME/jars" "$RUNTIME/classes"

NODE_VERSION="22.24.0"
NODE_TARBALL="node-v${NODE_VERSION}-linux-x64.tar.xz"
NODE_URL="https://nodejs.org/dist/v${NODE_VERSION}/${NODE_TARBALL}"
NODE_SHA256="d97f6cf3dcda8aac8401ffc168b0e6b6debb387a10816752e40e4bc88de33fa2"

KAFKAJS_VERSION="2.2.4"

JDK_FILE="OpenJDK21U-jdk_x64_linux_hotspot_21.0.13.1_2.tar.gz"
JDK_URL="https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/${JDK_FILE}"
JDK_SHA256="bb8a93f9ae6e7a693b2b721e85dbeff26ae1a77447985a8d7afcdd9c7cf6222e"

KAFKA_VERSION="3.9.2"
KAFKA_JAR="kafka-clients-${KAFKA_VERSION}.jar"
KAFKA_SHA256="014b4ef36884478a932641818b080c36a8f8e2e92dc771e800c9d2694f4f83d8"
MAVEN="https://repo1.maven.org/maven2"

SLF4J_VERSION="1.7.36"
SLF4J_API_SHA256="d3ef575e3e4979678dc01bf1dcce51021493b4d11fb7f1be8ad982877c16a1c0"
SLF4J_NOP_SHA256="c214958b07816cb4412b30c7bdbd4308ffdc6ba2a83767b8f3a9229cbd9274d6"

LIBRDKAFKA_VERSION="2.16.0"
LIBRDKAFKA_TARBALL="librdkafka-${LIBRDKAFKA_VERSION}.tar.gz"
LIBRDKAFKA_URL="https://github.com/confluentinc/librdkafka/archive/refs/tags/v${LIBRDKAFKA_VERSION}.tar.gz"
LIBRDKAFKA_SHA256="e6b61de61d3282879a88e4ee3d9f634a8b05bf78a9198dfc25c4820c0c9ed231"

FORCE_LIBRDKAFKA=0
if [[ "${1:-}" == "--force-rebuild-librdkafka" ]]; then
  FORCE_LIBRDKAFKA=1
fi

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$1"
  fi
}

fetch() {
  local url="$1" dest="$2" expected="$3"
  if [[ ! -f "$dest" ]] || [[ "$(sha256_of "$dest")" != "$expected" ]]; then
    echo "downloading $(basename "$dest")"
    curl -fsSL --retry 3 --retry-delay 2 -o "$dest.tmp" "$url"
    local actual
    actual="$(sha256_of "$dest.tmp")"
    if [[ "$actual" != "$expected" ]]; then
      echo "sha256 mismatch for $dest: expected $expected, got $actual" >&2
      rm -f "$dest.tmp"
      exit 1
    fi
    mv "$dest.tmp" "$dest"
  fi
}

# ---- Node 22.24.0 -----------------------------------------------------------
if [[ ! -x "$RUNTIME/node/bin/node" ]] || [[ "$("$RUNTIME/node/bin/node" --version 2>/dev/null || true)" != "v${NODE_VERSION}" ]]; then
  fetch "$NODE_URL" "$DL/$NODE_TARBALL" "$NODE_SHA256"
  rm -rf "$RUNTIME/node"
  mkdir -p "$RUNTIME/node"
  tar -xJf "$DL/$NODE_TARBALL" -C "$RUNTIME/node" --strip-components=1
fi
echo "node: $("$RUNTIME/node/bin/node" --version)"

# ---- kafkajs 2.2.4 (npm ci from the shipped lockfile) ------------------------
mkdir -p "$RUNTIME/nodejs"
cp "$DRIVERS_DIR/node/package.json" "$RUNTIME/nodejs/package.json"
cp "$DRIVERS_DIR/node/package-lock.json" "$RUNTIME/nodejs/package-lock.json"
installed_kafkajs="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("version",""))' "$RUNTIME/nodejs/node_modules/kafkajs/package.json" 2>/dev/null || true)"
if [[ "$installed_kafkajs" != "$KAFKAJS_VERSION" ]]; then
  echo "installing kafkajs@${KAFKAJS_VERSION} (npm ci)"
  (cd "$RUNTIME/nodejs" && PATH="$RUNTIME/node/bin:$PATH" "$RUNTIME/node/bin/npm" ci --no-audit --no-fund --loglevel=error)
fi
echo "kafkajs: $installed_kafkajs"

# ---- Temurin JDK 21.0.13.1+2 ------------------------------------------------
if [[ ! -x "$RUNTIME/jdk/bin/javac" ]]; then
  fetch "$JDK_URL" "$DL/$JDK_FILE" "$JDK_SHA256"
  rm -rf "$RUNTIME/jdk"
  mkdir -p "$RUNTIME/jdk"
  tar -xzf "$DL/$JDK_FILE" -C "$RUNTIME/jdk" --strip-components=1
fi
echo "jdk: $("$RUNTIME/jdk/bin/java" -version 2>&1 | head -1)"

# ---- kafka-clients 3.9.2 + slf4j 1.7.36 -------------------------------------
fetch "$MAVEN/org/apache/kafka/kafka-clients/${KAFKA_VERSION}/${KAFKA_JAR}" "$DL/$KAFKA_JAR" "$KAFKA_SHA256"
cp "$DL/$KAFKA_JAR" "$RUNTIME/jars/$KAFKA_JAR"
fetch "$MAVEN/org/slf4j/slf4j-api/${SLF4J_VERSION}/slf4j-api-${SLF4J_VERSION}.jar" \
  "$DL/slf4j-api-${SLF4J_VERSION}.jar" "$SLF4J_API_SHA256"
cp "$DL/slf4j-api-${SLF4J_VERSION}.jar" "$RUNTIME/jars/slf4j-api-${SLF4J_VERSION}.jar"
fetch "$MAVEN/org/slf4j/slf4j-nop/${SLF4J_VERSION}/slf4j-nop-${SLF4J_VERSION}.jar" \
  "$DL/slf4j-nop-${SLF4J_VERSION}.jar" "$SLF4J_NOP_SHA256"
cp "$DL/slf4j-nop-${SLF4J_VERSION}.jar" "$RUNTIME/jars/slf4j-nop-${SLF4J_VERSION}.jar"

# ---- librdkafka 2.16.0 (minimal, broker-free build) -------------------------
LIB_PREFIX="$RUNTIME/librdkafka"
LIB_BUILD="$RUNTIME/librdkafka-${LIBRDKAFKA_VERSION}"
if [[ "$FORCE_LIBRDKAFKA" == "1" ]] || [[ ! -f "$LIB_PREFIX/lib/librdkafka.so.1" ]]; then
  fetch "$LIBRDKAFKA_URL" "$DL/$LIBRDKAFKA_TARBALL" "$LIBRDKAFKA_SHA256"
  rm -rf "$LIB_BUILD" "$LIB_PREFIX"
  tar -xzf "$DL/$LIBRDKAFKA_TARBALL" -C "$RUNTIME"
  echo "building librdkafka ${LIBRDKAFKA_VERSION}"
  (
    cd "$LIB_BUILD"
    ./configure \
      --prefix="$LIB_PREFIX" \
      --disable-ssl --disable-gssapi --disable-curl --disable-zlib --disable-zstd \
      --disable-lz4-ext --disable-regex-ext --disable-syslog \
      >"$RUNTIME/librdkafka-configure.log" 2>&1
    make -j"$(nproc 2>/dev/null || echo 2)" libs >"$RUNTIME/librdkafka-build.log" 2>&1
    make install >>"$RUNTIME/librdkafka-build.log" 2>&1
  )
fi
echo "librdkafka: $(ls "$LIB_PREFIX/lib/librdkafka.so.1")"

# ---- Java worker ------------------------------------------------------------
JAVA_SRC="$DRIVERS_DIR/java/KeywakeJavaWorker.java"
JAVA_CLASS="$RUNTIME/classes/KeywakeJavaWorker.class"
if [[ ! -f "$JAVA_CLASS" ]] || [[ "$JAVA_SRC" -nt "$JAVA_CLASS" ]]; then
  "$RUNTIME/jdk/bin/javac" \
    -cp "$RUNTIME/jars/$KAFKA_JAR:$RUNTIME/jars/slf4j-api-${SLF4J_VERSION}.jar" \
    -d "$RUNTIME/classes" "$JAVA_SRC"
fi
echo "java worker: $JAVA_CLASS"
echo "runtime ready under $RUNTIME"
