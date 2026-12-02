#!/usr/bin/env sh
set -eu
cd "$(dirname "$0")/.."
OUT=$(mktemp -d)
trap 'rm -rf "$OUT"' EXIT HUP INT TERM
# JDK 9+ supports --release; Java 8 uses -source/-target.
if javac -version 2>&1 | grep -q 'javac 1\.8\.'; then
  set -- -source 8 -target 8
else
  set -- --release 8
fi
javac "$@" -d "$OUT" $(find src/main/java -name '*.java' ! -name 'InternalApache*.java' ! -name 'InternalAlpn*.java' ! -name 'InternalNv*.java') checks/CoreChecks.java
java -cp "$OUT" io.github.estacyl.http.CoreChecks
