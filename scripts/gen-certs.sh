#!/usr/bin/env bash
# Generate the local development PKI used by Trino, Ranger Admin and Superset.
# Reads CERT_* values from .env when present. Existing certs are never
# overwritten unless --force is passed.
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
CERTS_DIR=${CERTS_DIR:-"$ROOT_DIR/certs"}
CERT_DAYS=${CERT_DAYS:-825}
CA_DAYS=${CA_DAYS:-3650}

usage() {
    cat <<'EOF'
Usage: scripts/gen-certs.sh [--force]

Generates:
  rootCA.pem / rootCA-key.pem
  trino.crt / trino-keystore.jks
  ranger-admin.crt / ranger-admin-keystore.jks
  truststore.jks
  ranger-trino-cred.jceks

Pass --force to delete and regenerate a non-empty certs/ directory.
EOF
}

FORCE=0
if [[ ${1:-} == "--help" || ${1:-} == "-h" ]]; then
    usage
    exit 0
elif [[ ${1:-} == "--force" ]]; then
    FORCE=1
elif [[ $# -gt 0 ]]; then
    usage >&2
    exit 2
fi

if [[ -f "$ROOT_DIR/.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    source "$ROOT_DIR/.env"
    set +a
fi

KEYSTORE_PASS=${CERT_KEYSTORE_PASSWORD:-password}
TRUSTSTORE_PASS=${CERT_TRUSTSTORE_PASSWORD:-password}
CA_KEY_PASS=${CERT_CA_KEY_PASSWORD:-}

for cmd in openssl keytool javac java; do
    command -v "$cmd" >/dev/null || { echo "ERROR: missing required command: $cmd" >&2; exit 1; }
done

if [[ -e "$CERTS_DIR" ]] && [[ -n $(find "$CERTS_DIR" -mindepth 1 -maxdepth 1 -print -quit 2>/dev/null) ]]; then
    if [[ $FORCE -ne 1 ]]; then
        echo "ERROR: $CERTS_DIR is not empty; re-run with --force to replace it" >&2
        exit 1
    fi
    rm -rf "$CERTS_DIR"
fi

mkdir -p "$CERTS_DIR"
chmod 700 "$CERTS_DIR"

WORK_DIR=$(mktemp -d)
trap 'rm -rf "$WORK_DIR"' EXIT

CA_KEY_OPTS=()
CA_PASSIN=()
if [[ -n "$CA_KEY_PASS" ]]; then
    CA_KEY_OPTS=(-aes-256-cbc -pass "pass:$CA_KEY_PASS")
    CA_PASSIN=(-passin "pass:$CA_KEY_PASS")
fi

echo "Generating local CA..."
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:4096 \
    "${CA_KEY_OPTS[@]}" -out "$CERTS_DIR/rootCA-key.pem"
chmod 600 "$CERTS_DIR/rootCA-key.pem"

openssl req -x509 -new -key "$CERTS_DIR/rootCA-key.pem" "${CA_PASSIN[@]}" \
    -sha256 -days "$CA_DAYS" \
    -subj "/CN=Kafka Streaming Iceberg Local CA/O=Local Development" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -out "$CERTS_DIR/rootCA.pem"
chmod 644 "$CERTS_DIR/rootCA.pem"

make_keystore() {
    local alias=$1 san=$2
    local keystore="$CERTS_DIR/${alias}-keystore.jks"
    local csr="$WORK_DIR/${alias}.csr"
    local crt="$CERTS_DIR/${alias}.crt"
    local ext="$WORK_DIR/${alias}.ext"

    printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth\nkeyUsage=digitalSignature,keyEncipherment\n' \
        "$san" > "$ext"

    keytool -genkeypair -alias "$alias" -keyalg RSA -keysize 2048 \
        -dname "CN=$alias,O=Local Development" -ext "SAN=$san" \
        -validity "$CERT_DAYS" -storetype PKCS12 -keystore "$keystore" \
        -storepass "$KEYSTORE_PASS" -keypass "$KEYSTORE_PASS" -noprompt

    keytool -certreq -alias "$alias" -keystore "$keystore" \
        -storepass "$KEYSTORE_PASS" -file "$csr"

    openssl x509 -req -in "$csr" -CA "$CERTS_DIR/rootCA.pem" \
        -CAkey "$CERTS_DIR/rootCA-key.pem" "${CA_PASSIN[@]}" \
        -CAcreateserial -days "$CERT_DAYS" -sha256 -extfile "$ext" -out "$crt"

    keytool -importcert -alias local-ca -file "$CERTS_DIR/rootCA.pem" \
        -keystore "$keystore" -storepass "$KEYSTORE_PASS" -noprompt
    keytool -importcert -alias "$alias" -file "$crt" \
        -keystore "$keystore" -storepass "$KEYSTORE_PASS" -noprompt

    chmod 644 "$keystore" "$crt"
}

echo "Generating Trino certificate..."
make_keystore trino "DNS:trino,DNS:localhost,IP:127.0.0.1"

echo "Generating Ranger Admin certificate..."
make_keystore ranger-admin "DNS:ranger-admin,DNS:localhost,IP:127.0.0.1"

echo "Generating truststore..."
keytool -importcert -alias local-ca -file "$CERTS_DIR/rootCA.pem" \
    -keystore "$CERTS_DIR/truststore.jks" -storetype PKCS12 \
    -storepass "$TRUSTSTORE_PASS" -noprompt
chmod 644 "$CERTS_DIR/truststore.jks"

echo "Generating Ranger credential store..."
cat > "$WORK_DIR/MakeCredStore.java" <<'JAVA'
import javax.crypto.spec.SecretKeySpec;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.KeyStore;

public final class MakeCredStore {
    public static void main(String[] args) throws Exception {
        if (args.length < 4 || args.length % 2 != 0) {
            System.err.println("usage: MakeCredStore <path> <store-password> <alias> <secret> [...]");
            System.exit(2);
        }
        File file = new File(args[0]);
        char[] storePassword = args[1].toCharArray();
        KeyStore keyStore = KeyStore.getInstance("JCEKS");
        if (file.exists()) {
            try (InputStream in = new FileInputStream(file)) {
                keyStore.load(in, storePassword);
            }
        } else {
            keyStore.load(null, storePassword);
        }
        for (int i = 2; i < args.length; i += 2) {
            keyStore.setKeyEntry(
                    args[i],
                    new SecretKeySpec(args[i + 1].getBytes("UTF-8"), "AES"),
                    storePassword,
                    null);
        }
        try (OutputStream out = new FileOutputStream(file)) {
            keyStore.store(out, storePassword);
        }
    }
}
JAVA
javac -d "$WORK_DIR" "$WORK_DIR/MakeCredStore.java"
java -cp "$WORK_DIR" MakeCredStore "$CERTS_DIR/ranger-trino-cred.jceks" \
    "$KEYSTORE_PASS" sslkeystore "$KEYSTORE_PASS" ssltruststore "$TRUSTSTORE_PASS"
chmod 644 "$CERTS_DIR/ranger-trino-cred.jceks"

rm -f "$CERTS_DIR/rootCA.srl"

if [[ "$KEYSTORE_PASS" != "password" || "$TRUSTSTORE_PASS" != "password" ]]; then
    echo "WARNING: Ranger's static XML expects keystore/truststore password 'password'." >&2
    echo "         Update config/ranger/ranger-admin-site.xml or keep the demo defaults." >&2
fi

echo "Done. Certificates written to $CERTS_DIR"
