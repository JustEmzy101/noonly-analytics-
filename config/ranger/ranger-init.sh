#!/usr/bin/env bash
# ranger-init.sh
# Idempotent bootstrap of Ranger groups, users and Trino policies.
# Waits for Ranger Admin to be ready, then creates what is missing. Policies defined
# here are merged into Ranger's preloaded defaults when they target the same resources,
# and created as new policies only when no existing one matches. Safe to run on every start.
set -euo pipefail

# ---------- config (override via environment) ----------
# NOTE: the hostname in RANGER_URL must match a SAN/CN in Ranger's TLS cert,
# otherwise curl fails with exit 60. If the cert was issued for e.g. "ranger",
# use RANGER_URL=https://ranger:6182 instead of localhost.
RANGER_URL="${RANGER_URL:-https://localhost:6182}"
RANGER_ADMIN_USER="${RANGER_ADMIN_USER:-admin}"
RANGER_ADMIN_PASS="${RANGER_ADMIN_PASS:?set RANGER_ADMIN_PASS}"
CA_CERT="${CA_CERT:-/etc/ranger/admin/conf/certs/rootCA.pem}"
SERVICE="${SERVICE:-dev_trino}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-300}"   # seconds to wait for Ranger

# Trino connection (the Ranger service). Created first, only if it doesn't exist yet.
# Credentials Ranger Admin uses for Test Connection / resource lookup:
TRINO_USER="${TRINO_USER:-admin}"
TRINO_PASS="${TRINO_PASS:?set TRINO_PASS}"
# Truststore (path on the Ranger Admin host) so Ranger trusts Trino's HTTPS cert:
TRINO_TRUSTSTORE_PATH="${TRINO_TRUSTSTORE_PATH:-/etc/ranger/admin/conf/certs/truststore.jks}"
TRINO_TRUSTSTORE_PASS="${TRINO_TRUSTSTORE_PASS:?set TRINO_TRUSTSTORE_PASS}"
TRINO_HOST="${TRINO_HOST:-trino}"
TRINO_PORT="${TRINO_PORT:-8443}"
# Built from the values above unless you set TRINO_JDBC_URL yourself
TRINO_JDBC_URL="${TRINO_JDBC_URL:-jdbc:trino://${TRINO_HOST}:${TRINO_PORT}/?SSL=true&SSLTrustStorePath=${TRINO_TRUSTSTORE_PATH}&SSLTrustStorePassword=${TRINO_TRUSTSTORE_PASS}}"

# Groups to create (names contain spaces on purpose; they must match the
# group names used in the policies below)
GROUP_NAMES=("Data Analyst" "Junior Data Engineer" "Admins")

# Users to create: name:password:group
# Passwords need 8+ chars with at least one letter and one digit.
# Prefer injecting these from secrets instead of hardcoding defaults.
USER_SPECS=(
  "alice:${ALICE_PASS:?set ALICE_PASS}:Data Analyst"
  "bob:${BOB_PASS:?set BOB_PASS}:Data Analyst"
  "carol:${CAROL_PASS:?set CAROL_PASS}:Junior Data Engineer"
)

# ---------- helpers ----------
log() { printf '[ranger-init] %s\n' "$*"; }
die() { printf '[ranger-init] ERROR: %s\n' "$*" >&2; exit 1; }

command -v curl >/dev/null || die "curl is required"
command -v jq   >/dev/null || die "jq is required"
[[ -r $CA_CERT ]] || die "CA cert not readable: $CA_CERT"

# Percent-encode a value for use in a URL path or query (group/policy names have spaces)
urlenc() { jq -rn --arg v "$1" '$v|@uri'; }

CURL_BASE=(curl -sS --connect-timeout 5 --max-time 30 --cacert "$CA_CERT"
  -u "${RANGER_ADMIN_USER}:${RANGER_ADMIN_PASS}"
  -H "Content-Type: application/json" -H "Accept: application/json")

# request METHOD PATH [BODY]
# Sets globals: HTTP_CODE (000 on connection failure), HTTP_BODY, CURL_RC, CURL_ERR.
# Never exits by itself, so callers can decide what a given status means.
HTTP_CODE=000 HTTP_BODY="" CURL_RC=0 CURL_ERR=""
request() {
  local method=$1 path=$2 body=${3:-} out err
  local -a args=("${CURL_BASE[@]}" -X "$method")
  if [[ -n $body ]]; then args+=(-d "$body"); fi
  out=$(mktemp) err=$(mktemp)
  CURL_RC=0
  HTTP_CODE=$("${args[@]}" -o "$out" -w '%{http_code}' "$RANGER_URL$path" 2>"$err") || CURL_RC=$?
  [[ -n $HTTP_CODE ]] || HTTP_CODE=000
  HTTP_BODY=$(cat "$out")
  CURL_ERR=$(cat "$err")
  rm -f "$out" "$err"
}

# Describe the last failed request
last_error() {
  if [[ $HTTP_CODE == 000 ]]; then
    printf 'no HTTP response (curl exit %s): %s' "$CURL_RC" "$CURL_ERR"
  else
    printf 'HTTP %s: %s' "$HTTP_CODE" "$HTTP_BODY"
  fi
}

# exists PATH -> 0 if 200, 1 if 404, dies on anything else
# (so a connection/auth problem is never mistaken for "does not exist")
exists() {
  request GET "$1"
  case $HTTP_CODE in
    200) return 0 ;;
    404) return 1 ;;
    *)   die "GET $1 -> $(last_error)" ;;
  esac
}

# post PATH BODY -> dies on non-2xx
post() {
  request POST "$1" "$2"
  [[ $HTTP_CODE == 2* ]] || die "POST $1 -> $(last_error)"
}

# lookup_id PATH -> prints the numeric id, or nothing if the object is missing.
# Call as `id=$(lookup_id ...)` on its own line so set -e propagates failures.
lookup_id() {
  request GET "$1"
  case $HTTP_CODE in
    200)     jq -r '.id // empty' <<<"$HTTP_BODY" ;;
    400|404) ;;   # Ranger answers "not found" with 400/404 depending on version
    *)       die "GET $1 -> $(last_error)" ;;
  esac
}

# ---------- readiness ----------
wait_for_ranger() {
  log "Waiting for Ranger Admin at $RANGER_URL (timeout ${WAIT_TIMEOUT}s)..."
  local deadline=$((SECONDS + WAIT_TIMEOUT))
  while :; do
    # The trino service def being readable means web app, DB and auth are all up
    request GET /service/public/v2/api/servicedef/name/trino
    [[ $HTTP_CODE == 200 ]] && break

    case $HTTP_CODE in
      401|403) die "Ranger rejected credentials for '$RANGER_ADMIN_USER' (HTTP $HTTP_CODE)" ;;
    esac
    case $CURL_RC in
      60|77) die "TLS verification failed (curl exit $CURL_RC): $CURL_ERR
  -> check CA_CERT ($CA_CERT) and that the host in RANGER_URL ($RANGER_URL) matches the cert's SAN/CN" ;;
    esac
    (( SECONDS < deadline )) || die "Ranger Admin not ready after ${WAIT_TIMEOUT}s; last result: $(last_error)
  -> if HTTP 404, the 'trino' service def is not installed in this Ranger version"

    log "not ready yet: $(last_error)"
    sleep 5
  done
  log "Ranger Admin is ready."
}

# ---------- ensure_* ----------
# Creating the service also makes Ranger generate its default Trino policies
# ("all - catalog", "all - trinouser", ...). Those are left alone; see ensure_policy
# for how ours are merged into them.
ensure_service() {
  if exists "/service/public/v2/api/service/name/$(urlenc "$SERVICE")"; then
    log "service '$SERVICE' exists"
    return
  fi
  log "creating Trino service '$SERVICE'"
  local body
  body=$(jq -n --arg name "$SERVICE" --arg user "$TRINO_USER" --arg pass "$TRINO_PASS" --arg url "$TRINO_JDBC_URL" '{
    name: $name,
    type: "trino",
    description: "Trino cluster (dev, HTTPS)",
    isEnabled: true,
    configs: {
      username: $user,
      password: $pass,
      "jdbc.driverClassName": "io.trino.jdbc.TrinoDriver",
      "jdbc.url": $url
    }
  }')

  # Same check as the "Test Connection" button: Ranger Admin -> Trino. Warn only.
  request POST /service/plugins/services/validateConfig "$body"
  if [[ $HTTP_CODE == 2* ]]; then
    log "Trino connection test (Ranger -> Trino): $(jq -r '.msgDesc // .' <<<"$HTTP_BODY" 2>/dev/null || echo "$HTTP_BODY")"
  else
    log "WARNING: Trino connection test failed -> $(last_error)"
    log "         (check JDBC driver on Ranger's classpath, truststore path/password, and that the Trino cert matches '$TRINO_HOST')"
  fi

  post /service/public/v2/api/service "$body"
}

ensure_group() {
  local g=$1 gid
  gid=$(lookup_id "/service/xusers/groups/groupName/$(urlenc "$g")")
  if [[ -n $gid ]]; then
    log "group '$g' exists"
    return
  fi
  log "creating group '$g'"
  post /service/xusers/secure/groups \
    "$(jq -n --arg n "$g" '{name:$n, description:($n+" group")}')"
}

# Make sure an existing user is a member of the group. Warn-only: this only
# matters when a group was renamed and the user already existed.
ensure_membership() {
  local name=$1 uid=$2 group=$3 gid
  gid=$(lookup_id "/service/xusers/groups/groupName/$(urlenc "$group")")
  [[ -n $gid ]] || die "group '$group' not found for user '$name'"
  request GET "/service/xusers/$uid/groups"
  if [[ $HTTP_CODE != 200 ]]; then
    log "WARNING: could not list groups of '$name' -> $(last_error); skipping membership check"
    return
  fi
  if jq -e --argjson g "$gid" '[.vXGroups[]?.id] | index($g) != null' <<<"$HTTP_BODY" >/dev/null 2>&1; then
    return
  fi
  log "adding user '$name' to group '$group'"
  request POST /service/xusers/groupusers \
    "$(jq -n --arg n "$group" --argjson g "$gid" --argjson u "$uid" '{name:$n, parentGroupId:$g, userId:$u}')"
  [[ $HTTP_CODE == 2* ]] || log "WARNING: could not add '$name' to '$group' -> $(last_error)"
}

ensure_user() {
  local name=$1 pass=$2 group=$3 uid gid body
  uid=$(lookup_id "/service/xusers/users/userName/$(urlenc "$name")")
  if [[ -n $uid ]]; then
    log "user '$name' exists"
    ensure_membership "$name" "$uid" "$group"
    return
  fi
  gid=$(lookup_id "/service/xusers/groups/groupName/$(urlenc "$group")")
  [[ -n $gid ]] || die "group '$group' not found for user '$name'"
  log "creating user '$name' in group '$group'"
  body=$(jq -n --arg n "$name" --arg p "$pass" --argjson g "$gid" '{
    name: $n,
    password: $p,
    firstName: $n,
    lastName: "user",
    emailAddress: ($n + "@example.com"),
    userRoleList: ["ROLE_USER"],
    groupIdList: [$g]
  }')
  post /service/xusers/secure/users "$body"
}

# ---------- policy helpers ----------
# Ranger refuses two policies of the same type on the exact same resource set,
# and a fresh Trino service already ships default policies (e.g.
# "all - catalog, schema, table, column" owns catalog=*/schema=*/table=*/column=*).
# So for each policy defined below we:
#   1. find a policy with the same NAME   -> it is ours: replace it with the definition
#   2. else a policy with the same RESOURCES (e.g. a Ranger default)
#                                          -> merge our policy items into it,
#                                             leaving everything already there untouched
#   3. else                                -> create a new policy

POLICIES="[]"
load_policies() {
  request GET "/service/public/v2/api/service/$(urlenc "$SERVICE")/policy?pageSize=1000"
  [[ $HTTP_CODE == 200 ]] || die "listing policies of '$SERVICE' -> $(last_error)"
  POLICIES=$HTTP_BODY
}

# find_existing DESIRED_JSON -> prints the matching existing policy (name match wins,
# then same policyType + same resources), or nothing.
find_existing() {
  jq -c --argjson d "$1" '
    def sig: (.resources // {}) | to_entries
      | map({k: .key, v: ((.value.values // []) | sort), x: (.value.isExcludes // false)})
      | sort_by(.k);
    ( map(select(.name == $d.name))
      + map(select((.policyType // 0) == ($d.policyType // 0) and (sig == ($d | sig)))) )
    | .[0] // empty' <<<"$POLICIES"
}

# merge_policy EXISTING_JSON DESIRED_JSON -> existing policy with our items added.
# Purely additive: an item for the same users/groups/roles gets any missing accesses
# added; otherwise our item is appended. Nothing already present is removed.
merge_policy() {
  jq -c --argjson d "$2" '
    def principals: {u: ((.users // []) | sort), g: ((.groups // []) | sort), r: ((.roles // []) | sort)};
    def missing($have): map(select(.type as $t | ($have | map(.type) | index($t)) == null));
    reduce ("policyItems","denyPolicyItems","allowExceptions","denyExceptions",
            "dataMaskPolicyItems","rowFilterPolicyItems") as $k (.;
      reduce ($d[$k] // [])[] as $di (.;
        ($di | principals) as $p
        | ((.[$k] // []) | map(principals) | index([$p])) as $i
        | if $i == null
          then .[$k] = ((.[$k] // []) + [$di])
          else .[$k][$i] |= (
                 . + ($di | {dataMaskInfo, rowFilterInfo} | with_entries(select(.value != null)))
                 | (.accesses // []) as $have
                 | .accesses = ($have + (($di.accesses // []) | missing($have))))
          end))' <<<"$1"
}

# ensure_policy NAME BODY
ensure_policy() {
  local name=$1 body=$2 existing id existing_name merged
  load_policies
  existing=$(find_existing "$body")

  if [[ -z $existing ]]; then
    log "creating policy '$name'"
    post /service/public/v2/api/policy "$body"
    return
  fi

  id=$(jq -r '.id' <<<"$existing")
  existing_name=$(jq -r '.name' <<<"$existing")

  if [[ $existing_name == "$name" ]]; then
    log "updating policy '$name' (id $id)"
    merged=$(jq -c --argjson id "$id" '. + {id: $id}' <<<"$body")
  else
    merged=$(merge_policy "$existing" "$body")
    if jq -e -n --argjson a "$existing" --argjson b "$merged" '$a == $b' >/dev/null; then
      log "'$name': existing policy '$existing_name' (id $id) already has these items"
      return
    fi
    log "'$name': adding items to existing policy '$existing_name' (id $id)"
  fi

  request PUT "/service/public/v2/api/policy/$id" "$merged"
  [[ $HTTP_CODE == 2* ]] || die "PUT policy id $id ('$existing_name') -> $(last_error)"
}

# Remove a policy from an older version of this script, if present.
remove_policy() {
  local name=$1 enc
  enc=$(urlenc "$name")
  if exists "/service/public/v2/api/service/$SERVICE/policy/$enc"; then
    log "removing legacy policy '$name'"
    request DELETE "/service/public/v2/api/policy?servicename=$(urlenc "$SERVICE")&policyname=$enc"
    [[ $HTTP_CODE == 2* ]] || die "DELETE policy '$name' -> $(last_error)"
  fi
}
# add_user_to_policy POLICY_NAME USER
# Updates an existing policy (e.g. a Ranger default) by adding USER to its first
# policy item, next to the users already there. Does nothing if USER is already in it.
add_user_to_policy() {
  local name=$1 user=$2 policy id updated

  request GET "/service/public/v2/api/service/$(urlenc "$SERVICE")/policy/$(urlenc "$name")"
  [[ $HTTP_CODE == 200 ]] || die "GET policy '$name' -> $(last_error)"
  policy=$HTTP_BODY

  jq -e '(.policyItems | length) > 0' <<<"$policy" >/dev/null \
    || die "policy '$name' has no policy items to extend"

  if jq -e --arg u "$user" '[.policyItems[]?.users[]?] | index($u) != null' <<<"$policy" >/dev/null; then
    log "policy '$name' already includes '$user'"
    return
  fi

  id=$(jq -r '.id' <<<"$policy")
  updated=$(jq -c --arg u "$user" '.policyItems[0].users += [$u]' <<<"$policy")

  log "adding '$user' to policy '$name' (id $id)"
  request PUT "/service/public/v2/api/policy/$id" "$updated"
  [[ $HTTP_CODE == 2* ]] || die "PUT policy '$name' -> $(last_error)"
}
# ---------- main ----------
wait_for_ranger
ensure_service

for g in "${GROUP_NAMES[@]}"; do
  ensure_group "$g"
done

for spec in "${USER_SPECS[@]}"; do
  IFS=: read -r u p g <<<"$spec"
  ensure_user "$u" "$p" "$g"
done

# Policies from earlier versions of this script (old group names / conflicting resources)
remove_policy "analyst-read-all-tables"
remove_policy "engineers_schema_access"
remove_policy "streaming-schema-access"
remove_policy "all-users-catalog-browse"

# --- access policies (policyType 0) ---

# Every user may read column metadata (DESCRIBE / SHOW COLUMNS)
ensure_policy "describe" "$(cat <<EOF
{
  "service": "$SERVICE",
  "name": "describe",
  "policyType": 0,
  "description": "This policy makes all users can query columns names to explore the schema",
  "isEnabled": true,
  "isAuditEnabled": true,
  "resources": {
    "catalog": {"values": ["nessie"]},
    "schema":  {"values": ["information_schema"]},
    "table":   {"values": ["columns"]},
    "column":  {"values": ["*"]}
  },
  "policyItems": [{
    "users": ["{USER}"],
    "accesses": [{"type": "select", "isAllowed": true}],
    "delegateAdmin": false
  }]
}
EOF
)"

ensure_policy "show-columns" "$(cat <<EOF
{
  "service": "$SERVICE",
  "name": "show-columns",
  "policyType": 0,
  "description": "Allow users to know column names in any table for exploration",
  "isEnabled": true,
  "isAuditEnabled": true,
  "resources": {
    "catalog": {"values": ["*"]},
    "schema":  {"values": ["*"]},
    "table":   {"values": ["*"]},
    "column":  {"values": ["*"]}
  },
  "policyItems": [
    {
      "users": ["{USER}"],
      "accesses": [{"type": "show", "isAllowed": true}],
      "delegateAdmin": false
    },
    {
      "groups": ["Junior Data Engineer"],
      "accesses": [
        {"type": "select",       "isAllowed": true},
        {"type": "insert",       "isAllowed": true},
        {"type": "create",       "isAllowed": true},
        {"type": "delete",       "isAllowed": true},
        {"type": "use",          "isAllowed": true},
        {"type": "alter",        "isAllowed": true},
        {"type": "grant",        "isAllowed": true},
        {"type": "revoke",       "isAllowed": true},
        {"type": "show",         "isAllowed": true},
        {"type": "impersonate",  "isAllowed": true},
        {"type": "execute",      "isAllowed": true},
        {"type": "read_sysinfo", "isAllowed": true},
        {"type": "write_sysinfo","isAllowed": true},
        {"type": "all",          "isAllowed": true}
      ],
      "delegateAdmin": false
    }
  ]
}
EOF
)"
ensure_policy "superset-collect-info" "$(cat <<EOF
{
  "service": "$SERVICE",
  "name": "superset-collect-info",
  "policyType": 0,
  "description": "Lets Superset list schemas and tables through information_schema",
  "isEnabled": true,
  "isAuditEnabled": true,
  "resources": {
    "catalog": {"values": ["nessie"]},
    "schema":  {"values": ["information_schema"]},
    "table":   {"values": ["schemata", "tables"]},
    "column":  {"values": ["*"]}
  },
  "policyItems": [{
    "users": ["{USER}"],
    "accesses": [{"type": "select", "isAllowed": true}],
    "delegateAdmin": false
  }]
}
EOF
)"
ensure_policy "Data-access-data-analytics" "$(cat <<EOF
{
  "service": "$SERVICE",
  "name": "Data-access-data-analytics",
  "policyType": 0,
  "description": "SELECT\n         event_id,\n         sequence_number,\n         event_type,\n         customer_id,\n         product_category,\n         quantity,\n         unit_price,\n         total_amount,\n         event_date,\n         event_ts\nFROM nessie.streaming.events LIMIT 10;",
  "isEnabled": true,
  "isAuditEnabled": true,
  "resources": {
    "catalog": {"values": ["nessie"]},
    "schema":  {"values": ["streaming"]},
    "table":   {"values": ["events"]},
    "column":  {"values": ["event_id", "sequence_number", "event_type", "customer_id",
                           "product_category", "quantity", "unit_price", "total_amount",
                           "event_ts", "event_date"]}
  },
  "policyItems": [{
    "groups": ["Data Analyst"],
    "accesses": [
      {"type": "select",       "isAllowed": true},
      {"type": "show",         "isAllowed": true},
      {"type": "read_sysinfo", "isAllowed": true}
    ],
    "delegateAdmin": false
  }]
}
EOF
)"

# --- column masking (policyType 1) ---

ensure_policy "mask PII" "$(cat <<EOF
{
  "service": "$SERVICE",
  "name": "mask PII",
  "policyType": 1,
  "isEnabled": true,
  "isAuditEnabled": true,
  "resources": {
    "catalog": {"values": ["nessie"]},
    "schema":  {"values": ["streaming"]},
    "table":   {"values": ["events"]},
    "column":  {"values": ["sequence_number"]}
  },
  "dataMaskPolicyItems": [{
    "groups": ["Data Analyst"],
    "accesses": [{"type": "select", "isAllowed": true}],
    "delegateAdmin": false,
    "dataMaskInfo": {"dataMaskType": "MASK_NULL"}
  }]
}
EOF
)"

# --- row filtering (policyType 2) ---

ensure_policy "exclude-anything-but-checkouts" "$(cat <<EOF
{
  "service": "$SERVICE",
  "name": "exclude-anything-but-checkouts",
  "policyType": 2,
  "isEnabled": true,
  "isAuditEnabled": true,
  "resources": {
    "catalog": {"values": ["nessie"]},
    "schema":  {"values": ["streaming"]},
    "table":   {"values": ["events"]}
  },
  "rowFilterPolicyItems": [{
    "groups": ["Data Analyst"],
    "accesses": [{"type": "select", "isAllowed": true}],
    "delegateAdmin": false,
    "rowFilterInfo": {"filterExpr": "event_type = 'checkout'"}
  }]
}
EOF
)"
add_user_to_policy "all - trinouser" "{USER}"   # impersonate, for Superset
add_user_to_policy "all - queryid"   "{USER}"   # execute, for Superset
log "Done."
