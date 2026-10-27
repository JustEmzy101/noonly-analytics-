#!/usr/bin/bash
set -e

#
# Always install local overrides first
#
/app/docker/docker-bootstrap.sh

if [ "$SUPERSET_LOAD_EXAMPLES" = "yes" ]; then
    STEP_CNT=6
else
    STEP_CNT=5
fi

echo_step() {
cat <<EOF
######################################################################
Init Step ${1}/${STEP_CNT} [${2}] -- ${3}
######################################################################
EOF
}
ADMIN_PASSWORD="${ADMIN_PASSWORD:?set ADMIN_PASSWORD}"
ALICE_PASSWORD="${USER1_PASSWORD:?set USER1_PASSWORD}"
BOB_PASSWORD="${USER2_PASSWORD:?set USER2_PASSWORD}"
CAROL_PASSWORD="${USER3_PASSWORD:?set USER3_PASSWORD}"

# Connection URIs for each user's database
ADMIN_DB_URI="${USER1_DB_URI:-trino://admin:${ADMIN_PASSWORD}@trino:8443/nessie}"
ALICE_DB_URI="${ALICE_DB_URI:-trino://alice:${ALICE_PASSWORD}@trino:8443/nessie}"
BOB_DB_URI="${BOB_DB_URI:-trino://bob:${BOB_PASSWORD}@trino:8443/nessie}"
CAROL_DB_URI="${CAROL_DB_URI:-trino://carol:${CAROL_PASSWORD}@trino:8443/nessie}"

# If Cypress run – overwrite the password for admin and export env variables
if [ "$CYPRESS_CONFIG" == "true" ]; then
    ADMIN_PASSWORD="general"
    export SUPERSET_TESTENV=true
    export POSTGRES_DB=superset_cypress
    export SUPERSET__SQLALCHEMY_DATABASE_URI=postgresql+psycopg2://superset:superset@db:5432/superset_cypress
fi
# Initialize the database
echo_step "1" "Starting" "Applying DB migrations"
superset db upgrade
echo_step "1" "Complete" "Applying DB migrations"

# Create an admin user
echo_step "2" "Starting" "Setting up admin user ( admin )"
if [ "$CYPRESS_CONFIG" == "true" ]; then
    superset load_test_users
else
    superset fab create-admin \
        --username admin \
        --email admin@superset.com \
        --password "$ADMIN_PASSWORD" \
        --firstname Superset \
        --lastname Admin
fi
echo_step "2" "Complete" "Setting up admin user"
# Create default roles and permissions
echo_step "3" "Starting" "Setting up roles and perms"
superset init
echo_step "3" "Complete" "Setting up roles and perms"

# Create additional users
echo_step "4" "Starting" "Setting up additional users ( user1, user2, user3 )"
superset fab create-user \
    --username alice \
    --email user1@superset.com \
    --password "$ALICE_PASSWORD" \
    --firstname Alice \
    --lastname Wonderland \
    --role Gamma
superset fab create-user \
    --username bob \
    --email user2@superset.com \
    --password "$BOB_PASSWORD" \
    --firstname Bob \
    --lastname Fisher \
    --role Gamma
superset fab create-user \
    --username carol \
    --email user3@superset.com \
    --password "$CAROL_PASSWORD" \
    --firstname Carol \
    --lastname Samaha \
    --role Gamma
echo_step "4" "Complete" "Setting up additional users"

# Create one database connection per user and grant SQL Lab access
echo_step "5" "Starting" "Setting up database connections and SQL Lab access"
superset set-database-uri -d "admin_db" -u "$ADMIN_DB_URI"
superset set-database-uri -d "alice_db" -u "$ALICE_DB_URI"
superset set-database-uri -d "bob_db" -u "$BOB_DB_URI"
superset set-database-uri -d "carol_db" -u "$CAROL_DB_URI"
python - <<'PYEOF'
from superset.app import create_app
import json

TRINO_EXTRA = {
    "engine_params": {
        "connect_args": {
            "http_scheme": "https",
            "verify": "/etc/superset/certs/rootCA.pem",
        }
    }
}

SKIP_ROLE_ASSIGNMENT = {"admin"}

app = create_app()
with app.app_context():
    from superset import db, security_manager as sm
    from superset.models.core import Database

    base_roles = [sm.find_role("Gamma"), sm.find_role("sql_lab")]

    for username in ("admin", "alice", "bob", "carol"):
        database = (
            db.session.query(Database)
            .filter_by(database_name=f"{username}_db")
            .one()
        )
        database.extra = json.dumps(TRINO_EXTRA)

        # Admin keeps its existing roles; only the connection config is updated
        if username in SKIP_ROLE_ASSIGNMENT:
            db.session.commit()
            print(f"{username}: extra updated, roles left unchanged")
            continue

        # Role that can access only this user's database
        role_name = f"{username}_db_access"
        role = sm.find_role(role_name) or sm.add_role(role_name)
        pvm = sm.add_permission_view_menu("database_access", database.perm)
        sm.add_permission_role(role, pvm)

        # Gamma + sql_lab + the per-user database role
        user = sm.find_user(username=username)
        user.roles = list({r.id: r for r in base_roles + [role]}.values())
        db.session.commit()
        print(f"{username}: {[r.name for r in user.roles]}")
PYEOF

echo_step "5" "Complete" "Setting up database connections and SQL Lab access"
if [ "$SUPERSET_LOAD_EXAMPLES" = "yes" ]; then
    # Load some data to play with
    echo_step "6" "Starting" "Loading examples"


    # If Cypress run which consumes superset_test_config – load required data for tests
    if [ "$CYPRESS_CONFIG" == "true" ]; then
        superset load_examples --load-test-data
    else
        superset load_examples
    fi
    echo_step "6" "Complete" "Loading examples"
fi
