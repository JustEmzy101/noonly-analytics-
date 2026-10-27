#!/usr/bin/env bash
# Start the bootstrap in the background; it waits for Ranger by itself
/opt/ranger-init.sh &
# Hand off to the original startup so Ranger stays PID 1
exec "$@"
