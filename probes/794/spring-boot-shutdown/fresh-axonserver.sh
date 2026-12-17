#!/usr/bin/env zsh
# Usage: fresh-axonserver.sh
# Recreates the probe Axon Server (ports 18124/18024) and initialises it with a DCB default context.
docker rm -f probe794-axonserver >/dev/null 2>&1
docker run -d --name probe794-axonserver -p 18124:8124 -p 18024:8024 -e AXONIQ_AXONSERVER_DEVMODE_ENABLED=true axoniq/axonserver:2026.1.7 >/dev/null
for i in {1..60}; do sleep 2; c=$(curl -s -o /dev/null -w '%{http_code}' -X POST 'http://localhost:18024/v2/cluster/init?dcb=true'); [ "$c" = 202 ] && break; done
sleep 10
