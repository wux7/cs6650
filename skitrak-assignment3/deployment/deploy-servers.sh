#!/usr/bin/env bash
# Deploys the ingest server WAR to each EC2 instance: copies the WAR, writes Tomcat's
# bin/setenv.sh with the RabbitMQ and database settings, restarts Tomcat, and checks /health.
#
# Run from your machine, after `mvn package` in server-v2:
#   KEY=~/key.pem RABBIT_HOST=10.0.0.10 RABBIT_PASS='...' \
#   DB_URL=jdbc:postgresql://10.0.0.20:5432/skitrak DB_PASS='...' bash deploy-servers.sh <ip> [<ip> ...]
#
# Optional: RABBIT_USER (default skitrak), POOL_SIZE (default 40), SSH_USER (default ec2-user),
#           DB_USER (default skitrak), DB_POOL_SIZE (default 5),
#           RATE_LIMIT_PER_SERVER (swipes/s per server, default 0 = no limit),
#           TOMCAT_HOME (default /opt/tomcat9), WAR (default ../server-v2/target/skitrak.war)
set -euo pipefail

: "${KEY:?set KEY to your .pem file}"
: "${RABBIT_HOST:?set RABBIT_HOST to the private IP of the RabbitMQ instance}"
: "${RABBIT_PASS:?set RABBIT_PASS}"
: "${DB_URL:?set DB_URL, e.g. jdbc:postgresql://<db-private-ip>:5432/skitrak}"
: "${DB_PASS:?set DB_PASS}"
RABBIT_USER="${RABBIT_USER:-skitrak}"
POOL_SIZE="${POOL_SIZE:-40}"
DB_USER="${DB_USER:-skitrak}"
DB_POOL_SIZE="${DB_POOL_SIZE:-5}"
RATE_LIMIT_PER_SERVER="${RATE_LIMIT_PER_SERVER:-0}"
SSH_USER="${SSH_USER:-ec2-user}"
TOMCAT_HOME="${TOMCAT_HOME:-/opt/tomcat9}"
WAR="${WAR:-$(dirname "$0")/../server-v2/target/skitrak.war}"

if [ $# -eq 0 ]; then
  echo "usage: KEY=... RABBIT_HOST=... RABBIT_PASS=... $0 <server-ip> [<server-ip> ...]" >&2
  exit 1
fi
if [ ! -f "$WAR" ]; then
  echo "WAR not found at $WAR; run mvn package in server-v2 first" >&2
  exit 1
fi
if ! unzip -l "$WAR" "WEB-INF/classes/lift-verticals.csv" >/dev/null 2>&1; then
  echo "the WAR has no lift-verticals.csv; add the starter lift table to server-v2/src/main/resources" >&2
  exit 1
fi

# setenv.sh is read by catalina.sh when Tomcat starts. Values are shell-quoted.
SETENV=$(printf 'export RABBIT_HOST=%q\nexport RABBIT_USER=%q\nexport RABBIT_PASS=%q\nexport POOL_SIZE=%q\nexport DB_URL=%q\nexport DB_USER=%q\nexport DB_PASS=%q\nexport DB_POOL_SIZE=%q\nexport RATE_LIMIT_PER_SERVER=%q\n' \
  "$RABBIT_HOST" "$RABBIT_USER" "$RABBIT_PASS" "$POOL_SIZE" "$DB_URL" "$DB_USER" "$DB_PASS" "$DB_POOL_SIZE" \
  "$RATE_LIMIT_PER_SERVER")

SSH_OPTS=(-i "$KEY" -o StrictHostKeyChecking=accept-new)

for ip in "$@"; do
  echo "=== $ip"
  scp "${SSH_OPTS[@]}" -q "$WAR" "$SSH_USER@$ip:/tmp/skitrak.war"

  # The remote steps and the settings go over stdin, not the command line,
  # so the password never shows in a process list.
  {
    printf 'T=%q\n' "$TOMCAT_HOME"
    printf 'SETENV=%q\n' "$SETENV"
    cat <<'REMOTE'
set -e
echo "$SETENV" | sudo tee "$T/bin/setenv.sh" > /dev/null
sudo chown --reference="$T/bin/catalina.sh" "$T/bin/setenv.sh"
sudo chmod 600 "$T/bin/setenv.sh"

# stop Tomcat, replace the WAR and its unpacked copy, start it again
UNIT=$(systemctl list-unit-files 2>/dev/null | awk '/^tomcat/ {print $1; exit}')
if [ -n "$UNIT" ]; then
  sudo systemctl stop "$UNIT"
else
  sudo "$T/bin/shutdown.sh" > /dev/null 2>&1 || true
  sleep 3
fi
sudo rm -rf "${T:?}/webapps/skitrak"
sudo install -m 644 --owner="$(stat -c %U "$T/webapps")" /tmp/skitrak.war "$T/webapps/skitrak.war"
if [ -n "$UNIT" ]; then
  sudo systemctl start "$UNIT"
else
  sudo "$T/bin/startup.sh" > /dev/null
fi

# wait for the app to answer
for _ in $(seq 1 30); do
  if curl -sf http://localhost:8080/skitrak/health; then echo; exit 0; fi
  sleep 2
done
echo "no answer from /skitrak/health after 60 s; check $T/logs/catalina.out" >&2
exit 1
REMOTE
  } | ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" 'bash -s'
done

echo
echo "Deployed to $# server(s). Each /health above should show broker UP and its own serverId."
