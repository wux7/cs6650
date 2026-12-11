#!/usr/bin/env bash
# Installs PostgreSQL 16 on this EC2 instance (Amazon Linux 2023), creates the skitrak database
# and user, and applies database/schema.sql. Safe to run again.
#
# Copy this script and schema.sql to the database instance, then run it there:
#   scp -i key.pem deployment/postgres-setup.sh database/schema.sql ec2-user@<db-public-ip>:~
#   DB_PASS='choose-a-password' bash postgres-setup.sh
#
# Optional: DB_USER (default skitrak), DB_NAME (default skitrak),
#           SCHEMA (default schema.sql next to this script),
#           ALLOW_CIDR (who may connect with a password; default: the private IP ranges).
# - Port 5432. In the instance's security group, allow 5432 from the ingest servers' and the
#   consumer's security groups only.
# - The password is read from DB_PASS and passed to psql through the environment, so it never
#   shows on a command line.
set -euo pipefail

DB_USER="${DB_USER:-skitrak}"
DB_NAME="${DB_NAME:-skitrak}"
: "${DB_PASS:?set DB_PASS, e.g. DB_PASS='...' bash postgres-setup.sh}"
SCHEMA="${SCHEMA:-$(dirname "$0")/schema.sql}"
ALLOW_CIDR="${ALLOW_CIDR:-10.0.0.0/8 172.16.0.0/12 192.168.0.0/16}"
DATA=/var/lib/pgsql/data

if [ ! -f "$SCHEMA" ]; then
  echo "schema not found at $SCHEMA; copy database/schema.sql next to this script or set SCHEMA" >&2
  exit 1
fi

# Install and create the data directory (first run only)
sudo dnf install -y postgresql16-server
if ! sudo test -f "$DATA/PG_VERSION"; then
  sudo postgresql-setup --initdb
fi
sudo systemctl enable --now postgresql

# Accept connections from other instances, with a password. Our lines go first in pg_hba.conf
# because the first matching line wins, and the default file uses "ident" for 127.0.0.1.
sudo -u postgres psql -q -c "ALTER SYSTEM SET listen_addresses = '*'"
if ! sudo grep -q "# skitrak" "$DATA/pg_hba.conf"; then
  {
    echo "# skitrak: password logins from localhost and the VPC"
    echo "host    $DB_NAME    $DB_USER    127.0.0.1/32    scram-sha-256"
    for cidr in $ALLOW_CIDR; do
      echo "host    $DB_NAME    $DB_USER    $cidr    scram-sha-256"
    done
    sudo cat "$DATA/pg_hba.conf"
  } > /tmp/pg_hba.conf.new
  sudo install -o postgres -g postgres -m 600 /tmp/pg_hba.conf.new "$DATA/pg_hba.conf"
  rm /tmp/pg_hba.conf.new
fi
sudo systemctl restart postgresql

# User and database. \getenv reads the password from the environment; :'pass' quotes it safely.
sudo --preserve-env=DB_PASS -u postgres psql -q -v ON_ERROR_STOP=1 \
  -v user="$DB_USER" -v db="$DB_NAME" <<'SQL'
\getenv pass DB_PASS
SELECT format('CREATE ROLE %I LOGIN', :'user')
  WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'user') \gexec
ALTER ROLE :"user" PASSWORD :'pass';
SELECT format('CREATE DATABASE %I OWNER %I', :'db', :'user')
  WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'db') \gexec
SQL

# Schema, created as the app user so it owns the table. Sent on stdin: postgres can't read ~ec2-user.
{ echo "SET ROLE \"$DB_USER\";"; cat "$SCHEMA"; } | sudo -u postgres psql -q -v ON_ERROR_STOP=1 -d "$DB_NAME"

# Check that the app user can log in with the password over TCP, like the servers will.
PGPASSWORD="$DB_PASS" psql -h 127.0.0.1 -U "$DB_USER" -d "$DB_NAME" -c '\d swipes'

IP=$(hostname -I 2>/dev/null | awk '{print $1}')
echo
echo "PostgreSQL 16 is running."
echo "  For the servers and the consumer: DB_URL=jdbc:postgresql://$IP:5432/$DB_NAME  DB_USER=$DB_USER"
echo
echo "Useful commands:"
echo "  sudo -u postgres psql -d $DB_NAME -c 'SELECT count(*) FROM swipes'"
echo "  sudo -u postgres psql -c 'SELECT count(*) FROM pg_stat_activity'   # open connections"
echo "  sudo journalctl -u postgresql -f"
