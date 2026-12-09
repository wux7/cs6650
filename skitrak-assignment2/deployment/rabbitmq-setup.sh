#!/usr/bin/env bash
# Sets up RabbitMQ with the management UI on this EC2 instance, in Docker.
# Works on Amazon Linux 2023 and Ubuntu.
#
# Run on the RabbitMQ instance:
#   RABBIT_PASS='choose-a-password' bash rabbitmq-setup.sh
#
# - User: RABBIT_USER (default skitrak) with full access to vhost "/". The guest user is not created.
# - Ports: 5672 (AMQP) and 15672 (management UI). In the instance's security group, allow 5672
#   from the ingest servers' and consumer's security groups, and 15672 only from your own IP.
# - Data (durable queues and messages) is kept in the Docker volume rabbitmq-data, so it survives
#   restarts. The container restarts automatically, including after a reboot.
# - Size: use at least a t3.small. RabbitMQ blocks publishers when it uses 40% of memory, and
#   10 queues x 100K messages does not fit in that on a 1 GB instance.
set -euo pipefail

RABBIT_USER="${RABBIT_USER:-skitrak}"
: "${RABBIT_PASS:?set RABBIT_PASS, e.g. RABBIT_PASS='...' bash rabbitmq-setup.sh}"
IMAGE="rabbitmq:3.13-management"

# Install Docker
if ! command -v docker > /dev/null; then
  if grep -q 'ID="amzn"' /etc/os-release; then
    sudo dnf install -y docker
  else
    sudo apt-get update && sudo apt-get install -y docker.io
  fi
fi
sudo systemctl enable --now docker

# (Re)create the container. The data volume is kept. The user is created only the first time
# the volume is empty; to change it later use rabbitmqctl (see the end of this script).
sudo docker rm -f rabbitmq > /dev/null 2>&1 || true
sudo docker volume create rabbitmq-data > /dev/null
sudo docker run -d --name rabbitmq \
  --hostname rabbit \
  --restart unless-stopped \
  -p 5672:5672 -p 15672:15672 \
  -v rabbitmq-data:/var/lib/rabbitmq \
  -e RABBITMQ_DEFAULT_USER="$RABBIT_USER" \
  -e RABBITMQ_DEFAULT_PASS="$RABBIT_PASS" \
  "$IMAGE" > /dev/null
# --hostname is fixed because RabbitMQ stores its data under the host name; a new random
# name on each run would start with an empty broker.

echo "waiting for RabbitMQ to start..."
for _ in $(seq 1 60); do
  if sudo docker exec rabbitmq rabbitmq-diagnostics -q ping > /dev/null 2>&1; then break; fi
  sleep 2
done
sudo docker exec rabbitmq rabbitmq-diagnostics -q ping > /dev/null

echo "users:"
sudo docker exec rabbitmq rabbitmqctl -q list_users

IP=$(hostname -I 2>/dev/null | awk '{print $1}')
echo
echo "RabbitMQ is running."
echo "  AMQP for servers and consumer: RABBIT_HOST=$IP  RABBIT_USER=$RABBIT_USER"
echo "  Management UI:                 http://<public-ip>:15672  (log in as $RABBIT_USER)"
echo
echo "Useful commands:"
echo "  sudo docker exec rabbitmq rabbitmqctl list_queues name messages messages_unacknowledged"
echo "  sudo docker exec rabbitmq rabbitmqctl change_password $RABBIT_USER '<new password>'"
echo "  sudo docker logs -f rabbitmq"
