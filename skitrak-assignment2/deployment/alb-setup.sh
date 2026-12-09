#!/usr/bin/env bash
# Creates the ALB for the ingest servers, with the settings from the A2 spec:
#   target group on Tomcat :8080, health check every 30 s (timeout 5 s, healthy 2, unhealthy 3),
#   sticky sessions (ALB cookie), idle timeout 120 s, HTTP :80 listener.
# WebSocket needs no setting: the ALB passes the upgrade through on a normal HTTP listener.
#
# Fill in the four values below, then run: bash alb-setup.sh
# Security groups: the ALB's group allows port 80 from your client; the instances' group
# allows port 8080 from the ALB's group.
set -euo pipefail

VPC_ID="vpc-01bd9a3b9bbbb67aa"
SUBNETS="subnet-07d40cf14c93eb70e subnet-0f708809dd4e3d73c"
ALB_SG="sg-0e47bc750d1a50a93"
INSTANCES="i-02b1ec5adb868af98 i-0cb4f3fc7062275b0"

# The WAR is deployed as skitrak.war, so Tomcat serves /health under /skitrak.
HEALTH_PATH="/skitrak/health"

TG_ARN=$(aws elbv2 create-target-group \
  --name skitrak-tg \
  --protocol HTTP --port 8080 --vpc-id "$VPC_ID" --target-type instance \
  --health-check-protocol HTTP --health-check-path "$HEALTH_PATH" \
  --health-check-interval-seconds 30 --health-check-timeout-seconds 5 \
  --healthy-threshold-count 2 --unhealthy-threshold-count 3 \
  --matcher HttpCode=200 \
  --query 'TargetGroups[0].TargetGroupArn' --output text)
echo "target group: $TG_ARN"

aws elbv2 modify-target-group-attributes --target-group-arn "$TG_ARN" --attributes \
  Key=stickiness.enabled,Value=true \
  Key=stickiness.type,Value=lb_cookie \
  Key=stickiness.lb_cookie.duration_seconds,Value=86400

TARGETS=()
for id in $INSTANCES; do TARGETS+=("Id=$id"); done
aws elbv2 register-targets --target-group-arn "$TG_ARN" --targets "${TARGETS[@]}"

# shellcheck disable=SC2086  # SUBNETS is a space-separated list on purpose
ALB_ARN=$(aws elbv2 create-load-balancer \
  --name skitrak-alb --type application --scheme internet-facing \
  --subnets $SUBNETS --security-groups "$ALB_SG" \
  --query 'LoadBalancers[0].LoadBalancerArn' --output text)
echo "load balancer: $ALB_ARN"

aws elbv2 modify-load-balancer-attributes --load-balancer-arn "$ALB_ARN" --attributes \
  Key=idle_timeout.timeout_seconds,Value=120

aws elbv2 create-listener --load-balancer-arn "$ALB_ARN" \
  --protocol HTTP --port 80 \
  --default-actions Type=forward,TargetGroupArn="$TG_ARN" > /dev/null

aws elbv2 wait load-balancer-available --load-balancer-arns "$ALB_ARN"
DNS=$(aws elbv2 describe-load-balancers --load-balancer-arns "$ALB_ARN" \
  --query 'LoadBalancers[0].DNSName' --output text)

echo
echo "ALB ready. Client URL:    http://$DNS/skitrak"
echo "Check target health:      aws elbv2 describe-target-health --target-group-arn $TG_ARN"
