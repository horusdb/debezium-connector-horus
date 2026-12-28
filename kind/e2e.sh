#!/usr/bin/env bash
# The test on Kubernetes, with Strimzi, as CI runs it
# (.github/workflows/kind.yml): creates a kind cluster, with Horus by its
# operator, and Kafka and two workers of Kafka Connect that have the connector's
# zip by Strimzi's, and runs KindIT. Needs docker, kind, kubectl, a JDK and
# Maven. Images that docker has already are not pulled or built again. Settings,
# from the environment:
#
#   KEEP_CLUSTER  set: keep the kind cluster at the end; the next run uses it
#   MAVEN_ARGS    more arguments for Maven (Maven's own setting)
#
# If it fails, the state and logs are in target/kind/logs.
set -euo pipefail

STRIMZI=1.4.0 # (one that has version.kafka of pom.xml)
KAFKA_IMAGE=quay.io/strimzi/kafka:$STRIMZI-kafka-4.4.0
CONNECT_IMAGE=connect-horus:e2e
OPERATOR_IMAGE=ghcr.io/horusdb/horus-operator:latest # (built here: a login is needed to pull it)
IMAGES=("$KAFKA_IMAGE" "quay.io/strimzi/operator:$STRIMZI" ghcr.io/horusdb/horus:latest)
CLUSTER=debezium-connector-horus

cd "$(dirname "$0")/.."
log() { echo "==> $*" >&2; }

finish() {
  rc=$?
  if [ "$rc" != 0 ]; then
    log "failed: the state and logs are in target/kind/logs"
    mkdir -p target/kind/logs
    kubectl get all,horuscluster,horusdatacenter,kafka,kafkanodepool,kafkaconnect,kafkaconnector -o yaml > target/kind/logs/resources.yaml 2>&1 || true
    kubectl get pods,events -o wide > target/kind/logs/events.txt 2>&1 || true
    kind export logs --name "$CLUSTER" target/kind/logs/kind > /dev/null 2>&1 || true
  fi
  if [ -z "${KEEP_CLUSTER:-}" ]; then
    kind delete cluster --name "$CLUSTER" || true
  fi
  exit "$rc"
}

log "building the connector and its image"
mvn -B -ntp package -DskipTests
rm -rf target/kind
mkdir -p target/kind/plugins
(cd target/kind/plugins && jar xf ../../debezium-connector-horus-*-plugin.zip)
for image in "${IMAGES[@]}"; do
  docker image inspect "$image" > /dev/null 2>&1 || docker pull -q "$image"
done
docker image inspect "$OPERATOR_IMAGE" > /dev/null 2>&1 \
  || docker build -q -t "$OPERATOR_IMAGE" https://github.com/horusdb/horus-operator.git#main
docker build -q -t "$CONNECT_IMAGE" --build-arg KAFKA_IMAGE="$KAFKA_IMAGE" -f kind/Dockerfile target/kind/plugins

export KUBECONFIG=$PWD/target/kind/kubeconfig
trap finish EXIT
if ! kind get clusters 2> /dev/null | grep -qx "$CLUSTER"; then
  log "creating the kind cluster"
  kind create cluster --name "$CLUSTER" --config kind/cluster.yaml --wait 5m
fi
kind get kubeconfig --name "$CLUSTER" > "$KUBECONFIG"

log "loading the images"
# (Of this platform only: kind load docker-image fails on images of several.)
for image in "${IMAGES[@]}" "$OPERATOR_IMAGE" "$CONNECT_IMAGE"; do
  docker save --platform "linux/$(docker version -f '{{.Server.Arch}}')" "$image" -o target/kind/image.tar
  kind load image-archive --name "$CLUSTER" target/kind/image.tar
done
rm target/kind/image.tar

log "installing Horus and Strimzi"
kubectl delete namespace e2e --ignore-not-found
kubectl create namespace e2e
kubectl config set-context --current --namespace e2e
curl -fsSL --retry 3 "https://github.com/strimzi/strimzi-kafka-operator/releases/download/$STRIMZI/strimzi-cluster-operator-$STRIMZI.yaml" \
  | sed 's/namespace: .*/namespace: e2e/' | kubectl apply --server-side --force-conflicts -f - > /dev/null
kubectl apply --server-side --force-conflicts -k kind/operator > /dev/null
kubectl apply -f kind/horus.yaml
kubectl rollout status deployment/strimzi-cluster-operator --timeout 5m
kubectl wait horuscluster/horus --for jsonpath='{.status.phase}'=Ready --timeout 5m

log "starting Kafka and Kafka Connect"
kubectl apply -f kind/kafka.yaml
kubectl wait kafka/kafka --for condition=Ready --timeout 5m
kubectl apply -f kind/connect.yaml
kubectl wait kafkaconnect/connect --for condition=Ready --timeout 5m

log "running the test"
KIND_E2E=1 mvn -B -ntp failsafe:integration-test failsafe:verify -Dit.test=KindIT
