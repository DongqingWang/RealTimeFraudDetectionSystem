MVN ?= mvn
KEDA_VERSION ?= 2.21.2
GEN_MAIN = com.acme.frauddetector.tools.datagen.DataGen
VERIFY_MAIN = com.acme.frauddetector.tools.datagen.VerifyDecisions

.PHONY: test run demo clean gen verify-data up down image deploy-kind install-keda \
        chaos-restart chaos-node chaos-network probe-semantics deploy-cloud verify-cloud

## Generate synthetic data, e.g. make gen ARGS="file --count 1000000 --out target/datagen --seed 42"
## (tooling is test-scoped: never packaged into the boot jar)
gen:
	$(MVN) -q test-compile exec:java -Dexec.classpathScope=test -Dexec.mainClass=$(GEN_MAIN) -Dexec.args="$(ARGS)"

## Verify loss/duplicates, e.g. make verify-data ARGS="--manifest target/datagen --expect-dedup true"
verify-data:
	$(MVN) -q test-compile exec:java -Dexec.classpathScope=test -Dexec.mainClass=$(VERIFY_MAIN) -Dexec.args="$(ARGS)"

## Compile + unit tests + EmbeddedKafka integration tests (no Docker required)
test:
	$(MVN) -q verify

## Run the detector against KAFKA_BOOTSTRAP_SERVERS (default localhost:9092)
run:
	$(MVN) -q spring-boot:run

## Run the detector and publish 20 synthetic transactions through it.
## The app runs from the packaged jar; demo traffic comes from the test-scope
## datagen tool, so the jar never contains demo or load tooling.
## Needs a running broker (make up); leaves the full log in target/demo.log.
demo:
	@$(MVN) -q package -DskipTests
	@JAR=$$(ls target/fraud-detector-*.jar); \
	  KAFKA_BOOTSTRAP_SERVERS=$(BROKERS) nohup java -jar $$JAR > target/demo.log 2>&1 & \
	  echo $$! > target/demo.pid; \
	  for i in $$(seq 1 90); do \
	    curl -sf http://localhost:8080/actuator/health/readiness > /dev/null 2>&1 && break; \
	    sleep 1; \
	  done; \
	  curl -sf http://localhost:8080/actuator/health/readiness > /dev/null || \
	    { echo "app not ready; see target/demo.log"; kill $$(cat target/demo.pid); exit 1; }; \
	  $(MVN) -q test-compile exec:java -Dexec.classpathScope=test \
	    -Dexec.mainClass=$(GEN_MAIN) \
	    -Dexec.args="stream --count 20 --rate 10 --threads 1 --seed 42 --brokers $(BROKERS) --out target/demo-manifest"; \
	  for i in $$(seq 1 60); do \
	    [ $$(grep -c "decision txnId=" target/demo.log) -ge 20 ] && break; \
	    sleep 1; \
	  done; \
	  echo "== decisions =="; grep "decision txnId=" target/demo.log; \
	  kill $$(cat target/demo.pid) 2>/dev/null; rm -f target/demo.pid

clean:
	$(MVN) -q clean

## Local broker (Redpanda, digest-pinned) for demos and chaos runs
up:
	docker compose up -d redpanda
	docker compose ps

down:
	docker compose down -v

## Build the product image (jar must exist: mvn clean package -DskipTests)
image:
	docker build -t fraud-detector:local .

## kind cluster + in-cluster Redpanda + app manifests; KEDA optional (install-keda)
deploy-kind:
	kind get clusters | grep -qx fraud || kind create cluster --name fraud \
	  --config deploy/kind/cluster.yaml --image docker.m.daocloud.io/kindest/node:v1.34.0
	kubectl label node fraud-worker topology.kubernetes.io/zone=zone-a --overwrite
	kubectl label node fraud-worker2 topology.kubernetes.io/zone=zone-b --overwrite
	kubectl label node fraud-worker3 topology.kubernetes.io/zone=zone-c --overwrite
	$(MVN) -q clean package -DskipTests
	docker build -t fraud-detector:local .
	kind load docker-image fraud-detector:local --name fraud
	kubectl apply -f k8s/00-namespace.yaml -f k8s/05-redpanda.yaml -f k8s/10-configmap.yaml \
	  -f k8s/20-secret-example.yaml -f k8s/30-deployment.yaml -f k8s/35-decision-api.yaml \
	  -f k8s/50-pdb.yaml -f k8s/55-netpol.yaml -f k8s/65-metrics-server.yaml
	@kubectl get crd scaledobjects.keda.sh >/dev/null 2>&1 \
	  && kubectl apply -f k8s/70-scaledobject.yaml \
	  || kubectl apply -f k8s/60-hpa.yaml
	kubectl -n kube-system rollout status deploy/metrics-server --timeout=180s
	kubectl -n fraud rollout status sts/redpanda --timeout=180s
	kubectl -n fraud rollout status deploy/fraud-detector --timeout=180s
	kubectl -n fraud rollout status deploy/fraud-decision-api --timeout=180s
	@kubectl get crd scaledobjects.keda.sh >/dev/null 2>&1 \
	  || echo "KEDA not installed: baseline CPU HPA applied; run 'make install-keda' then re-run deploy-kind for lag-based scaling"

## KEDA operator via helm. github release downloads and the ghcr chart OCI are blocked
## on the authoring network; kedacore.github.io charts repo is reachable.
install-keda:
	helm repo add kedacore https://kedacore.github.io/charts >/dev/null 2>&1 || true
	helm repo update kedacore >/dev/null 2>&1
	kubectl -n fraud delete hpa fraud-detector-cpu --ignore-not-found
	helm upgrade --install keda kedacore/keda --version $(KEDA_VERSION) \
	  --namespace keda --create-namespace --wait --timeout 300s

RATE ?= 2000
DURATION ?= 30
BROKERS ?= localhost:19092
ACTUATOR ?= http://localhost:8080
THREADS ?= 4

## Load test, e.g. make load RATE=2000 DURATION=30 (needs a running app + broker).
## Writes a committed markdown summary under tools/loadtest/results/.
load:
	$(MVN) -q test-compile exec:java -Dexec.classpathScope=test \
	  -Dexec.mainClass=com.acme.frauddetector.tools.loadtest.LoadTest \
	  -Dexec.args="rate $(RATE) duration $(DURATION) brokers $(BROKERS) actuator $(ACTUATOR) threads $(THREADS) sha $(shell git rev-parse --short HEAD) note $(NOTE)"

chaos-restart:
	bash tools/chaos/chaos-restart.sh

## Cloud-services surface on in-cluster LocalStack: SQS ingest, S3 audit, CW Logs
deploy-cloud:
	bash deploy/kind/configure-mirrors.sh
	bash deploy/kind/node-tuning.sh
	bash deploy/kind/load-cloud-images.sh
	kubectl apply -f k8s/80-localstack.yaml -f k8s/86-netpol-cloud.yaml
	kubectl -n fraud rollout status deploy/localstack --timeout=600s
	kubectl -n fraud rollout restart deploy/fraud-detector
	kubectl -n fraud rollout status deploy/fraud-detector --timeout=240s

verify-cloud:
	bash tools/verify-cloud-surface.sh

chaos-node:
	bash tools/chaos/chaos-node.sh

chaos-network:
	bash tools/chaos/chaos-network.sh

probe-semantics:
	bash tools/chaos/probe-semantics.sh

## Broker-recreation recovery SLO: broker Ready -> first decision (default SLO 120s)
recovery-slo:
	bash tools/chaos/recovery-slo.sh

## SQS ingest IT against compose LocalStack (skipped automatically without SQS_IT_ENDPOINT)
it-sqs:
	docker compose up -d localstack
	SQS_IT_ENDPOINT=http://localhost:4566 $(MVN) -B verify -Dit.test=SqsIngestIT \
	  -Dtest=ZZZnone -Dsurefire.failIfNoSpecifiedTests=false
NOTE ?=
