MVN ?= mvn
GEN_MAIN = com.acme.frauddetector.tools.datagen.DataGen
VERIFY_MAIN = com.acme.frauddetector.tools.datagen.VerifyDecisions

.PHONY: test run demo clean gen verify-data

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

## Run the detector and publish synthetic transactions through it.
## The demo source lives in test scope, so the run intentionally uses the test classpath;
## the packaged jar never contains demo or load tooling.
demo:
	$(MVN) -q spring-boot:run -Dspring-boot.run.useTestClasspath=true \
	  -Dspring-boot.run.arguments=--fraud.demo.source.enabled=true

clean:
	$(MVN) -q clean
