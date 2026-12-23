MVN ?= mvn

.PHONY: test run demo clean

## Compile + unit tests + EmbeddedKafka integration tests (no Docker required)
test:
	$(MVN) -q verify

## Run the detector against KAFKA_BOOTSTRAP_SERVERS (default localhost:9092)
run:
	$(MVN) -q spring-boot:run

## Run the detector and publish synthetic transactions through it
demo:
	$(MVN) -q spring-boot:run -Dspring-boot.run.arguments=--fraud.demo.source.enabled=true

clean:
	$(MVN) -q clean
