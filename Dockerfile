# Multi-stage would rebuild here; the jar is built on the host (mvn clean verify) so the
# image step stays fast and reproducible offline. Base image pulled via mirror because
# docker.io egress is blocked on the authoring machine; swap prefix on other networks.
FROM docker.m.daocloud.io/library/eclipse-temurin:21-jre
WORKDIR /app
COPY target/fraud-detector-*.jar app.jar
EXPOSE 8080
USER 65532:65532
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-jar", "/app/app.jar"]
