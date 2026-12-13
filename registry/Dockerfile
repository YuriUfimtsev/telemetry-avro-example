# syntax=docker/dockerfile:1
FROM scratch AS registry-packages
ADD --checksum=sha256:72140ea7c7dfea431628a5cac3523910b5aa2614d186784b4699ccaceac1984e https://packages.confluent.io/deb/7.9/pool/main/c/confluent-common/confluent-common_7.9.0-1_all.deb /confluent-common.deb
ADD --checksum=sha256:5d2eb59863572ba53f36f619ddb783a8fa838549534a8221a6e3b1e75fe85ef1 https://packages.confluent.io/deb/7.9/pool/main/c/confluent-rest-utils/confluent-rest-utils_7.9.0-1_all.deb /confluent-rest-utils.deb
ADD --checksum=sha256:8edb10c611b0ec32d092ed4b6b71b7590820432c744f7aa06b3f3b83edfd1781 https://packages.confluent.io/deb/7.9/pool/main/c/confluent-schema-registry/confluent-schema-registry_7.9.0-1_all.deb /confluent-schema-registry.deb

FROM eclipse-temurin:21-jdk AS unpack
COPY --from=registry-packages / /packages/
RUN mkdir -p /registry && for pkg in /packages/*.deb; do dpkg-deb -x "$pkg" /registry || exit 1; done

FROM apache/kafka:3.9.0
COPY --from=unpack /registry/usr/share/java/ /opt/registry/lib/
COPY registry.properties /opt/registry/registry.properties
ENTRYPOINT ["java", "-Xmx384m", "-cp", "/opt/registry/lib/schema-registry/*:/opt/registry/lib/rest-utils/*:/opt/registry/lib/confluent-common/*", "io.confluent.kafka.schemaregistry.rest.SchemaRegistryMain", "/opt/registry/registry.properties"]
