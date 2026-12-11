# =====================================================================================================================
# Kafka Connect worker with the Confluent JDBC connector and current JDBC drivers baked in.
#
# Why a custom image?
#  - Installing the connector at container start (confluent-hub install ...) needs network on every start, and the
#    confluent-hub client is deprecated.
#  - JDBC drivers MUST live inside the connector's own lib/ folder. Kafka Connect isolates each plugin in its own
#    classloader, so drivers dropped elsewhere on plugin.path are invisible to the JDBC connector.
# =====================================================================================================================
ARG CP_VERSION

# ---------------------------------------------------------------------------------------------------------------------
# Stage 1: download and assemble the plugin
# ---------------------------------------------------------------------------------------------------------------------
FROM alpine:3 AS plugin
ARG KAFKA_CONNECT_JDBC_VERSION
ARG POSTGRES_JDBC_VERSION
ARG ORACLE_JDBC_VERSION
ARG MAVEN=https://repo1.maven.org/maven2

RUN apk add --no-cache curl unzip
WORKDIR /plugins

# Download the connector, then swap the outdated bundled Oracle (19.7) and PostgreSQL drivers for current ones,
# so exactly one version of each driver is on the connector's classpath.
RUN set -eux; \
    curl -fsSL -o jdbc.zip \
      "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-jdbc/versions/${KAFKA_CONNECT_JDBC_VERSION}/confluentinc-kafka-connect-jdbc-${KAFKA_CONNECT_JDBC_VERSION}.zip"; \
    unzip -q jdbc.zip; rm jdbc.zip; \
    mv "confluentinc-kafka-connect-jdbc-${KAFKA_CONNECT_JDBC_VERSION}" kafka-connect-jdbc; \
    LIB=kafka-connect-jdbc/lib; \
    rm -f $LIB/ojdbc8-*.jar $LIB/ucp-*.jar $LIB/xdb-*.jar $LIB/xmlparserv2-*.jar $LIB/oraclepki-*.jar \
          $LIB/osdt_*.jar $LIB/simplefan-*.jar $LIB/ons-*.jar $LIB/orai18n-*.jar $LIB/postgresql-*.jar; \
    curl -fsSL -o $LIB/postgresql-${POSTGRES_JDBC_VERSION}.jar \
      "${MAVEN}/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"; \
    curl -fsSL -o $LIB/ojdbc17-${ORACLE_JDBC_VERSION}.jar \
      "${MAVEN}/com/oracle/database/jdbc/ojdbc17/${ORACLE_JDBC_VERSION}/ojdbc17-${ORACLE_JDBC_VERSION}.jar"; \
    curl -fsSL -o $LIB/orai18n-${ORACLE_JDBC_VERSION}.jar \
      "${MAVEN}/com/oracle/database/nls/orai18n/${ORACLE_JDBC_VERSION}/orai18n-${ORACLE_JDBC_VERSION}.jar"; \
    ls -1 $LIB

# ---------------------------------------------------------------------------------------------------------------------
# Stage 2: Connect worker
# ---------------------------------------------------------------------------------------------------------------------
FROM confluentinc/cp-kafka-connect:${CP_VERSION}
COPY --from=plugin /plugins/ /usr/share/confluent-hub-components/
