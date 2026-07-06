# First stage: build the custom JRE
FROM eclipse-temurin:21-jdk-alpine AS jre-builder

RUN apk update && apk add --no-cache binutils

RUN $JAVA_HOME/bin/jlink \
         --verbose \
         --add-modules java.base,java.sql,java.management,java.naming,java.desktop,jdk.unsupported \
         --strip-debug \
         --no-man-pages \
         --no-header-files \
         --compress=2 \
         --output /optimized-jdk-21 && \
         apk del binutils

# Second stage: Use the custom JRE and build the app image
FROM alpine:3.21
ENV JAVA_HOME=/optimized-jdk-21
ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY --from=jre-builder /optimized-jdk-21 $JAVA_HOME

ARG APPLICATION_USER=spring

RUN addgroup --system $APPLICATION_USER && \
    adduser --system --ingroup $APPLICATION_USER --disabled-password $APPLICATION_USER

RUN apk update && apk upgrade && rm -rf /var/cache/apk/*

RUN mkdir -p /app && chown -R $APPLICATION_USER /app
RUN mkdir -p /app/logs && chown -R $APPLICATION_USER /app/logs

COPY --chown=$APPLICATION_USER:$APPLICATION_USER kafka-metrics-monitor/target/kafka-metrics-monitor.jar /app/kafka-metrics-monitor.jar

WORKDIR /app
USER $APPLICATION_USER

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/kafka-metrics-monitor.jar"]
