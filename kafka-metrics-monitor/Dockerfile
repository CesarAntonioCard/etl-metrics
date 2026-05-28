# First stage: build the custom JRE
FROM eclipse-temurin:21-jdk-alpine AS jre-builder

# Install binutils, required by jlink
RUN apk update &&  \
    apk add --no-cache binutils

# Build small JRE image
RUN $JAVA_HOME/bin/jlink \
         --verbose \
         --add-modules ALL-MODULE-PATH \
         --strip-debug \
         --no-man-pages \
         --no-header-files \
         --compress=2 \
		 --output /optimized-jdk-21 && \
 	     # Clean up binutils to reduce image size
 	     apk del binutils

# Second stage: Use the custom JRE and build the app image
FROM alpine:3.21
ENV JAVA_HOME=/optimized-jdk-21
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Copy JRE from the base image
COPY --from=jre-builder /optimized-jdk-21 $JAVA_HOME

# Add app user
ARG APPLICATION_USER=spring

# Create a user to run the application
RUN addgroup --system $APPLICATION_USER && \
    adduser --system --ingroup $APPLICATION_USER --disabled-password $APPLICATION_USER

# fix library from trivy report
RUN apk update && \
    apk upgrade && \
    rm -rf /var/cache/apk/*

# Create the application directory
RUN mkdir -p /app && chown -R $APPLICATION_USER /app

RUN mkdir -p /app/resources && chown -R $APPLICATION_USER /app/resources

RUN mkdir -p /app/logs && chown -R $APPLICATION_USER /app/logs

# Copy the application JAR
COPY --chown=$APPLICATION_USER:$APPLICATION_USER kafka-metrics-monitor/target/*.jar /app/kafka-metrics-monitor.jar

COPY --chown=$APPLICATION_USER:$APPLICATION_USER kafka-metrics-monitor/src/main/resources/*.p12 /app/resources

# Set working directory
WORKDIR /app

# Run the application
USER $APPLICATION_USER

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/kafka-metrics-monitor.jar"]
