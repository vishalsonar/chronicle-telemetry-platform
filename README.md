# chronicle-spring-logger
Spring Boot starter for async logging via Chronicle Queue. Off-heap, crash-safe, zero config.

## Server Command
CHRONICLE_BASE_DIR="$(pwd)/chronicle" \
CHRONICLE_OUTPUT_LOG_DIR="$(pwd)/chronicle/aggregated-logs" \
CHRONICLE_BACKPRESSURE_DISK_USAGE_THRESHOLD_PCT=95.0 \
java \
--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED \
--add-exports=java.base/jdk.internal.ref=ALL-UNNAMED \
--add-exports=java.base/jdk.internal.util=ALL-UNNAMED \
--add-exports=java.base/sun.nio.ch=ALL-UNNAMED \
--add-exports=jdk.compiler/com.sun.tools.javac.file=ALL-UNNAMED \
--add-opens=java.base/java.lang=ALL-UNNAMED \
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
--add-opens=java.base/java.io=ALL-UNNAMED \
--add-opens=java.base/java.util=ALL-UNNAMED \
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
--add-opens=java.base/java.nio=ALL-UNNAMED \
--add-opens=java.base/java.nio.channels.spi=ALL-UNNAMED \
-jar telemetry-server/build/libs/telemetry-server-1.0.0.jar

## Client Command
CHRONICLE_BASE_DIR="$(pwd)/chronicle" \
SPRING_APPLICATION_NAME="telemetry-client" \
java \
--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED \
--add-exports=java.base/jdk.internal.ref=ALL-UNNAMED \
--add-exports=java.base/jdk.internal.util=ALL-UNNAMED \
--add-exports=java.base/sun.nio.ch=ALL-UNNAMED \
--add-exports=jdk.compiler/com.sun.tools.javac.file=ALL-UNNAMED \
--add-opens=java.base/java.lang=ALL-UNNAMED \
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
--add-opens=java.base/java.io=ALL-UNNAMED \
--add-opens=java.base/java.util=ALL-UNNAMED \
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
--add-opens=java.base/java.nio=ALL-UNNAMED \
--add-opens=java.base/java.nio.channels.spi=ALL-UNNAMED \
-jar telemetry-client/build/libs/telemetry-client-1.0.0.jar \
--server.port=8081
