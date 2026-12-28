FROM eclipse-temurin:17-jdk-noble AS build
WORKDIR /src
COPY gradlew settings.gradle.kts ./
COPY gradle gradle
RUN ./gradlew --version
COPY runner/build.gradle.kts runner/
RUN ./gradlew -q :runner:dependencies --configuration runtimeClasspath >/dev/null
COPY runner/src/main runner/src/main
RUN ./gradlew -q :runner:shadowJar :runner:launcher

FROM flink:2.2.2-java17
COPY --from=build /src/runner/build/libs/runner.jar /opt/flink/lib/streamops-runner.jar
COPY --from=build /src/runner/build/libs/launcher.jar /opt/streamops/launcher.jar
COPY runner/start.sh /opt/streamops/start.sh
# A new volume takes its owner from this folder.
USER root
RUN install -d -o flink -g flink /flink-data
USER flink
ENTRYPOINT ["/opt/streamops/start.sh"]
