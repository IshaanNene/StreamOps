#!/bin/sh
# The JobManager lists the jars in this folder as if they had been uploaded, so
# the control plane can start jobs without holding a jar. Flink empties the folder
# when it stops, so the jar is put back each time. It only lists names with a "_".
set -e
mkdir -p /tmp/streamops/flink-web-upload
cp /opt/streamops/launcher.jar /tmp/streamops/flink-web-upload/streamops_runner.jar
exec /docker-entrypoint.sh "$@"
