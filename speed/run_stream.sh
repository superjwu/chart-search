#!/usr/bin/env bash
# (Re)start the speed layer on the EMR primary:  bash speed/run_stream.sh   (log -> logs/stream_live.log)
source ~/.bash_profile >/dev/null 2>&1 || true   # $BS = MSK bootstrap servers
set -euo pipefail
cd "$(dirname "$0")/.."
pkill -f 'edu[.]uchicago[.]jiaxuanwu[.]shazam[.]StreamLive' && sleep 3 || true
# run from a private copy, so re-uploading the batch jar can't pull classes out from under the stream
cp jars/uber-shazam-batch-1.0-SNAPSHOT.jar jars/stream-live.jar

# The HBase shaded client (needs OpenTelemetry) and MSK IAM auth (needs AWS SDK v2) must be on the system
# classpath: classes loaded through --jars are invisible to them.
HB=/usr/lib/hbase/lib
TP=$HB/client-facing-thirdparty
CP=/etc/hbase/conf
CP=$CP:$HB/shaded-clients/hbase-shaded-client-byo-hadoop-2.6.4-amzn-2.jar
CP=$CP:$TP/opentelemetry-api-1.49.0.jar:$TP/opentelemetry-context-1.49.0.jar:$TP/opentelemetry-semconv-1.29.0-alpha.jar
CP=$CP:$(ls /usr/share/aws/aws-java-sdk-v2/aws-sdk-java-bundle-*.jar | head -1)

setsid nohup spark-submit --master 'local[2]' --driver-memory 2g --driver-class-path "$CP" \
  --class edu.uchicago.jiaxuanwu.shazam.StreamLive jars/stream-live.jar "$BS" \
  > logs/stream_live.log 2>&1 < /dev/null &
echo "started StreamLive (pid $!)"
