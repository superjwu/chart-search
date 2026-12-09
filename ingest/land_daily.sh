#!/usr/bin/env bash
# Copy the Yahoo files (ingest/fetch_daily.py) untouched into the HDFS raw zone. Run from the repo root on the
# laptop. Only "^" is renamed (^GSPC.json -> INDEX-GSPC.json): hdfs dfs -put treats it as a glob character.
set -euo pipefail
H=hadoop@ec2-18-222-123-32.us-east-2.compute.amazonaws.com
SSH_OPTS="-i $HOME/.ssh/big_data -o IdentitiesOnly=yes"
tar czf /tmp/daily.tgz -C data daily
scp -q $SSH_OPTS /tmp/daily.tgz "$H:~/jiaxuanwu/shazam/lake/"
ssh $SSH_OPTS "$H" '
  set -e
  cd ~/jiaxuanwu/shazam/lake && rm -rf daily && tar xzf daily.tgz && rm daily.tgz
  for f in daily/^*.json; do [ -e "$f" ] && mv -- "$f" "daily/INDEX-${f#daily/^}"; done
  hdfs dfs -mkdir -p /jiaxuanwu/shazam/raw/yahoo/daily_chart
  hdfs dfs -put -f daily/*.json /jiaxuanwu/shazam/raw/yahoo/daily_chart/
  hdfs dfs -count -h /jiaxuanwu/shazam/raw/yahoo/daily_chart
  rm -rf daily'
