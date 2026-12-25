#!/bin/bash
# es.sh start <version> <volume> | stop | wipe <volume>
N=fr-pr-307; P=19307
case "$1" in
start) [ "$(docker ps -q --filter label=fr-pr-test | wc -l)" -ge 5 ] && { echo "five test containers already running"; exit 1; }
  docker volume create "$3" --label fr-pr-test >/dev/null
  docker run -d --name $N --label fr-pr-test -v "$3":/usr/share/elasticsearch/data -p 127.0.0.1:$P:9200 -e cluster.name=foundatio-repositories-tests -e discovery.type=single-node -e xpack.security.enabled=false -e action.destructive_requires_name=false -e ingest.geoip.downloader.enabled=false -e cluster.routing.allocation.disk.threshold_enabled=false -e ES_JAVA_OPTS="-Xms512m -Xmx512m" docker.elastic.co/elasticsearch/elasticsearch:$2 >/dev/null
  for i in $(seq 90); do curl -sf "http://127.0.0.1:$P/_cluster/health?wait_for_status=yellow&timeout=5s" >/dev/null && { curl -s http://127.0.0.1:$P | grep '"number"'; exit 0; }; sleep 1; done
  docker logs --tail 20 $N; exit 1;;
stop) docker stop -t 60 $N >/dev/null; docker rm $N >/dev/null; echo stopped;;
wipe) docker volume rm "$2";;
esac
