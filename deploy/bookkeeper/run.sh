#!/bin/sh
# What the containers of the local stack and of the tests run:
#
#   run.sh init     makes the cluster in ZooKeeper, if there is none. It deletes nothing
#   run.sh bookie   one bookie
#   run.sh bridge   the bridge of the Chat service
#   run.sh java ... any other command, as on AWS
set -eu

java_with() {
  heap=$1 direct=$2
  shift 2
  # shellcheck disable=SC2086 # exec or nothing
  ${run:-} java "-Xms$heap" "-Xmx$heap" "-XX:MaxDirectMemorySize=$direct" -XX:+UseG1GC -XX:+ExitOnOutOfMemoryError \
    -Dio.netty.leakDetectionLevel=disabled -Dio.netty.tryReflectionSetAccessible=true \
    --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED \
    --add-opens=java.base/java.util.zip=ALL-UNNAMED --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED \
    --add-opens=java.base/jdk.internal.platform=ALL-UNNAMED -Dlog4j.configurationFile=/conf/log4j2.xml "$@"
}
shell() { java_with 64m 64m -cp '/lib/bk/*' org.apache.bookkeeper.bookie.BookieShell -conf /conf/bookie.conf "$@"; }

case ${1:-} in
  init)
    # /bookkeeper itself is made here, and everything below it by BookKeeper, which refuses
    # if there is a cluster already.
    java_with 64m 64m -cp '/lib/bk/*' org.apache.zookeeper.ZooKeeperMain -server zookeeper:2181 create /bookkeeper >/dev/null 2>&1 || true
    if ! shell whatisinstanceid >/dev/null 2>&1; then
      shell initnewcluster
      shell whatisinstanceid
    fi
    echo "BookKeeper: the cluster is there"
    ;;
  bookie)
    run=exec conf=/conf/bookie.conf
    if [ -n "${PACK_EVERY:-}" ]; then # its own interval for packing old logs, see bookie.conf
      sed "s/^minorCompactionInterval=.*/minorCompactionInterval=$PACK_EVERY/" "$conf" >/tmp/bookie.conf
      conf=/tmp/bookie.conf
    fi
    java_with "${HEAP:-256m}" "${DIRECT:-256m}" -cp '/lib/bk/*' org.apache.bookkeeper.server.Main --conf "$conf"
    ;;
  bridge)
    run=exec
    export BK_METADATA_URI="${BK_METADATA_URI:-zk+hierarchical://zookeeper:2181/bookkeeper/ledgers}" ZK_SERVERS="${ZK_SERVERS:-zookeeper:2181}"
    export BRIDGE_PORT="${BRIDGE_PORT:-9500}" BK_ENSEMBLE="${BK_ENSEMBLE:-3}" BK_WRITE_QUORUM="${BK_WRITE_QUORUM:-3}" BK_ACK_QUORUM="${BK_ACK_QUORUM:-2}"
    export BRIDGE_WORKERS="${BRIDGE_WORKERS:-2}" BRIDGE_IO_THREADS="${BRIDGE_IO_THREADS:-2}"
    java_with "${HEAP:-256m}" "${DIRECT:-128m}" -cp '/lib/bridge.jar:/lib/bk/*' bkexp.Bridge
    ;;
  "")
    echo "usage: run.sh init|bookie|bridge|<command>" >&2
    exit 2
    ;;
  *) exec "$@" ;;
esac
