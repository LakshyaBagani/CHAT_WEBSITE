# The image for the bookies, the bridge and BookKeeper's own shell. First build the
# bridge: mvn --file services/chat/bridge/pom.xml package. The build context is the root
# of the repository. JAVA: eclipse-temurin:17-jre, see deploy/compose.yaml.
ARG JAVA=eclipse-temurin:17-jre@sha256:d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f
FROM ${JAVA}
COPY services/chat/bridge/target/lib /lib/bk
COPY services/chat/bridge/target/bridge-1.jar /lib/bridge.jar
COPY services/chat/bridge/log4j2.xml deploy/bookkeeper/bookie.conf /conf/
COPY deploy/bookkeeper/run.sh /run.sh
RUN mkdir -p /journal /ledgers
ENTRYPOINT ["/run.sh"]
