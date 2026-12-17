#!/usr/bin/env zsh
# Usage: run.sh <checkout> <close|fail|busy|drain>
# Runs ProbeApp against Axon Server on localhost:18124 (start it with fresh-axonserver.sh) using the compiled classes of
# axon-server-connector and axoniq-spring-boot-autoconfigure from <checkout>: a PR head or an origin/main worktree, after
#   ./mvnw -o -q compile -pl connector/axon-server-connector,dependency-injection/spring/spring-boot-autoconfigure
# Paid addons (MongoDB, PostgreSQL, multi-tenancy, ...) are left off the classpath, so no license is needed.
# Prints the PROBE lines and the JVM exit code; the full log goes to <mode>.log next to this script.
set -u
HERE=${0:A:h}
SRC=${1:A}
MODE=$2
CPFILE=$HERE/autoconf.cp
if [[ ! -f $CPFILE ]]; then
  (cd $SRC && ./mvnw -o -q dependency:build-classpath -pl dependency-injection/spring/spring-boot-autoconfigure \
      -Dmdep.includeScope=compile -Dmdep.outputFile=$CPFILE)
fi
KEEP=()
for j in ${(s.:.)"$(cat $CPFILE)"}; do
  case ${j:t} in
    axoniq-dead-letter*|axoniq-postgresql*|axoniq-mongo*|axoniq-multi-tenancy*|axoniq-event-streaming*|axoniq-springcloud*|axoniq-workflow*|axoniq-tracing*|axoniq-testcontainer*|axoniq-test-logging*|spring-boot-docker-compose*|spring-boot-testcontainers*|*-tests.jar|axon-server-connector-5*) ;;
    *) KEEP+=$j ;;
  esac
done
CP=$SRC/connector/axon-server-connector/target/classes:$SRC/dependency-injection/spring/spring-boot-autoconfigure/target/classes:${(j.:.)KEEP}
rm -rf $HERE/out && mkdir -p $HERE/out
javac -nowarn -d $HERE/out -cp $CP $HERE/src/probe794/ProbeApp.java
cd $HERE
perl -e 'alarm shift; exec @ARGV' 60 java -cp $HERE/out:$CP probe794.ProbeApp $MODE > $HERE/$MODE.log 2>&1
CODE=$?
grep -E '^PROBE (after|closing|closed|run|3s|drain|main)' $HERE/$MODE.log
echo "PROBE-ID count=$(grep -c '^PROBE-ID' $HERE/$MODE.log) jdbc-broken=$(grep -c 'connection does not exist' $HERE/$MODE.log) retry-warnings=$(grep -c 'retrying after' $HERE/$MODE.log) exit=$CODE"
