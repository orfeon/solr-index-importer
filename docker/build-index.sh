#!/bin/bash
# Builds the index of every core of the build context under /build/solr. Run by the Dockerfile (stage 1).
#
# Two layouts of the build context are understood:
#   /build/in/conf/ and /build/in/data/     one core, named by CORE_NAME
#   /build/in/cores/<core>/conf/            several cores: one directory per core, its name is the core's name
#   /build/in/cores/<core>/data/
#   /build/in/cores/<core>/import.env       optional settings of that core (IMPORT_... lines, see below)
#
# The importer is run once per core. Its settings come from the environment (IMPORT_ON_INVALID, IMPORT_THREADS,
# IMPORT_DEDUP, IMPORT_UPDATE_CHAIN, IMPORT_NESTED_FIELDS, IMPORT_BUFFER_MB; the Dockerfile sets them from its
# build args) and, for a core that has one, from its import.env, whose lines override the environment for that
# core only:
#   # a comment
#   IMPORT_NESTED_FIELDS=sections,sections.chunks
set -euo pipefail

IN=/build/in
SOLR_HOME=/build/solr
# Solr's jars come before the importer jar; see the Dockerfile.
CLASSPATH="/opt/solr/server/solr-webapp/webapp/WEB-INF/lib/*:/opt/solr/server/lib/*:/opt/solr/server/lib/ext/*:/build/lib/*"
SETTINGS="IMPORT_ON_INVALID IMPORT_THREADS IMPORT_DEDUP IMPORT_UPDATE_CHAIN IMPORT_NESTED_FIELDS IMPORT_BUFFER_MB"

fail() {
  echo "build-index: $*" >&2
  exit 1
}

# The Dockerfile copies the importer jar by a pattern (target/solr-index-importer-*-full.jar), which also matches
# an older version left under target/. With two versions on the classpath it is left to chance which one runs.
jars=()
for jar in /build/lib/*.jar; do
  if [ -f "$jar" ]; then
    jars+=("${jar##*/}")
  fi
done
if [ ${#jars[@]} -ne 1 ]; then
  fail "expected one importer jar in the build context, found ${#jars[@]}: ${jars[*]:-none}; remove the others or name one with --build-arg IMPORTER_JAR=..."
fi

# import_core <core> <conf dir> <data dir> [import.env]
import_core() {
  local core=$1 conf=$2 data=$3 env_file=${4:-}
  [ -d "$conf" ] || fail "core $core: no conf directory in the build context (${conf#"$IN"/})"
  [ -d "$data" ] || fail "core $core: no data directory in the build context (${data#"$IN"/})"
  mkdir -p "$SOLR_HOME/$core"
  cp -r "$conf" "$SOLR_HOME/$core/conf"
  # Only the core being imported has a core.properties, so the importer does not load the cores built before it.
  echo "name=$core" > "$SOLR_HOME/$core/core.properties"
  (
    if [ -n "$env_file" ] && [ -f "$env_file" ]; then
      while IFS= read -r line || [ -n "$line" ]; do
        line=${line%$'\r'}
        case "$line" in
          '' | '#'*) continue ;;
          *=*) ;;
          *) fail "core $core: import.env: not a NAME=value line: $line" ;;
        esac
        name=${line%%=*}
        case " $SETTINGS " in
          *" $name "*) export "$name=${line#*=}" ;;
          *) fail "core $core: import.env: unknown setting $name (known: $SETTINGS)" ;;
        esac
      done < "$env_file"
    fi
    echo "build-index: importing core $core"
    # IMPORT_JAVA_OPTS holds several options, so it is split on purpose.
    # shellcheck disable=SC2086
    SOLR_HOME=$SOLR_HOME java ${IMPORT_JAVA_OPTS:-} -Dlog4j.configurationFile=/build/lib/log4j2-import.xml -cp "$CLASSPATH" \
      net.orfeon.solr.importer.cli.Command importAvro "$core" "$data"
  )
  rm "$SOLR_HOME/$core/core.properties"
}

cores=()
if [ -d "$IN/cores" ]; then
  if [ -e "$IN/conf" ] || [ -e "$IN/data" ]; then
    fail "the build context has both build/cores/ and build/conf/ or build/data/; keep one layout"
  fi
  for dir in "$IN"/cores/*/; do
    [ -d "$dir" ] || continue
    core=$(basename "$dir")
    import_core "$core" "${dir}conf" "${dir}data" "${dir}import.env"
    cores+=("$core")
  done
  [ ${#cores[@]} -gt 0 ] || fail "build/cores/ holds no core directory"
else
  [ -n "${CORE_NAME:-}" ] || fail "the build arg CORE_NAME is required with the single-core layout (build/conf/, build/data/)"
  import_core "$CORE_NAME" "$IN/conf" "$IN/data"
  cores+=("$CORE_NAME")
fi

for core in "${cores[@]}"; do
  echo "name=$core" > "$SOLR_HOME/$core/core.properties"
done
echo "build-index: built ${#cores[@]} core(s): ${cores[*]}"
