# Builds a Solr image with the index of one or more cores baked in.
#
# Expected build context (see docs/cloud-build.md for how it is assembled):
#   target/solr-index-importer-<version>-full.jar   the importer, produced by `mvn package` or taken from a release
#   docker/solr.xml                                  generic solr.xml
# and the cores in one of two layouts:
#   build/conf/                      one core, named by CORE_NAME: its conf directory (schema.xml, solrconfig.xml, ...)
#   build/data/                      and the Avro files to import (searched recursively)
# or
#   build/cores/<core>/conf/         several cores: one directory per core, named after the core
#   build/cores/<core>/data/
#   build/cores/<core>/import.env    optional settings of that core: IMPORT_... lines that override the build args
#                                    below for that core (e.g. IMPORT_NESTED_FIELDS=sections,sections.chunks)
#
# Build args:
#   CORE_NAME     name of the core (required with the single-core layout, unused with build/cores/)
#   SOLR_VERSION  tag of the official solr image (default 10.1.0)
#   ON_INVALID    fail (default) or skip: what to do with records that violate the schema
#   THREADS       indexer threads (default: the processors available to the build container)
#   DEDUP         true (default) or false: false adds documents without replacing earlier ones with the same
#                 uniqueKey; faster, for input known to have unique keys
#   UPDATE_CHAIN  update processor chain of solrconfig.xml to import through (default: the core's default chain)
#   NESTED_FIELDS comma separated arrays of records to import as child documents, e.g. sections,sections.chunks
#                 (default: none, nested records are flattened)
#   BUFFER_MB     bound, in MiB of input, of the records read ahead of the indexer threads (default: 1/16 of the heap)
#   IMPORT_JAVA_OPTS  JVM options of the import step (default: 70% of the container memory as heap, parallel GC)
#   IMPORTER_JAR  the importer jar in the build context (default: the one under target/; the build fails when
#                 several versions are there, name one of them then)
ARG SOLR_VERSION=10.1.0

# ---- stage 1: build the index ------------------------------------------------
FROM solr:${SOLR_VERSION} AS importer
ARG CORE_NAME=
ARG ON_INVALID=fail
ARG THREADS=
ARG DEDUP=true
ARG UPDATE_CHAIN=
ARG NESTED_FIELDS=
ARG BUFFER_MB=
ARG IMPORT_JAVA_OPTS="-XX:MaxRAMPercentage=70 -XX:+UseParallelGC"
ARG IMPORTER_JAR=target/solr-index-importer-*-full.jar

# The index is built under /build, outside /var/solr. The base image declares /var/solr as a VOLUME and
# the classic builder discards files that a RUN step writes into a volume path.
USER root
RUN mkdir -p /build/solr /build/in /build/lib && chown -R solr:solr /build
USER solr

COPY --chown=solr:solr ${IMPORTER_JAR} /build/lib/
COPY --chown=solr:solr docker/solr.xml /build/solr/
COPY --chown=solr:solr docker/log4j2-import.xml /build/lib/
COPY --chown=solr:solr docker/build-index.sh /build/
COPY --chown=solr:solr build/ /build/in/

# docker/build-index.sh lays out the Solr home (conf and core.properties per core) and runs the importer once per core.
# solr-core is not bundled in the importer jar, so Solr's own jars are put on the classpath.
# Solr's jars come first so that Solr's classes always see the library versions they were built against
# (the importer jar bundles jackson and snappy, which Solr ships too). This mirrors how Solr loads plugin jars
# from its lib directory (parent-first).
# The wildcards cover both the webapp layout and the flat server/lib layout; missing directories are ignored.
RUN CORE_NAME=${CORE_NAME} IMPORT_ON_INVALID=${ON_INVALID} IMPORT_THREADS=${THREADS} IMPORT_DEDUP=${DEDUP} \
    IMPORT_UPDATE_CHAIN=${UPDATE_CHAIN} IMPORT_NESTED_FIELDS=${NESTED_FIELDS} IMPORT_BUFFER_MB=${BUFFER_MB} \
    IMPORT_JAVA_OPTS="${IMPORT_JAVA_OPTS}" bash /build/build-index.sh

# ---- stage 2: runtime image --------------------------------------------------
# Only the Solr home (solr.xml, the conf and the index of every core) is carried over; the Avro files and the
# importer jar stay behind. COPY into a volume path is preserved, unlike RUN.
FROM solr:${SOLR_VERSION}
COPY --from=importer --chown=solr:solr /build/solr /var/solr/data
ENV SOLR_PORT=8983
# Solr 10 starts in SolrCloud mode by default and refuses to start without ZooKeeper.
# The baked index is served by a single user-managed (standalone) node.
CMD ["solr-foreground", "--user-managed"]
