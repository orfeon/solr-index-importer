# CLAUDE.md

Guidance for working on this repository. Read this before making changes.

## What this project is

`solr-index-importer` (Maven artifact; the directory may still be named `solr-plugins`) builds a Solr search
index directly from Avro files. It loads the core in-process and sends the documents through the core's update
processor chain (no HTTP), so the core's own update handler and `IndexWriter` write the index. The main use is to
build the index while building a Docker image and run that image as a read-only search node (Cloud Run).

### Contract (do not widen it)

- Input: Avro files at a local path (file or directory) or `gs://bucket/prefix`.
- Output: the index directory of one core. One CLI run builds one core; several cores in one image are a matter
  of packaging (`docker/build-index.sh` runs the CLI once per core). Do not teach the CLI about several cores.
- Out of scope: connecting to BigQuery, relational databases or any other data source; extraction; incremental
  loading. Those belong to upstream pipelines (BigQuery `EXPORT DATA`, Dataflow). Do not propose connectors.
- New input formats (e.g. Parquet) go into `source/` behind `RecordReaders`. Add Parquet only when actually
  needed, because `parquet-avro` drags in Hadoop.

## Layout

Everything lives under `net.orfeon.solr.importer`. There is deliberately no `util` package.

| Package | Contents |
| --- | --- |
| `cli` | `Command` (dispatcher, jar main class), `AvroImport` (`importAvro <core> <source>`), `GenerateSchema` (`generateSchema <source> [core]`) |
| `handler` | `AvroImportHandler`, RequestHandler variant; `path`, `onInvalid`, `threads`, `dedup`, `update.chain`, `nestedFields`, `bufferMB` request params |
| `source` | `Sources` (list files / open streams for local and `gs://`), `RecordReader` (records plus the input bytes read so far), `AvroRecordReader`, `RecordReaders` (picks a reader by extension) |
| `index` | `IndexImporter` (the import loop shared by CLI and handler, invalid-record policy, byte budget of pending records; writes through the update chain) |
| `convert` | `AvroToSolrDocumentConverter` (flattening, opt-in child documents), `AvroSchemas` (`unnestUnion`, `isNullable`) |
| `schema` | `SchemaGenerator` (starting-point `schema.xml` from an Avro schema), `XmlDocuments` |
| `storage` | `GcsStorage` (Cloud Storage JSON API over JDK `HttpClient`), `GoogleCredentials` (ADC-style credential resolution) |

Other files:

- `Dockerfile`: two-stage build. Stage 1 copies `build/` to `/build/in` and runs `docker/build-index.sh` inside
  the official `solr` image; stage 2 copies only the Solr home into `/var/solr/data`.
- `docker/build-index.sh`: lays out the Solr home and runs `importAvro` once per core. Two layouts of `build/`:
  `conf/` + `data/` (one core, `CORE_NAME`) or `cores/<core>/{conf,data,import.env}` (several cores; `import.env`
  holds `IMPORT_...=value` lines that override the build args for that core, unknown names fail the build). Both
  layouts at once fail the build. While a core is imported it is the only one with a `core.properties`, so the
  cores built before it are not loaded; the files are written for all cores at the end. `.gitattributes` keeps
  the script at LF line endings (it runs in a Linux container, also when checked out on Windows).
- `.github/workflows/release.yml`: on a tag `v<pom version>` builds, tests and publishes the full jar as a GitHub
  release. `cloudbuild.yaml` uses such a jar instead of running Maven when `_IMPORTER_JAR` (https:// or gs://)
  is set. The Dockerfile copies `target/solr-index-importer-*-full.jar`, so it does not name a version;
  `build-index.sh` fails the build unless exactly one importer jar was copied (with two versions on the
  classpath it is left to chance which one runs; `--build-arg IMPORTER_JAR=...` names one).
- `docker/solr.xml`: generic solr.xml baked into the image. It uses Solr 10's property names
  (`solr.security.allow.urls`, `solr.security.allow.paths`); Solr 9's `solr.allowUrls` is not read. Hybrid search
  (`CombinedQuerySearchHandler`, RRF) issues a `shards` request to the node itself even in user-managed mode, so it
  answers 403 unless the node's own URL is allowed, e.g. env `SOLR_SECURITY_ALLOW_URLS=http://localhost:8983/solr/`
  (verified with the `solr:10.1.0` image, `-e SOLR_SECURITY_ALLOW_URLS=...` and `shards=localhost:8983/solr/<core>`).
  `docker/log4j2-import.xml`: log4j2 configuration of the
  import step (importer at INFO, Solr at WARN, to stderr). Without it the importer's logs are dropped, because
  Solr's jars bring log4j2 but no configuration is on the classpath.
- `cloudbuild.yaml` + `docs/cloud-build.md`: fetch conf and Avro from GCS, build the jar, build and push the image.
- `example/`: a fictitious, self-contained sample. `conf/` is the `books` core configuration,
  `data/books.avro` holds 1,000 generated records of made-up books. `nested/` is the `manuals` core with child
  documents: `nested/conf/`, `nested/data/manuals.avro` (100 made-up manuals, 1,474 sections and chunks,
  8-dimensional random vectors as `array<double>`) and `nested/import.env`. `SampleData.java` regenerates both
  files (the records are deterministic; the bytes are not, because Avro writes a random sync marker, so do not
  regenerate a committed file without need). Nothing in `example/` refers to real data, companies or projects;
  keep it that way.
- `build/`: staging directory for Docker builds (ignored).

## Mapping rules (behaviour that tests pin down)

- Nested records are flattened into the parent document with `parent.child` field names; arrays become
  multi-valued fields (an array of records yields one multi-valued field per leaf). This is the default and
  must stay so: without nested fields the converter produces no Solr child documents.
- Child documents are opt-in: `IMPORT_NESTED_FIELDS` (CLI env), `nestedFields` (handler), `NESTED_FIELDS`
  (Docker), `_NESTED_FIELDS` (Cloud Build), per core `import.env`. The value lists arrays of records by their
  dotted Avro path from the top-level record (`sections,sections.chunks`); each level is named on its own.
  Rules that tests pin down (`AvroToSolrDocumentConverterTest`, `NestedImportTest`):
  - Each record of a named array is one child `SolrInputDocument` under the Avro field name; Solr's
    `NestedUpdateProcessorFactory` (always run before `RunUpdateProcessor`) fills `_root_` and `_nest_path_`.
    Field names start over inside a child (`text`, not `sections.chunks.text`) and the schema-field filter is
    applied to that name. Null and empty arrays attach nothing.
  - Children are always attached as one list, also a single child. With a lone document value Solr writes
    `_nest_path_` without a number (`/sections#`) and `[child]` returns a document instead of a list.
  - A named array inside a flattened array of records is attached to the enclosing document under its dotted
    name (`sections.chunks`, with `sections` not named).
  - The import fails before reading anything when the schema lacks `_root_` (`isUsableForChildDocs`) or
    `_nest_path_`: Solr would reject every record one by one, which under `skip` is an import of nothing that
    "succeeds". It fails when a file is opened if a name is not an array of records in that file's Avro schema
    (a misspelled name would otherwise be flattened without notice).
  - A record is one block: `overwrite` replaces by `_root_` (the old root with all its children), `skip` skips
    the whole record and counts it once, and Solr's error names the child (`[doc=<child id>]`).
  - A child without a `uniqueKey` value gets `<parent id>/<field>#<n>` from Solr.
  - Counts: `importFiles` returns records (root documents), `getChildDocuments()` the rest; the log says
    `N root documents and M child documents` and rates count every document. Invalid records are logged
    abbreviated to 2,000 characters (a record with children can be megabytes).
  - Not supported: single nested records as children, and multi-valued `DenseVectorField`s
    (`array<array<float>>` is flattened into one list and fails the dimension check).
- Facts about querying such an index, verified on Solr 10.1.0 (they belong to the consumer, but tests and docs
  rely on them): block join and `{!knn ... childrenOf=$roots parents.preFilter=...}` work on grandchildren with
  `$roots` = `*:* -_nest_path_:*`; `fl=id,[child]` returns no children, the nested field names must be in `fl`
  (or `*`), and `[child]` returns 10 children unless `limit` is given. A kNN test must not make an isolated
  outlier vector the expected hit: after the forced merge the search runs on the HNSW graph and did not find
  one in a throwaway check (random directions in a few dimensions are found before and after the merge).
- Vectors may be `array<float>` or `array<double>` (BigQuery has only FLOAT64): the values reach
  `DenseVectorField` / `ScalarQuantizedDenseVectorField` as boxed numbers and both accept them (pinned by
  `NestedImportTest`).
- Only fields declared explicitly in the core's schema are imported (dynamic fields are not matched). The
  filter applies to leaf fields; nested records are always descended into.
- Null values are omitted, never defaulted to `""` or `0`.
- Logical `date`, `timestamp-millis`, `timestamp-micros` become `java.util.Date` (UTC); `time-*` become ISO
  local time strings; `decimal` on `bytes`/`fixed` (BigQuery NUMERIC/BIGNUMERIC) becomes `BigDecimal`
  (`generateSchema` maps it to `double`).
- Every document goes through the core's update processor chain as an `AddUpdateCommand`: the default chain, or
  the one named by `IMPORT_UPDATE_CHAIN` (CLI env), `update.chain` (handler), `UPDATE_CHAIN` (Docker),
  `_UPDATE_CHAIN` (Cloud Build). Processors configured there apply to imported documents; an unknown chain fails
  before any file is read. Each indexer thread has its own processor instance (they are not thread safe).
- The schema's `uniqueKey` is honoured (`AddUpdateCommand.overwrite`, i.e. the update handler's
  `updateDocument` on the key), so a repeated key replaces the earlier document instead of producing duplicates.
- Under the `skip` policy the whole `processAdd` call is guarded, because the schema is applied and Lucene rejects
  some documents (e.g. a single term longer than 32766 bytes) only inside the update handler. A failure of the
  index itself fails the import under either policy; it is recognised by the cause chain (`AlreadyClosedException`:
  a tragically closed `IndexWriter`; `IOException`: e.g. a failed tlog write), not by the error code. A 5xx alone
  says nothing: `DenseVectorField` reports a wrong vector dimension, a fault of the record, as `SERVER_ERROR`, and
  `DocumentBuilder` keeps that code (pinned by `IndexImporterTest`).
- `IMPORT_DEDUP=false` (handler `dedup=false`, Docker `DEDUP`, Cloud Build `_DEDUP`) sets `overwrite=false`, so the
  update handler uses `addDocuments` instead of `updateDocument`; for input with unique keys the result is the same
  and the import is faster.
- The CLI replaces the whole index (delete `*:*` first), sets `IGNORE_AUTOCOMMIT` on every add and on the delete so
  that the core's `autoCommit` does not commit mid-import, and logs a warning when the core has an `<updateLog>`
  (every document would also go to the tlog, which then ends up in the image). When the import fails it sends a
  rollback through the chain: Lucene's `IndexWriter` commits on close (Solr does not turn `commitOnClose` off), so
  shutting the container down would otherwise commit the delete and the documents added so far over the committed
  index (pinned by `AvroImportTest`). The handler adds to the existing documents, lets `autoCommit` work as for
  any update request and commits with `openSearcher=true`, so the documents are searchable when the request
  returns. It never rolls back: the core's writer also holds the uncommitted changes of other update requests.
  A handler import is therefore not atomic: Solr's commits are core-wide, so an `autoCommit`, another client's
  commit or another handler import's commit publishes a running import's documents, and those of a failed one.
  Serialising handler imports per core would not change that, so they are not serialised. Atomic replacement is the
  CLI's job (bake the index into an image), or build into a separate core and swap it in.
- A record that violates the schema fails the import by default. `IMPORT_ON_INVALID=skip` (CLI env),
  `onInvalid=skip` (handler), `--build-arg ON_INVALID=skip` (Docker), `_ON_INVALID=skip` (Cloud Build) skips
  and counts such records instead.

## Performance (how the import loop is built)

- `IndexImporter` is a pipeline: reader threads (one per file, at most `threads`) decode Avro into batches of 256
  records, `threads` indexer threads convert them and add them through their own processor of the update chain
  to the core's `IndexWriter`. `threads` comes from
  `IMPORT_THREADS` / handler `threads` / Docker `THREADS` / Cloud Build `_THREADS`, default
  `availableProcessors()`. `threads=1` runs the old sequential loop (deterministic order).
- Pending records (queued or being indexed) are bounded twice: by count (the queue holds `threads * 4` batches)
  and by input bytes, `IMPORT_BUFFER_MB` / handler `bufferMB` / Docker `BUFFER_MB` / Cloud Build `_BUFFER_MB`,
  default 1/16 of the maximum heap (at least 16 MiB). The bytes are those read from the file
  (`RecordReader.getBytesRead()`, a counting stream under the Avro decoder), so the bound costs nothing per
  record, but it is in file bytes: on the heap the records take a multiple (compression, and Avro 1.12.2's
  `GenericDatumReader` yields `GenericData.Array` with one boxed `Double`/`Float` per element, about 20 bytes
  for an 8-byte double). Hence the conservative default. A batch is closed at 256 records or at
  `buffer / (threads * 4)` bytes. A batch is admitted while less than the budget is pending, whatever its size
  (the bound is overshot by at most one batch); requiring it to fit would starve a record larger than the budget.
  For flat records the count bound is reached first and nothing changes; the byte bound exists for records with
  thousands of child documents, where 256 records can be gigabytes.
- Failures are recorded in an `AtomicReference` and every thread polls it; nothing blocks forever on the queue.
- `AvroImport` sets `NoMergePolicy` on the core's `IndexWriter` (a live setting) while importing, restores the
  configured policy and then commits with `optimize`, `maxOptimizeSegments=1`, `openSearcher=false` (the update
  handler runs `forceMerge(1)` and commits once). Intermediate merges would only rewrite what the final merge
  rewrites again.
- `example/conf/solrconfig.xml` sets `ramBufferSizeMB` 512; the Dockerfile runs the importer with
  `-XX:MaxRAMPercentage=70 -XX:+UseParallelGC` (`IMPORT_JAVA_OPTS`).
- Measured 2026-09-12 (500,000 sample records, 16 cores): 1 thread 25k docs/s, 16 threads 114k docs/s, plus a
  single-threaded final merge of 1.6 s / 5.3 s. `IMPORT_DEDUP=false`: 142k docs/s, merge 3.6 s. Raising the
  `ConcurrentMergeScheduler` thread counts did not shorten the final merge, so it is not configured.
- `example/SampleData.java <file> <count>` generates a larger data set for measurements
  (`build/data/books.avro 500000` was used above; `build/` is ignored).
  `example/SampleData.java manuals <file> <count> <dimension> <chunkChars> <children>` generates nested records
  with vectors; manual number 1000, 3500, ... has 50 times the average number of children.
- Measured 2026-12-11 with child documents and vectors: `manuals <file> 5000 512 900 60` (5,000 roots, 321,206
  child documents of which about 285k are chunks with a 512-dimensional `array<double>` vector and 900
  characters of text, two roots with about 3,150 children; 1.47 GB snappy Avro), `example/nested/conf` with
  `vectorDimension="512"` (plain `DenseVectorField`, default HNSW parameters, `ramBufferSizeMB` 512), in a
  `solr:10.1.0` container started with `--cpus=8 --memory=8g` (Docker Desktop on Windows; data and index on the
  container's file system), the Dockerfile's JVM options (maximum heap 5.6 GB, hence a default buffer of 319 MiB),
  8 threads, dedup=true:

  | run | indexing | merge + commit | heap | result |
  | --- | --- | --- | --- | --- |
  | default settings, nothing else running | 61.7 s (5,289 docs/s) | 400.7 s | 4.8 GB used at most before a GC | 956 MB index |
  | default settings, other measurements running on the host | 68.1 s (4,792 docs/s) | 484.5 s | 1.8 GB live after each of the two full GCs while indexing, 5.0 GB used at most; the merge hardly allocates | same |
  | `IMPORT_BUFFER_MB=1000000` (byte bound off = the loop before 2026-12-11) | - | - | 147 full GCs | `OutOfMemoryError` in the reader after 129 s, rolled back |

  docs/s counts child documents. The count bound alone (8 threads: 32 queued batches of 256 records = 8,192
  records) holds all 5,000 records, about 3.7 GB of boxed vectors plus text, next to Lucene's 512 MB buffer.
  The final merge dominates: `forceMerge(1)` rebuilds the HNSW graph on one thread, and Solr 10.1.0's
  `DenseVectorField` has no setting for concurrent graph merging (its options are `hnswMaxConnections` /
  `hnswBeamWidth` and the cuVS ones). Not measured: quantized field types, other HNSW parameters, Cloud Build's
  `E2_HIGHCPU_8` itself, and whether an index of several segments would be acceptable instead of the final merge.
- The byte bound does not slow flat imports: against the commit before it (`69717df`), same setup as the
  2026-11-04 measurements (500,000 flat records, local Windows JVM, 16 cores, medians of 5 interleaved runs, the
  container measurement above running at the same time): dedup=true 125k vs 132k docs/s, whole process 13.0 vs
  12.9 s; dedup=false 145k vs 148k docs/s, 11.0 vs 10.7 s. The differences are within the run-to-run spread.
- Measured 2026-11-04 before switching the write path from a separate `IndexWriter` (opened next to the core's,
  with `lockType none`) to the core's update processor chain (Solr 10.1.0, same 500,000 records, `example/conf`
  without `updateLog`/`autoCommit`, local Windows JVM with the Dockerfile's JVM options, 16 cores; medians of 5
  interleaved runs; a throwaway prototype). The prototype created one `UpdateRequestProcessor` per indexer thread from the default chain, sent each record as
  an `AddUpdateCommand` (`overwrite` = dedup), set `NoMergePolicy` on the core's own writer and finished with a
  `CommitUpdateCommand` (`optimize`, `maxOptimizeSegments=1`, `openSearcher=false`).

  | dedup | path | indexing | merge + commit | whole process |
  | --- | --- | --- | --- | --- |
  | true | direct `IndexWriter` | 142k docs/s | 4.9 s | 11.8 s |
  | true | update chain | 127k docs/s (−11%) | 4.8 s | 12.2 s (+3%) |
  | false | direct `IndexWriter` | 156k docs/s | 3.8 s | 10.1 s |
  | false | update chain | 144k docs/s (−8%) | 3.4 s | 10.3 s (+2%) |

  With 1 thread the gap is −2% (28.5k vs 27.9k docs/s), so the per-document cost of the chain is small; the larger
  gap at 16 threads is probably contention in `DefaultSolrCoreState.getIndexWriter` (read lock plus a
  `synchronized` block on every add), not profiled. Both paths produced 500,000 documents in one segment. Not
  measured: Docker / Cloud Build, and configurations with `updateLog` or `autoCommit`, which would slow the chain path
  further. The absolute rates are higher than the 2026-09-12 numbers above (different environment); compare only
  within one measurement.
- The switch was then made (2026-11-04). The final implementation against the old direct path, same setup, medians
  of 5 interleaved runs (the machine was slower that day than for the table above): dedup=true 120k vs 131k docs/s
  (−8%), merge + commit 6.2 vs 6.5 s, whole process 14.0 vs 13.8 s; dedup=false 135k vs 146k docs/s (−7%),
  4.4 vs 4.4 s, 11.6 vs 11.5 s. Accepted in exchange for dropping `lockType none`, the index parking on shutdown and
  the handler's private writer.

## Build and test

```shell
mvn package                  # compiles, runs the tests, produces target/solr-index-importer-0.1-full.jar
mvn -q -B clean package      # what CI-like checks should run
```

Tests are JUnit 4 (`src/test/java`), 64 as of 2026-12-11. `GcsStorageTest` uses the JDK `HttpServer` as a
fake token endpoint / storage API; no network access is needed. Keep it that way.
`IndexImporterTest`, `NestedImportTest` and `AvroImportTest` load real cores in-process (`provided` Solr jars are
on the test classpath): the `items` core in `src/test/resources/solr-home` (a 2-dimensional `vector` field, extra
`with-origin` and `server-error` update chains, an `autoCommit` that never fires within a test run, the import
handler at `/import/avro`), the `nested` core next to it (`_root_`, `_nest_path_`, 4-dimensional `vector` and
scalar quantized `vector_sq`; queried through `EmbeddedSolrServer` with block join, `[child]` and nested kNN),
and the `example/conf` `books` and `example/nested/conf` `manuals` cores with their sample data. All use Solr's
default `native` lock; keep it that way so that a regression to a second writer shows up.
The `items` schema has no `_root_` on purpose: it pins the flat behaviour and the up-front rejection of nested
fields. Tests of child documents go to the `nested` core.

Running the CLI outside the Solr image needs Solr's jars and `slf4j-api` on the classpath; `generateSchema`
only needs `slf4j-api` (Avro requires it):

```shell
java -cp "target/solr-index-importer-0.1-full.jar;%USERPROFILE%\.m2\repository\org\slf4j\slf4j-api\2.0.20\slf4j-api-2.0.20.jar" \
  net.orfeon.solr.importer.cli.Command generateSchema example/data/books.avro books
```

End-to-end check with Docker (verified to work):

```shell
mkdir -p build/conf build/data && cp -r example/conf/* build/conf/ && cp example/data/*.avro build/data/
mvn -q -DskipTests package
docker build --build-arg CORE_NAME=books -t solr-books .
docker run --rm -p 8983:8983 solr-books
curl "http://localhost:8983/solr/books/select?q=*:*&rows=0"     # expect numFound 1000 with the sample data
```

The same with two cores (verified 2026-12-11 with `solr:10.1.0`: `books` 1000, `manuals` 1574 = 100 roots + 1474
children, block join and nested kNN on `manuals`; a cross-core `{!join fromIndex=...}` was verified with two
cores holding the books data, since the two samples share no key). `build/` must not hold `conf/` or `data/`
next to `cores/`, so use an empty `build/` or another build context:

```shell
mkdir -p build/cores/books/data build/cores/manuals/data
cp -r example/conf build/cores/books/conf && cp example/data/books.avro build/cores/books/data/
cp -r example/nested/conf build/cores/manuals/conf && cp example/nested/data/manuals.avro build/cores/manuals/data/
cp example/nested/import.env build/cores/manuals/
docker build -t solr-library . && docker run --rm -p 8983:8983 solr-library
curl "http://localhost:8983/solr/manuals/select?q=*:*&rows=0"   # expect numFound 1574
```

To regenerate the sample data after changing `example/SampleData.java` (`manuals` as the first argument writes
`example/nested/data/manuals.avro`; `AvroImportTest` pins its 100 records and 1,474 child documents):

```shell
java -cp "target/solr-index-importer-0.1-full.jar;%USERPROFILE%\.m2\repository\org\slf4j\slf4j-api\2.0.20\slf4j-api-2.0.20.jar" example/SampleData.java
java -cp "target/solr-index-importer-0.1-full.jar;%USERPROFILE%\.m2\repository\org\slf4j\slf4j-api\2.0.20\slf4j-api-2.0.20.jar" example/SampleData.java manuals
```

## Dependency rules (learned the hard way)

- `solr-core` is `provided`. Its published POM for 10.0.0 was not resolvable by Maven (jackson deps without
  versions); 10.1.0's is. `solr-solrj`, `lucene-core` (10.4.0) and `slf4j-api` (2.0.20) stay declared
  explicitly as `provided` (we compile against them directly), with versions taken from the solr-core POM. When
  bumping Solr, take these versions from the new solr-core POM. Do not add other Solr transitives casually.
- Bundled libraries that Solr also ships (jackson 2.22.3, snappy-java 1.1.10.8, commons-compress 1.28.0 for
  Solr 10.1.0) are pinned to Solr's versions: Solr's copies come first on the classpath anyway.
- No Google client libraries. `google-cloud-storage` was removed because its stack (gax, grpc, opentelemetry,
  guava) collided with Solr's own copies inside the Solr image and made the jar 54MB. GCS access is hand-written
  over the JSON API; jackson (2.22.3, same as Solr) is the only JSON library. Do not reintroduce
  `com.google.cloud:*` or `com.google.api-client:*`.
- Bundled at runtime: avro, snappy-java (BigQuery/Dataflow write snappy Avro), commons-compress, jackson.
  Everything else must be `provided` or avoided. Check `unzip -l target/*-full.jar` after adding a dependency.
- The shade plugin uses `ManifestResourceTransformer` (main class) and `ServicesResourceTransformer`; assembly
  plugin options do not apply to shade.

## Solr 10 / Docker facts

- Solr 10 starts in SolrCloud mode by default and refuses to start without ZooKeeper. The image's `CMD` is
  `solr-foreground --user-managed`; keep it.
- In `solr:10.0.0` and `solr:10.1.0` the jars are in `/opt/solr/server/solr-webapp/webapp/WEB-INF/lib` (Solr, Lucene),
  `/opt/solr/server/lib`, `/opt/solr/server/lib/ext` (logging). The Dockerfile puts Solr's jars before the
  importer jar on the classpath (parent-first, like Solr's own plugin loading). Keep that order.
- `/var/solr` is a `VOLUME` in the base image; the index is built under `/build/solr` and `COPY`ed into
  `/var/solr/data`, because the classic builder discards `RUN` writes into a volume path.
- The importer writes only through the core's own update handler, so any `lockType` works (`example/conf` uses
  Solr's default `native`, verified with the `solr:10.1.0` image). Until 2026-11-04 it opened a second
  `IndexWriter` next to the core's, which needed `<lockType>none</lockType>`, parked the index directory during
  `CoreContainer.shutdown()` because the core's update handler could otherwise write over it, and gave the
  handler a private writer that was never closed and whose commits were not coordinated with the core's writer
  and searcher. Do not reintroduce a second writer.
- The sample data is clean (every record satisfies `example/conf/schema.xml`), so the end-to-end check runs
  with the default `ON_INVALID=fail`. About a tenth of the records have a null `description`, which exercises
  the null-omission rule.

## Conventions

- All documentation, comments and log messages are in English.
- No `util` grab-bag classes; put code in the package that names its role.
- Tests accompany behaviour changes in `convert`, `schema`, `source` and `storage`.
- Do not commit unless asked. The user runs git themselves.
- When something cannot be verified locally (Cloud Build execution, metadata-server credentials on GCP), say so
  explicitly in the final report instead of implying it works.

## Not verified yet

- Running `cloudbuild.yaml` on Cloud Build (the fetch step with `gcloud storage cp`, the Maven step), including
  what was added on 2026-12-11: the `_CORES_URI` layout (that `gcloud storage cp --recursive "<prefix>/*"
  build/cores/` yields `build/cores/<core>/...`), and `_IMPORTER_JAR` (`curl` in the `cloud-sdk:slim` image, the
  skipped Maven step). The Docker side of both was verified locally.
- `.github/workflows/release.yml` has never run (no tag has been pushed since it was added).
- `generateSchema` knows nothing about nested fields: it prints the flattened `parent.child` fields. A schema for
  child documents is written by hand (see `example/nested/conf/schema.xml`).
- `GoogleCredentials` against a real metadata server; the file-based flows were verified against a real bucket
  with `gcloud` user credentials.
- Hybrid search (a `shards` request from the node to itself) on Cloud Run; it was verified with the Docker image
  locally only.
