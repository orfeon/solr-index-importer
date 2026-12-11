# solr-index-importer

Builds a Solr search index directly from Avro files.
It runs inside the Solr installation and sends the documents through the core's update processor chain in-process,
without HTTP, so the core's own update handler and `IndexWriter` write the index.
The intended use is to build the index while building a Docker image, then run the image as a read-only search node (for example on Cloud Run).

## Contract

- Input: Avro files. A local file, a local directory, or `gs://bucket/prefix`.
- Output: the index directory of the specified core. One run builds one core; an image with several cores is
  built by running it once per core (the `Dockerfile` does that).
- Out of scope: connecting to data sources such as BigQuery or relational databases, extraction, and incremental loading.

Converting data sources into Avro files is the job of an upstream pipeline (BigQuery `EXPORT DATA`, Dataflow, and so on).
This tool deliberately stops at the file boundary so that the same Avro files always produce the same index.

## Layout

All code lives under `net.orfeon.solr.importer`.

| Package | Role |
| --- | --- |
| `cli` | `Command` dispatches to `AvroImport` (`importAvro`) and `GenerateSchema` (`generateSchema`) |
| `handler` | `AvroImportHandler`, the RequestHandler variant. Imports the files named by the `path` parameter |
| `source` | Input abstraction. `Sources` lists files and opens streams for local paths and GCS; `RecordReaders` picks a `RecordReader` by file extension. New formats such as Parquet are added here |
| `index` | `IndexImporter`, the import loop shared by CLI and handler: converts records and sends them through the core's update processor chain |
| `convert` | `AvroToSolrDocumentConverter`: Avro record to `SolrInputDocument` |
| `schema` | `SchemaGenerator`: a starting-point `schema.xml` derived from an Avro schema |
| `storage` | `GcsStorage`, a minimal Cloud Storage client over the JSON API with the JDK HTTP client; `GoogleCredentials` resolves credentials like Application Default Credentials |

## Mapping rules

- Field names are the Avro field names. Nested records are flattened into the document with fields named `parent.child`. Arrays become multi-valued fields (an array of records yields one multi-valued field per leaf).
- An array of records that is named in `IMPORT_NESTED_FIELDS` is not flattened: its records become Solr child documents. See [Child documents](#child-documents).
- Only fields declared explicitly in the core's schema are imported. Dynamic fields are not matched.
- Null values are omitted. A document without a value for a field has no such field in the index.
- Avro logical `date`, `timestamp-millis` and `timestamp-micros` become Solr dates (UTC). `time-millis` and `time-micros` become ISO local time strings. `decimal` (BigQuery NUMERIC/BIGNUMERIC) becomes a `BigDecimal`, which numeric and string field types accept.
- The schema's `uniqueKey` is honoured: a later record with the same key replaces the earlier one, as with Solr's update handler. With more than one indexer thread (the default) the order in which documents reach the index is not defined, so which of two duplicates survives is not defined either; use `IMPORT_THREADS=1` when that matters, or `IMPORT_DEDUP=false` to skip the replacement altogether when the input is known to have unique keys (faster).
- Vectors may be arrays of `float` or of `double` (BigQuery exports `ARRAY<FLOAT64>` as `double`); `DenseVectorField` and `ScalarQuantizedDenseVectorField` take both.
- A record that violates the schema (a missing `required` field, a value the field type cannot parse) stops the import by default. Set the environment variable `IMPORT_ON_INVALID=skip` for the CLI (or pass `onInvalid=skip` to the handler) to log and skip such records instead; the skipped count is reported at the end. Failures of the index itself (an `IndexWriter` closed after a disk failure, an I/O error writing the transaction log) stop the import under either setting; a record that a field type rejects is skipped even when Solr reports it with a 5xx code (as `DenseVectorField` does for a wrong vector dimension).
- Documents go through the core's update processor chain, the default one unless `IMPORT_UPDATE_CHAIN` (CLI) or `update.chain` (handler) names another. Processors configured in that chain (field mutation, defaults, ...) apply to the imported documents as they would to an update request.

## Child documents

By default a record becomes one flat document. To keep a hierarchy, for example a manual with sections that
have chunks of text with a vector each, name the arrays of records that should become
[child documents](https://solr.apache.org/guide/solr/latest/indexing-guide/indexing-nested-documents.html):

```shell
IMPORT_NESTED_FIELDS=sections,sections.chunks
```

- A name is the dotted chain of Avro field names from the top-level record. Each level is named on its own:
  with `sections` alone the sections are child documents and their `chunks` are flattened into them. Arrays that
  are not named, and single nested records, are flattened as before. A name that is not an array of records in
  the Avro schema of an input file fails the import before any record is read.
- Every record of a named array becomes one child document, attached under the Avro field name, so `_nest_path_`
  reads `/sections#0/chunks#3`. Field names start over inside a child document: the field `text` of a chunk is
  the Solr field `text`, not `sections.chunks.text`. Only fields declared in the schema are imported, at every
  level. A null or empty array attaches nothing.
- The schema must declare `_root_` (with the field type of the `uniqueKey`) and `_nest_path_`
  (`solr.NestPathField`); the import fails up front when it does not. `example/nested/conf/schema.xml` is a
  complete example.
- Child documents need a `uniqueKey` value that is unique in the whole index, like any document. Put one into
  the data (for example `<root id>/s3/c0`); a child without a value gets `<parent id>/<field>#<n>` from Solr.
- A record and its child documents are one block. It is added, replaced (same `uniqueKey` of the root, with
  `IMPORT_DEDUP=true`) and, when any of its documents violates the schema, rejected as a whole:
  `IMPORT_ON_INVALID=skip` skips the whole record and counts it once.
- The log reports both counts (`indexed 100 root documents and 1474 child documents`), rates count every
  document, and the CLI's return value and the handler's `documents` count records, i.e. root documents (the
  handler also returns `childDocuments`).

Queries against such an index (`$roots` selects the root documents):

```
roots=*:* -_nest_path_:*

q={!parent which=$roots}text:filter                       roots that have a matching chunk
q=id:M000001&fl=id,sections,chunks,[child limit=-1]       a root with its tree
q={!parent which=$roots score=max v=$knn}                 nearest chunks, one hit per root ...
knn={!knn f=embedding topK=10 childrenOf=$roots parents.preFilter=$only}[0.1, 0.2, ...]
only=product:"some product"                               ... among the roots that match a filter
```

The `[child]` transformer only returns children whose field name is in `fl` (`fl=id,[child]` returns none; name
them or use `*`), and at most 10 of them unless `limit` says otherwise. The vector queries were checked with two
levels of child documents on Solr 10.1.0 (`NestedImportTest`).

Not supported: a single nested record as a child document, and multi-valued vector fields
(`array<array<float>>`); give each vector its own child document instead.

## Build

```shell
mvn package
```

This produces `target/solr-index-importer-0.1-full.jar`. Only Avro, its snappy codec and jackson are bundled; `solr-core` is not (`provided` scope), and no Google client libraries are used, so the jar carries nothing that conflicts with the libraries Solr ships.

## Running the CLI

Put the jars of the Solr installation on the classpath (`/opt/solr` in the official Docker image).
The Solr home can be set with the `SOLR_HOME` environment variable (default `/var/solr/data/`). The core must already exist there with its `core.properties` and `conf/`.
The CLI replaces all documents of the core, merges the index into one segment and commits once at the end.
When the import fails, its uncommitted changes are rolled back, so the committed index stays as it was.
`autoCommit` settings are ignored during the import. A core with an `<updateLog>` works, but every document is
then also written to the transaction log (slower, and the tlog stays next to the index), so the configuration
used for building should not enable it; the CLI logs a warning when it does.

```shell
java -cp "/opt/solr/lib/solr-index-importer-0.1-full.jar:/opt/solr/server/lib/*:/opt/solr/server/solr-webapp/webapp/WEB-INF/lib/*" \
  net.orfeon.solr.importer.cli.Command importAvro <coreName> <source>
```

Examples of `source`:

- `/temp/data/` : imports every `.avro` file under the directory, recursively
- `/temp/data/files.avro` : a single file
- `gs://bucket/path/to/` : every `.avro` object under the prefix (authenticated with Application Default Credentials)

Environment variables of the CLI:

| Variable | Default | Meaning |
| --- | --- | --- |
| `SOLR_HOME` | `/var/solr/data/` | Solr home holding the core |
| `IMPORT_ON_INVALID` | `fail` | `skip` logs and counts records that violate the schema instead of failing |
| `IMPORT_THREADS` | available processors | indexer threads; `1` imports sequentially in file and record order |
| `IMPORT_DEDUP` | `true` | `false` adds documents without replacing earlier ones with the same `uniqueKey` |
| `IMPORT_UPDATE_CHAIN` | the core's default chain | name of the update processor chain to import through |
| `IMPORT_NESTED_FIELDS` | none | comma separated arrays of records that become child documents, e.g. `sections,sections.chunks` |
| `IMPORT_BUFFER_MB` | 1/16 of the maximum heap, at least 16 | bound, in MiB of input file, of the records that are read but not indexed yet |

The handler takes the same settings as request parameters `onInvalid`, `threads`, `dedup`, `update.chain`,
`nestedFields` and `bufferMB`.

### Performance

Reading, converting and indexing run as a pipeline: reader threads decode the Avro files into batches, indexer
threads convert the batches and add them through the update chain (one processor instance per thread) to the
core's `IndexWriter`, which indexes concurrently. Merges are disabled while importing (the index is merged into
one segment once at the end), and `example/conf/solrconfig.xml`
sets `ramBufferSizeMB` to 512 so that fewer segments are flushed. The Docker build runs the importer with 70%
of the container memory as heap (`--build-arg IMPORT_JAVA_OPTS=...` overrides the JVM options).

Measured with the sample schema (`text_ja` fields) on 500,000 generated records, 16 cores, Docker on Windows:

| Setting | Indexing | Final merge |
| --- | --- | --- |
| `IMPORT_THREADS=1` | 20.1 s (25k docs/s) | 1.6 s |
| 16 threads | 4.4 s (114k docs/s) | 5.3 s |
| 16 threads, `IMPORT_DEDUP=false` | 3.5 s (142k docs/s) | 3.6 s |

The final merge into one segment is single-threaded and now takes a comparable share of the time; the more
segments the threads flush, the longer it takes.

These numbers were taken when the importer still wrote with a separate `IndexWriter`. Going through the update
chain costs about 7 to 8% of the indexing throughput with 16 threads and about 1% of the whole run (measured
locally against the old path, see `CLAUDE.md`).

#### Memory, large records and vectors

The reader threads run ahead of the indexer threads. What they have read but the indexers have not indexed yet
is bounded by its size in the input files (`IMPORT_BUFFER_MB`, by default 1/16 of the maximum heap), not only by
the number of records, because one record can be a document with thousands of child documents. The bound is in
bytes of the file: decoded records take a multiple of it on the heap (compression, and every number of an Avro
array is a boxed object, so a vector of 512 `double`s takes about 10 KB instead of 4 KB), which is why the
default is a small fraction of the heap.

Measured with child documents and vectors: 5,000 generated manuals with 321,206 child documents (about 285,000
chunks of 900 characters with a 512-dimensional `array<double>` vector each, two manuals with about 3,150
children; a 1.47 GB snappy Avro file, `example/SampleData.java manuals <file> 5000 512 900 60`),
`example/nested/conf` with `vectorDimension="512"`, in a `solr:10.1.0` container limited to 8 CPUs and 8 GB
(Docker on Windows), default settings, the JVM options of the `Dockerfile` (5.6 GB maximum heap):

| | Result |
| --- | --- |
| Indexing | 62 s (5.3k docs/s counting child documents, 8 threads) |
| Final merge and commit | 401 s |
| Heap | 1.8 GB live after a full GC at most, 5.0 GB used at most before a collection |
| Index | 956 MB |
| Same run with the byte bound switched off (`IMPORT_BUFFER_MB=1000000`, the behaviour before the bound existed) | `OutOfMemoryError` after 129 s: all 5,000 records fit into the queue's 8,192 slots |

With vectors the final merge takes most of the time: merging into one segment rebuilds the HNSW graph of every
vector field on one thread, and Solr 10.1 has no setting to spread that over several. Fewer vectors, a lower
`hnswBeamWidth` / `hnswMaxConnections` on the field type, or a quantized field type change it; none of these was
measured here.

### Cloud Storage access

`gs://` sources are read through the Cloud Storage JSON API. Credentials are resolved in the same order as
Application Default Credentials:

1. the service account key file named by `GOOGLE_APPLICATION_CREDENTIALS`,
2. the user credentials written by `gcloud auth application-default login`,
3. the metadata server when running on Google Cloud (GCE, Cloud Run, Cloud Build, GKE).

Not supported: workload identity federation (`external_account`) and service account impersonation.
Downloads are streamed and transient errors (HTTP 429, 5xx, connection failures) are retried three times,
but an interrupted download is not resumed. `STORAGE_EMULATOR_HOST` redirects requests to an emulator.

To get a `schema.xml` to start a new core from, derive it from the Avro schema of the data and edit it (analyzers, stored flags, vector dimensions):

```shell
java -cp "..." net.orfeon.solr.importer.cli.Command generateSchema <source> <coreName> > schema.xml
```

## Building the Docker image

The `Dockerfile` builds the index at image build time. It expects the core's `conf/` in `build/conf/` and the
Avro files in `build/data/`, and produces a plain `solr` image with the index under `/var/solr/data`.
Several cores go into one image with the layout `build/cores/<core>/` described [below](#several-cores-in-one-image).

```shell
mkdir -p build/conf build/data
cp -r example/conf/* build/conf/
cp example/data/*.avro build/data/      # or your own Avro files
mvn package
docker build --build-arg CORE_NAME=books -t solr-books .
docker run --rm -p 8983:8983 solr-books
curl "http://localhost:8983/solr/books/select?q=*:*&rows=1"
```

Build args: `CORE_NAME` (required with this layout), `SOLR_VERSION`, `ON_INVALID`, `THREADS`, `DEDUP`, `UPDATE_CHAIN`,
`NESTED_FIELDS`, `BUFFER_MB`, `IMPORT_JAVA_OPTS`, `IMPORTER_JAR` (see the head of the `Dockerfile`). The import step
logs its progress and throughput to the build output.

`example/` is a fictitious sample: `conf/` defines a `books` core and `data/books.avro` holds 1,000 generated
records of made-up books. `example/nested/` is a second one with child documents: a `manuals` core and
`data/manuals.avro` with 100 made-up product manuals, their sections and the sections' chunks of text with an
8-dimensional vector (random numbers, not real embeddings). `example/SampleData.java` regenerates both.

### Several cores in one image

Cores that are queried together, for example with a cross-core join (`{!join fromIndex=other ...}`), have to be
on the same node. Put one directory per core, named after the core, under `build/cores/`; `CORE_NAME` is then
not used:

```shell
mkdir -p build/cores/books/data build/cores/manuals/data
cp -r example/conf build/cores/books/conf
cp example/data/books.avro build/cores/books/data/
cp -r example/nested/conf build/cores/manuals/conf
cp example/nested/data/manuals.avro build/cores/manuals/data/
cp example/nested/import.env build/cores/manuals/      # IMPORT_NESTED_FIELDS=sections,sections.chunks
mvn package
docker build -t solr-library .
docker run --rm -p 8983:8983 solr-library
curl "http://localhost:8983/solr/books/select?q=*:*&rows=0"       # numFound 1000
curl "http://localhost:8983/solr/manuals/select?q=*:*&rows=0"     # numFound 1574: 100 manuals and 1474 child documents
```

The importer runs once per core (`docker/build-index.sh`). The build args apply to every core; a core's optional
`import.env` overrides them for that core with the CLI's environment variables, one `IMPORT_...=value` per line,
so nested fields, the invalid-record policy and so on can differ between cores. `build/` must hold one of the
two layouts, not both.

### Releases

Pushing a tag `v<version>` (the version in `pom.xml`) publishes `solr-index-importer-<version>-full.jar` as a
GitHub release (`.github/workflows/release.yml`). A build that should not follow this repository's head can
check out that tag for the `Dockerfile` and `docker/`, put the released jar under `target/` instead of running
Maven, and build as above; `cloudbuild.yaml` does this when `_IMPORTER_JAR` names the jar. A jar is built
against one Solr version (`solr.version` in `pom.xml`); use it with that `SOLR_VERSION`.

To build from `schema.xml` and Avro files stored in Cloud Storage with Cloud Build, see
[docs/cloud-build.md](docs/cloud-build.md) and `cloudbuild.yaml`.

## Using it as a RequestHandler

To import while Solr is running, register the handler in `solrconfig.xml`. Put the jar in `$SOLR_HOME/lib/` or in the `sharedLib` directory.

```xml
<requestHandler name="/import/avro" class="net.orfeon.solr.importer.handler.AvroImportHandler"/>
```

```shell
curl "http://localhost:8983/solr/<coreName>/import/avro?path=gs://bucket/path/to/"
```

The handler adds the documents to the existing ones through the core's update chain and commits with a new
searcher, so they are searchable when the request returns. The core's `autoCommit` settings apply while it runs,
as for any update request. `nestedFields=sections,sections.chunks` imports child documents as the CLI does; the
response reports `documents` (records, i.e. root documents), `childDocuments` and `skipped`.

A handler import is not atomic. Solr's commits apply to the whole core, so an `autoCommit`, another client's commit
or another import's commit makes the documents of a running import visible, and a failed import is not rolled back
(the core's writer may hold other clients' uncommitted changes too). To replace an index atomically, build it with
the CLI into an image, or import into a separate core and swap it in.
