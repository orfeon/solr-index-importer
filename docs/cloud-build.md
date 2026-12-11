# Building the index with Cloud Build

This page describes how to turn a `schema.xml` and a set of Avro files stored in Cloud Storage into a Solr
image whose index is already built, using Cloud Build. The image is pushed to Artifact Registry and can be
run anywhere a container runs (Cloud Run, GKE, a VM).

The pipeline is defined in `cloudbuild.yaml` and the image in `Dockerfile` at the repository root.

## How it works

```
GCS                          Cloud Build                                   Artifact Registry
  conf/schema.xml   ---->   1. gcloud storage cp  ->  build/conf/
  conf/solrconfig.xml                                build/data/*.avro
  data/*.avro                2. mvn package        ->  target/solr-index-importer-<version>-full.jar
                             3. docker build       ->  stage 1: importAvro writes the index
                                                       stage 2: solr image + /var/solr/data   ---->  image:BUILD_ID
```

1. The `fetch` step copies the core's `conf/` directory and the Avro files from the two GCS locations into
   `build/` inside the build workspace.
2. The `build-jar` step builds the importer from this repository with Maven (or does nothing when
   `_IMPORTER_JAR` names a released jar, which the `fetch` step then downloads; see
   [Pinning the importer version](#pinning-the-importer-version)).
3. The `build-image` step runs the two-stage `Dockerfile`:
   - Stage 1 starts from the official `solr` image, lays out a Solr home under `/build/solr` (generic
     `docker/solr.xml`, `core.properties`, the fetched `conf/`) and runs
     `importAvro <core> <data directory>` once per core (`docker/build-index.sh`), which loads the core and
     sends the documents through its update processor chain, so the core's own `IndexWriter` writes the index.
   - Stage 2 starts again from the official `solr` image and copies only `/build/solr` into `/var/solr/data`.
     The Avro files and the importer jar are not part of the final image. The image's command is
     `solr-foreground --user-managed`, because Solr 10 starts in SolrCloud mode by default and the baked
     index is a standalone core.
4. Cloud Build pushes the image tagged with the build id and `latest`.

The importer never reads GCS itself in this flow. Fetching happens in a Cloud Build step, so the Docker build
needs no credentials and the same `build/` contents always produce the same image.

## Layout in Cloud Storage

Any bucket and prefix works; the two locations are passed as substitutions.

```
gs://YOUR_BUCKET/solr/books/conf/schema.xml
gs://YOUR_BUCKET/solr/books/conf/solrconfig.xml
gs://YOUR_BUCKET/solr/books/conf/synonyms.txt          (anything solrconfig.xml / schema.xml refer to)
gs://YOUR_BUCKET/solr/books/data/part-00000.avro
gs://YOUR_BUCKET/solr/books/data/part-00001.avro
```

- `conf/` is copied as is and becomes the core's `conf/` directory. It must contain at least `schema.xml`
  and `solrconfig.xml`. A minimal `solrconfig.xml` is in `example/conf/`. Leave `<updateLog>` out of it: the
  image is a read-only node, and with an update log every imported document is also written to the
  transaction log (the build logs a warning). `autoCommit` settings are ignored during the import.
- The documents go through the core's default update processor chain, or the chain named by `_UPDATE_CHAIN`,
  so processors configured there apply to them.
- `data/` may contain sub-directories; every `.avro` file under it is imported. Other files are ignored.
- Only fields declared explicitly in `schema.xml` are imported; see the mapping rules in the README.
  To get a starting point for `schema.xml`, run `generateSchema` against one of the Avro files.
- Avro files compressed with `snappy` or `deflate` are supported. BigQuery `EXPORT DATA ... FORMAT = 'AVRO'`
  and Dataflow's Avro sinks produce these by default.
- Records that violate `schema.xml` (for example a null in a `required` field) fail the build by default.
  Set the substitution `_ON_INVALID=skip` to skip and count them instead; the build log then shows
  `skipping invalid record ...` lines and a final `skipped N invalid records` summary.
- The import uses every processor of the build machine (`_THREADS` overrides the thread count). Documents are
  then indexed in no particular order, so with duplicated `uniqueKey` values it is not defined which duplicate
  survives; set `_THREADS=1` when that matters. `_DEDUP=false` skips the per-document key replacement when the
  input is known to have unique keys, which is faster.
- `_NESTED_FIELDS=sections,sections.chunks` imports those arrays of records as child documents instead of
  flattening them. `schema.xml` must then declare `_root_` and `_nest_path_`, and every child needs a `uniqueKey`
  value that is unique in the index; see "Child documents" in the README and `example/nested/`.
- The records that have been read but not indexed yet are bounded by the bytes they take in the Avro files
  (`_BUFFER_MB`, by default 1/16 of the heap, which is 70% of the build machine's memory), so large records,
  such as a document with thousands of child documents, do not pile up in memory.

### Several cores in one image

Cores that are queried together (a cross-core join, for example) must be on the same node. Lay them out under
one prefix, one directory per core, named after the core, and pass that prefix as `_CORES_URI` instead of
`_CORE_NAME`, `_CONF_URI` and `_DATA_URI`:

```
gs://YOUR_BUCKET/solr/library/books/conf/schema.xml
gs://YOUR_BUCKET/solr/library/books/conf/solrconfig.xml
gs://YOUR_BUCKET/solr/library/books/data/part-00000.avro
gs://YOUR_BUCKET/solr/library/manuals/conf/schema.xml
gs://YOUR_BUCKET/solr/library/manuals/conf/solrconfig.xml
gs://YOUR_BUCKET/solr/library/manuals/data/part-00000.avro
gs://YOUR_BUCKET/solr/library/manuals/import.env             (optional: settings of this core)
```

```shell
gcloud builds submit --project=$PROJECT_ID --config=cloudbuild.yaml \
  --substitutions=_CORES_URI=gs://$BUCKET/solr/library,_IMAGE=$REGION-docker.pkg.dev/$PROJECT_ID/solr/library
```

The prefix is copied to `build/cores/` and the importer runs once per core. The substitutions `_ON_INVALID`,
`_THREADS`, `_DEDUP`, `_UPDATE_CHAIN`, `_NESTED_FIELDS` and `_BUFFER_MB` apply to every core. A core's
`import.env` overrides them for that core, with the names of the CLI's environment variables:

```
# gs://YOUR_BUCKET/solr/library/manuals/import.env
IMPORT_NESTED_FIELDS=sections,sections.chunks
```

Known names: `IMPORT_ON_INVALID`, `IMPORT_THREADS`, `IMPORT_DEDUP`, `IMPORT_UPDATE_CHAIN`,
`IMPORT_NESTED_FIELDS`, `IMPORT_BUFFER_MB`; any other line fails the build.

## One-time setup

```shell
PROJECT_ID=your-project
REGION=asia-northeast1
BUCKET=YOUR_BUCKET

# Artifact Registry repository for the images
gcloud artifacts repositories create solr --repository-format=docker --location=$REGION --project=$PROJECT_ID

# The Cloud Build service account needs to read the bucket and push images.
# (For builds started with `gcloud builds submit` this is the default Cloud Build service account;
#  for triggers it is the service account configured on the trigger.)
PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format='value(projectNumber)')
CB_SA=$PROJECT_NUMBER@cloudbuild.gserviceaccount.com
gcloud storage buckets add-iam-policy-binding gs://$BUCKET --member=serviceAccount:$CB_SA --role=roles/storage.objectViewer
gcloud artifacts repositories add-iam-policy-binding solr --location=$REGION --member=serviceAccount:$CB_SA --role=roles/artifactregistry.writer
```

Upload the configuration and data:

```shell
gcloud storage cp --recursive example/conf/* gs://$BUCKET/solr/books/conf/
gcloud storage cp example/data/*.avro gs://$BUCKET/solr/books/data/     # or your own Avro files
```

The `example/` directory is a fictitious sample: a `books` core and 1,000 generated records of made-up books.

## Running a build

From the repository root:

```shell
gcloud builds submit --project=$PROJECT_ID --config=cloudbuild.yaml \
  --substitutions=_CORE_NAME=books,_CONF_URI=gs://$BUCKET/solr/books/conf,_DATA_URI=gs://$BUCKET/solr/books/data,_IMAGE=$REGION-docker.pkg.dev/$PROJECT_ID/solr/books
```

The build takes a few minutes: Maven downloads the Solr dependencies, and the import time depends on the size
of the data. The build log shows the files that were fetched, a progress line every 100,000 documents, one
`indexed N documents from ...` line per Avro file, the total with the throughput, the merge and the commit.
With nested fields the counts read `N root documents and M child documents`.
A larger machine type in `cloudbuild.yaml` (`E2_HIGHCPU_8` by default) speeds the import up almost linearly.

To rebuild the index after the data in GCS changed, run the same command again. Every build produces a new
image tag, so rolling back is a matter of deploying the previous tag.

### Trigger instead of manual submit

Create a trigger on the repository with the same substitutions, so that a push (or a manual run of the trigger)
rebuilds the image:

```shell
gcloud builds triggers create github --project=$PROJECT_ID --region=$REGION \
  --name=solr-books --repo-owner=YOUR_GITHUB_ORG --repo-name=solr-index-importer --branch-pattern='^main$' \
  --build-config=cloudbuild.yaml \
  --substitutions=_CORE_NAME=books,_CONF_URI=gs://$BUCKET/solr/books/conf,_DATA_URI=gs://$BUCKET/solr/books/data,_IMAGE=$REGION-docker.pkg.dev/$PROJECT_ID/solr/books
```

A data-only refresh (no code change) can be started with `gcloud builds triggers run solr-books --branch=main`,
or from a scheduled job that runs that command after the upstream pipeline has written new Avro files.

## Pinning the importer version

A trigger on this repository builds the importer from the commit it runs on. A pipeline that rebuilds an index
every day usually should not pick up importer changes that way, nor run Maven every time. Tagged versions are
published as GitHub releases (`solr-index-importer-<version>-full.jar`, see `.github/workflows/release.yml`), and
`_IMPORTER_JAR` makes the build use such a jar instead of running Maven:

```shell
gcloud builds submit --project=$PROJECT_ID --config=cloudbuild.yaml \
  --substitutions=_IMPORTER_JAR=https://github.com/YOUR_GITHUB_ORG/solr-index-importer/releases/download/v0.1/solr-index-importer-0.1-full.jar,...
```

Submit it from a checkout of the same tag (or point the trigger at the tag), so that `Dockerfile`, `docker/` and
`cloudbuild.yaml` match the jar. `_IMPORTER_JAR` may also be a `gs://` object, which is the way to go when the
GitHub repository is private: copy the jar to a bucket once per version. A jar is built against the Solr version
in its `pom.xml`; keep `_SOLR_VERSION` at that version.

## Deploying the image

Cloud Run, for example:

```shell
gcloud run deploy books --project=$PROJECT_ID --region=$REGION \
  --image=$REGION-docker.pkg.dev/$PROJECT_ID/solr/books:latest \
  --port=8983 --memory=2Gi --min-instances=1 --no-allow-unauthenticated
```

The index is part of the image and no volume is mounted on `/var/solr`, so every instance serves the same
index. Solr only writes logs at runtime, which land on the instance's in-memory file system.

## Reproducing the build locally

The Docker build only needs the `build/` directory, so the Cloud Build steps can be done by hand:

```shell
mkdir -p build/conf build/data
cp -r example/conf/* build/conf/
cp example/data/*.avro build/data/
mvn -q -DskipTests package
docker build --build-arg CORE_NAME=books -t solr-books .        # add --build-arg ON_INVALID=skip to tolerate bad records,
                                                                 # THREADS=1 for a sequential import, DEDUP=false for unique input,
                                                                 # UPDATE_CHAIN=<name> for another update chain,
                                                                 # NESTED_FIELDS=<a,a.b> for child documents
docker run --rm -p 8983:8983 solr-books
curl "http://localhost:8983/solr/books/select?q=*:*&rows=1"
```

`build/` is ignored by git. For several cores, fill `build/cores/<core>/conf`, `build/cores/<core>/data` and
optionally `build/cores/<core>/import.env` instead and leave `CORE_NAME` out (see the README).

## Troubleshooting

- **`no supported input files found under: /build/in/data`**: the `_DATA_URI` prefix has no `.avro` files, or
  the files have another extension. Only `.avro` is picked up.
- **`nested fields [...] need child documents, but the schema of core X does not declare ...`**: `schema.xml`
  lacks `_root_` (same field type as the `uniqueKey`) or `_nest_path_` (`solr.NestPathField`).
- **`nested fields [X] are not arrays of records in the Avro schema ...`**: a name in `_NESTED_FIELDS` is
  misspelled, or the field is a single record or an array of scalars. Names are dotted Avro field names from
  the top-level record.
- **`build-index: the build context has both build/cores/ and build/conf/ or build/data/`**: `build/` must
  hold one layout; this happens locally when an earlier build left the other one behind.
- **`java.lang.OutOfMemoryError` during the import**: lower `_BUFFER_MB` (the records waiting to be indexed) or
  `ramBufferSizeMB` in `solrconfig.xml` (Lucene's indexing buffer), or use a machine type with more memory.
- **`invalid record in /build/in/data/...: [doc=...] missing required field: X`**: a record has no value for a
  field that `schema.xml` marks `required`. Either fix the data upstream, drop `required` from the field, or
  build with `_ON_INVALID=skip` (locally `--build-arg ON_INVALID=skip`) to leave such records out.
- **`Unrecognized codec: zstandard`**: the Avro files use zstd compression. Add `com.github.luben:zstd-jni`
  to `pom.xml` next to `snappy-java`, or export with snappy or deflate.
- **A field is missing from the index**: it is not declared as an explicit `<field>` in `schema.xml`.
  Dynamic fields are not matched. Nested records are flattened into `parent.child` fields, which must be
  declared the same way.
- **`unknown UpdateRequestProcessorChain: X`**: `_UPDATE_CHAIN` names a chain that `solrconfig.xml` does not
  define.
- **`core books does not exist`**: `_CORE_NAME` does not match the name used elsewhere; the core directory
  and `core.properties` are created from `_CORE_NAME`, so this only happens if the Dockerfile was edited.
- **Maven step is slow**: the Solr dependencies are downloaded on every build. To cache them, add a step that
  restores `~/.m2` from a GCS bucket before `build-jar` and saves it afterwards, or build the jar once and
  copy it from GCS instead of running Maven in the pipeline.
