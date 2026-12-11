package net.orfeon.solr.importer.index;

import net.orfeon.solr.importer.convert.AvroToSolrDocumentConverter;
import net.orfeon.solr.importer.source.RecordReader;
import net.orfeon.solr.importer.source.RecordReaders;
import org.apache.avro.generic.GenericRecord;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.SolrCore;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.NestPathField;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.update.CommitUpdateCommand;
import org.apache.solr.update.DeleteUpdateCommand;
import org.apache.solr.update.RollbackUpdateCommand;
import org.apache.solr.update.UpdateCommand;
import org.apache.solr.update.processor.UpdateRequestProcessor;
import org.apache.solr.update.processor.UpdateRequestProcessorChain;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

/**
 * The import loop shared by the CLI and the request handler:
 * read records from each input file, convert them to Solr documents restricted to the fields
 * declared in the core's schema, and send them through the core's update processor chain, so that the
 * core's own update handler and IndexWriter write them (the path of an update request, minus HTTP).
 * The chain is the core's default one unless the params name another with "update.chain".
 *
 * With more than one thread the import is a pipeline: reader threads decode the Avro files into batches of
 * records, indexer threads convert the batches and add them, each through its own processor instance (Lucene's
 * IndexWriter indexes concurrently, one segment buffer per thread). The order in which documents reach the
 * index is then not defined, so with duplicated unique keys it is not defined either which of the duplicates
 * survives; use a single thread when that matters.
 * The records that have been read but not indexed yet are bounded by the input bytes they were decoded from
 * (Options.bufferBytes), not only by their number: one record may be a whole tree of child documents.
 *
 * A record is one unit throughout: it becomes one document, or one block of a root document and its child
 * documents (Options.nestedFields), which is added, replaced, rejected and skipped as a whole.
 */
public class IndexImporter {

    /**
     * What to do with a record that cannot be turned into a valid document
     * (typically a missing required field, or a value the field type cannot parse).
     */
    public enum InvalidRecordPolicy {
        /** Stop the import with an error. The default. */
        FAIL,
        /** Log the record and continue; the count is reported at the end. */
        SKIP;

        public static InvalidRecordPolicy parse(final String value) {
            if (value == null || value.isBlank()) {
                return FAIL;
            }
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        }
    }

    /**
     * Import settings.
     *
     * @param invalidRecordPolicy what to do with a record that violates the schema
     * @param threads number of indexer threads; 1 imports sequentially in file and record order
     * @param dedup true to replace an earlier document with the same uniqueKey (Lucene updateDocument);
     *              false to add every document as is, which is faster and correct when the input is known to
     *              have unique keys. With child documents the root's key stands for the whole block.
     * @param nestedFields paths of the arrays of records that become child documents instead of being flattened
     *                     (dotted Avro field names from the top-level record, e.g. "sections", "sections.chunks");
     *                     empty to flatten everything
     * @param bufferBytes bound of the input bytes whose records have been read but not indexed yet (parallel
     *                    import only; it is overshot by at most one batch, i.e. by one record when records are
     *                    huge). The bytes are those of the file, so the records take a multiple of it on the heap,
     *                    more so when the file is compressed.
     */
    public record Options(
            InvalidRecordPolicy invalidRecordPolicy,
            int threads,
            boolean dedup,
            Set<String> nestedFields,
            long bufferBytes) {

        public static final Options DEFAULT = new Options(InvalidRecordPolicy.FAIL, defaultThreads(), true);

        // Avro's Java library accepts any letter or digit in a name (Character.isLetter / isLetterOrDigit), not only
        // the ASCII ones of the specification, so files with such field names exist and can be read.
        private static final Pattern NESTED_FIELD = Pattern.compile("[\\p{L}_][\\p{L}\\p{Nd}_]*(\\.[\\p{L}_][\\p{L}\\p{Nd}_]*)*");
        private static final long MEGABYTE = 1024L * 1024L;
        private static final long MIN_DEFAULT_BUFFER_BYTES = 16 * MEGABYTE;
        private static final int DEFAULT_BUFFER_HEAP_FRACTION = 16;

        public Options {
            Objects.requireNonNull(invalidRecordPolicy, "invalidRecordPolicy");
            if (threads < 1) {
                throw new IllegalArgumentException("threads must be at least 1: " + threads);
            }
            nestedFields = Set.copyOf(nestedFields);
            for (final String field : nestedFields) {
                if (!NESTED_FIELD.matcher(field).matches()) {
                    throw new IllegalArgumentException("not a dotted path of Avro field names: '" + field + "'");
                }
            }
            if (bufferBytes < 1) {
                throw new IllegalArgumentException("bufferBytes must be at least 1: " + bufferBytes);
            }
        }

        /** No child documents, the default buffer. */
        public Options(final InvalidRecordPolicy invalidRecordPolicy, final int threads, final boolean dedup) {
            this(invalidRecordPolicy, threads, dedup, Set.of(), defaultBufferBytes());
        }

        public static int defaultThreads() {
            return Runtime.getRuntime().availableProcessors();
        }

        public static int parseThreads(final String value) {
            if (value == null || value.isBlank()) {
                return defaultThreads();
            }
            return Integer.parseInt(value.trim());
        }

        /**
         * Parses the dedup flag. Only "true" and "false" are accepted: silently treating any other
         * value as false would leave duplicates in the index without a warning.
         */
        public static boolean parseDedup(final String value) {
            if (value == null || value.isBlank()) {
                return true;
            }
            final String trimmed = value.trim();
            if (trimmed.equalsIgnoreCase("true")) {
                return true;
            }
            if (trimmed.equalsIgnoreCase("false")) {
                return false;
            }
            throw new IllegalArgumentException("dedup must be true or false: " + value);
        }

        /**
         * Parses a comma separated list of nested field paths; null or blank yields none.
         */
        public static Set<String> parseNestedFields(final String value) {
            final Set<String> fields = new TreeSet<>();
            if (value != null) {
                for (final String field : value.split(",")) {
                    if (!field.isBlank()) {
                        fields.add(field.trim());
                    }
                }
            }
            return fields;
        }

        /**
         * A sixteenth of the maximum heap, at least 16 MiB. Decoded records take a multiple of their bytes in the
         * file (compression; one boxed object per number of an array), and the heap also holds Lucene's indexing
         * buffer, so the default leaves that room.
         */
        public static long defaultBufferBytes() {
            return Math.max(MIN_DEFAULT_BUFFER_BYTES, Runtime.getRuntime().maxMemory() / DEFAULT_BUFFER_HEAP_FRACTION);
        }

        /**
         * Parses the buffer size given in MiB; null or blank yields the default.
         */
        public static long parseBufferMegabytes(final String value) {
            if (value == null || value.isBlank()) {
                return defaultBufferBytes();
            }
            final long megabytes = Long.parseLong(value.trim());
            if (megabytes < 1 || megabytes > Long.MAX_VALUE / MEGABYTE) {
                throw new IllegalArgumentException("buffer size in MiB out of range: " + value);
            }
            return megabytes * MEGABYTE;
        }
    }

    private static final Logger LOG = LoggerFactory.getLogger(IndexImporter.class);
    private static final int MAX_LOGGED_INVALID_RECORDS = 20;
    private static final int MAX_LOGGED_RECORD_CHARS = 2000;
    private static final int BATCH_SIZE = 256;
    private static final int QUEUED_BATCHES_PER_THREAD = 4;
    private static final long PROGRESS_EVERY = 100_000;
    private static final long QUEUE_WAIT_MILLIS = 100;

    /** Marks the end of the record stream for one indexer thread. */
    private static final Batch END = new Batch(null, List.of(), 0);

    /**
     * @param bytes input bytes read for the batch. Readers decode block by block, so the bytes of a block are
     *              charged to the batch that was being filled when the block was read; the sum over the batches
     *              is exact.
     */
    private record Batch(String file, List<GenericRecord> records, long bytes) {
    }

    /**
     * What has been indexed.
     *
     * @param records   records indexed (root documents)
     * @param documents Solr documents they made up, child documents included
     */
    private record Indexed(long records, long documents) {

        static final Indexed NONE = new Indexed(0, 0);

        Indexed plus(final Indexed other) {
            return new Indexed(records + other.records, documents + other.documents);
        }
    }

    /**
     * The input bytes of the batches that are queued or being indexed, bounded by Options.bufferBytes.
     */
    static final class ByteBudget {

        private final long capacity;
        private long used;

        ByteBudget(final long capacity) {
            this.capacity = capacity;
        }

        /**
         * Waits up to the given time until less than the capacity is pending, then adds the batch; returns false
         * when the time ran out. The batch is admitted whatever its size, so the bound is overshot by at most
         * one batch. Asking for the batch to fit instead would starve a batch larger than the whole budget (one
         * huge record) for as long as other readers keep the budget in use.
         */
        synchronized boolean tryAcquire(final long bytes, final long waitMillis) throws InterruptedException {
            if (used >= capacity) {
                wait(waitMillis);
            }
            if (used >= capacity) {
                return false;
            }
            used += bytes;
            return true;
        }

        synchronized void release(final long bytes) {
            used -= bytes;
            notifyAll();
        }

        synchronized long used() {
            return used;
        }
    }

    private final SolrCore core;
    private final SolrParams params;
    private final UpdateRequestProcessorChain chain;
    private final boolean ignoreAutoCommit;
    private final Set<String> fieldNames;
    private final Options options;

    private final AtomicLong skipped = new AtomicLong();
    private final AtomicLong childDocuments = new AtomicLong();

    /**
     * @param core             the core to import into
     * @param params           request parameters for the update chain; "update.chain" selects a chain other than the
     *                         core's default one
     * @param options          import settings
     * @param ignoreAutoCommit true to keep the core's autoCommit / autoSoftCommit from committing while importing
     *                         (the CLI commits once at the end); false to let them work as for any update request
     */
    public IndexImporter(final SolrCore core, final SolrParams params, final Options options, final boolean ignoreAutoCommit) {
        this.core = core;
        this.params = params == null ? new ModifiableSolrParams() : params;
        // Resolved here so that an unknown chain fails before any file is read.
        this.chain = core.getUpdateProcessorChain(this.params);
        this.ignoreAutoCommit = ignoreAutoCommit;
        this.fieldNames = fieldNames(core.getLatestSchema());
        this.options = options;
        if (!options.nestedFields().isEmpty()) {
            requireSchemaForChildDocuments(core.getName(), core.getLatestSchema(), options.nestedFields());
        }
    }

    /**
     * Fails when the schema cannot hold child documents. Checked before any file is read: Solr would reject the
     * records one by one, which under the SKIP policy ends as a "successful" import of nothing.
     */
    static void requireSchemaForChildDocuments(final String coreName, final IndexSchema schema, final Set<String> nestedFields) {
        final String prefix = "nested fields " + new TreeSet<>(nestedFields) + " need child documents, but the schema of core "
                + coreName + " does not declare ";
        if (!schema.isUsableForChildDocs()) {
            throw new IllegalArgumentException(prefix + "a uniqueKey and a " + IndexSchema.ROOT_FIELD_NAME
                    + " field of the same field type");
        }
        if (!(schema.getFieldTypeNoEx(IndexSchema.NEST_PATH_FIELD_NAME) instanceof NestPathField)) {
            throw new IllegalArgumentException(prefix + "the field " + IndexSchema.NEST_PATH_FIELD_NAME
                    + " (solr.NestPathField); without it Solr does not record where a child document sits in its tree");
        }
    }

    public Options getOptions() {
        return options;
    }

    /**
     * Imports every file and returns the number of records imported, i.e. of root documents added; their child
     * documents are counted by getChildDocuments(). Does not commit.
     */
    public long importFiles(final List<String> files) throws IOException {
        final long start = System.nanoTime();
        final long skippedBefore = skipped.get();
        final Indexed total = options.threads() == 1 ? importSequentially(files) : importInParallel(files);
        childDocuments.addAndGet(total.documents() - total.records());
        final long skippedNow = skipped.get() - skippedBefore;
        final double seconds = (System.nanoTime() - start) / 1e9;
        LOG.info("indexed {} from {} files in {} s ({} docs/s, {} threads, skipped {} invalid records)",
                describe(total), files.size(), String.format(Locale.ROOT, "%.1f", seconds), rate(total.documents(), seconds),
                options.threads(), skippedNow);
        if (skippedNow > 0) {
            LOG.warn("skipped {} invalid records in total", skippedNow);
        }
        return total.records();
    }

    /**
     * "N documents", or with nested fields "N root documents and M child documents", so that a count in the log
     * always says what was counted. Rates count every document.
     */
    private String describe(final Indexed indexed) {
        if (options.nestedFields().isEmpty()) {
            return indexed.records() + " documents";
        }
        return indexed.records() + " root documents and " + (indexed.documents() - indexed.records()) + " child documents";
    }

    /**
     * Opens the file and checks its schema against the nested fields: a path that is not an array of records
     * there (a misspelled one, say) would be flattened without notice.
     */
    private RecordReader open(final String file) throws IOException {
        final RecordReader reader = RecordReaders.open(file);
        try {
            AvroToSolrDocumentConverter.checkNestedFields(reader.getSchema(), options.nestedFields());
            return reader;
        } catch (final RuntimeException e) {
            try {
                reader.close();
            } catch (final IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw new IllegalArgumentException(file + ": " + e.getMessage(), e);
        }
    }

    private Indexed importSequentially(final List<String> files) throws IOException {
        Indexed total = Indexed.NONE;
        try (final ChainWriter writer = new ChainWriter()) {
            for (final String file : files) {
                final long before = skipped.get();
                final Indexed indexed = importFile(writer, file);
                LOG.info("indexed {} from {} (skipped {} invalid records)", describe(indexed), file, skipped.get() - before);
                total = total.plus(indexed);
            }
            writer.finish();
        }
        return total;
    }

    /**
     * Imports one file on the calling thread.
     */
    private Indexed importFile(final ChainWriter writer, final String file) throws IOException {
        long records = 0;
        long documents = 0;
        try (final RecordReader reader = open(file)) {
            while (reader.hasNext()) {
                final int added = indexRecord(writer, file, reader.next());
                if (added > 0) {
                    records++;
                    if (documents / PROGRESS_EVERY != (documents + added) / PROGRESS_EVERY) {
                        LOG.info("indexed {} from {} so far", describe(new Indexed(records, documents + added)), file);
                    }
                    documents += added;
                }
            }
        }
        return new Indexed(records, documents);
    }

    private Indexed importInParallel(final List<String> files) throws IOException {
        if (files.isEmpty()) {
            return Indexed.NONE;
        }
        final int threads = options.threads();
        final int readers = Math.min(threads, files.size());
        final BlockingQueue<Batch> queue = new ArrayBlockingQueue<>(threads * QUEUED_BATCHES_PER_THREAD);
        final ByteBudget budget = new ByteBudget(options.bufferBytes());
        // A batch is closed at this size, so that the budget has room for a queue's worth of batches and the
        // indexer threads do not run dry while the readers wait for room.
        final long batchBytes = Math.max(1, options.bufferBytes() / ((long) threads * QUEUED_BATCHES_PER_THREAD));
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Queue<String> pending = new ConcurrentLinkedQueue<>(files);
        final Map<String, AtomicLong> perFile = new ConcurrentHashMap<>();
        final AtomicReference<Indexed> progress = new AtomicReference<>(Indexed.NONE);
        final long start = System.nanoTime();

        final ExecutorService readerPool = Executors.newFixedThreadPool(readers, threadFactory("import-reader"));
        final ExecutorService indexerPool = Executors.newFixedThreadPool(threads, threadFactory("import-indexer"));
        try {
            final List<Future<Indexed>> indexing = new ArrayList<>(threads);
            for (int i = 0; i < threads; i++) {
                indexing.add(indexerPool.submit(() -> indexBatches(queue, budget, failure, perFile, progress, start)));
            }
            final List<Future<?>> reading = new ArrayList<>(readers);
            for (int i = 0; i < readers; i++) {
                reading.add(readerPool.submit(() -> readFiles(pending, queue, budget, batchBytes, failure)));
            }
            for (final Future<?> future : reading) {
                future.get();
            }
            for (int i = 0; i < threads; i++) {
                offer(queue, END, budget, failure);
            }
            Indexed total = Indexed.NONE;
            for (final Future<Indexed> future : indexing) {
                total = total.plus(future.get());
            }
            rethrow(failure.get());
            for (final String file : files) {
                final AtomicLong count = perFile.get(file);
                LOG.info("indexed {} {} from {}", count == null ? 0 : count.get(),
                        options.nestedFields().isEmpty() ? "documents" : "root documents", file);
            }
            return total;
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("import interrupted", e);
        } catch (final ExecutionException e) {
            // Tasks record their failures in `failure`; a cause here is unexpected (e.g. an Error).
            rethrow(e.getCause());
            throw new IOException(e);
        } finally {
            readerPool.shutdownNow();
            indexerPool.shutdownNow();
        }
    }

    private void readFiles(
            final Queue<String> pending,
            final BlockingQueue<Batch> queue,
            final ByteBudget budget,
            final long batchBytes,
            final AtomicReference<Throwable> failure) {

        String file;
        while (failure.get() == null && (file = pending.poll()) != null) {
            try (final RecordReader reader = open(file)) {
                List<GenericRecord> records = new ArrayList<>();
                long batchStart = 0;
                while (failure.get() == null && reader.hasNext()) {
                    records.add(reader.next());
                    final long bytes = reader.getBytesRead() - batchStart;
                    if (records.size() == BATCH_SIZE || bytes >= batchBytes) {
                        offer(queue, new Batch(file, records, bytes), budget, failure);
                        records = new ArrayList<>();
                        batchStart += bytes;
                    }
                }
                if (!records.isEmpty()) {
                    offer(queue, new Batch(file, records, reader.getBytesRead() - batchStart), budget, failure);
                }
            } catch (final Throwable e) {
                failure.compareAndSet(null, e);
                return;
            }
        }
    }

    private Indexed indexBatches(
            final BlockingQueue<Batch> queue,
            final ByteBudget budget,
            final AtomicReference<Throwable> failure,
            final Map<String, AtomicLong> perFile,
            final AtomicReference<Indexed> progress,
            final long start) {

        Indexed total = Indexed.NONE;
        // Processor instances are not thread safe, so every indexer thread has its own.
        try (final ChainWriter writer = new ChainWriter()) {
            while (failure.get() == null) {
                final Batch batch = queue.poll(QUEUE_WAIT_MILLIS, TimeUnit.MILLISECONDS);
                if (batch == null) {
                    continue;
                }
                if (batch == END) {
                    break;
                }
                long records = 0;
                long documents = 0;
                try {
                    for (final GenericRecord record : batch.records()) {
                        final int added = indexRecord(writer, batch.file(), record);
                        if (added > 0) {
                            records++;
                            documents += added;
                        }
                    }
                } finally {
                    budget.release(batch.bytes());
                }
                final Indexed indexed = new Indexed(records, documents);
                total = total.plus(indexed);
                perFile.computeIfAbsent(batch.file(), k -> new AtomicLong()).addAndGet(records);
                logProgress(progress, indexed, start);
            }
            if (failure.get() == null) {
                writer.finish();
            }
        } catch (final Throwable e) {
            failure.compareAndSet(null, e);
        }
        return total;
    }

    private void logProgress(final AtomicReference<Indexed> progress, final Indexed indexed, final long start) {
        final Indexed after = progress.accumulateAndGet(indexed, Indexed::plus);
        final long before = after.documents() - indexed.documents();
        if (before / PROGRESS_EVERY != after.documents() / PROGRESS_EVERY) {
            final double seconds = (System.nanoTime() - start) / 1e9;
            LOG.info("indexed {} so far ({} docs/s)", describe(after), rate(after.documents(), seconds));
        }
    }

    /**
     * Blocks until there is room for the batch in the byte budget and in the queue, giving up when another thread
     * has recorded a failure. The indexer thread that takes the batch returns its bytes to the budget.
     */
    private static void offer(
            final BlockingQueue<Batch> queue,
            final Batch batch,
            final ByteBudget budget,
            final AtomicReference<Throwable> failure) throws InterruptedException {

        boolean acquired = false;
        while (failure.get() == null) {
            if (!acquired) {
                acquired = budget.tryAcquire(batch.bytes(), QUEUE_WAIT_MILLIS);
            } else if (queue.offer(batch, QUEUE_WAIT_MILLIS, TimeUnit.MILLISECONDS)) {
                return;
            }
        }
    }

    private static void rethrow(final Throwable failure) throws IOException {
        if (failure == null) {
            return;
        }
        if (failure instanceof IOException e) {
            throw e;
        }
        if (failure instanceof RuntimeException e) {
            throw e;
        }
        if (failure instanceof Error e) {
            throw e;
        }
        throw new IOException(failure);
    }

    /**
     * Converts and indexes one record. Returns the number of Solr documents added (the document and its child
     * documents), or 0 when the record was skipped under the SKIP policy. A record with child documents is added
     * as one block, so it is rejected, and skipped, as a whole when any of its documents is invalid.
     */
    private int indexRecord(final ChainWriter writer, final String file, final GenericRecord record) throws IOException {
        try {
            final SolrInputDocument document = AvroToSolrDocumentConverter.convert(record, fieldNames, options.nestedFields());
            final int documents = options.nestedFields().isEmpty() ? 1 : AvroToSolrDocumentConverter.documentCount(document);
            writer.add(document);
            return documents;
        } catch (final RuntimeException e) {
            if (isIndexFailure(e)) {
                // Not a fault of the record (e.g. the IndexWriter was closed by a tragic event, or the transaction
                // log could not be written): skipping would count every following record as invalid.
                throw e;
            }
            // The schema is applied (DocumentBuilder) and Lucene rejects some documents (e.g. a term longer than
            // 32766 bytes) inside the update handler, so the whole processAdd call is guarded.
            handleInvalidRecord(file, record, e);
            return 0;
        }
    }

    /**
     * Whether the exception reports a failure of the index rather than of the document. Decided by the cause, not by
     * the error code: the update handler wraps a closed IndexWriter (AlreadyClosedException) and failed transaction
     * log writes (IOException) in a 500, but field types report bad values with a 500 too (DenseVectorField does
     * for a wrong dimension, and DocumentBuilder keeps the code), and those are faults of the record.
     */
    static boolean isIndexFailure(final Throwable e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof AlreadyClosedException || cause instanceof IOException) {
                return true;
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return false;
    }

    /**
     * Deletes every document of the core through the update chain (the CLI replaces the whole index).
     */
    public void deleteAll() throws IOException {
        try (final ChainWriter writer = new ChainWriter()) {
            writer.deleteAll();
            writer.finish();
        }
    }

    /**
     * Commits through the update chain.
     *
     * @param mergeToOneSegment true to merge the index down to one segment before the commit (an optimize)
     * @param openSearcher      true to open a new searcher so that the imported documents become visible
     */
    public void commit(final boolean mergeToOneSegment, final boolean openSearcher) throws IOException {
        try (final ChainWriter writer = new ChainWriter()) {
            writer.commit(mergeToOneSegment, openSearcher);
            writer.finish();
        }
    }

    /**
     * Discards every change since the last commit through the update chain. The CLI's way out of a failed import:
     * closing the core would otherwise commit the deletion and the documents added so far (Lucene's IndexWriter
     * commits on close). Not for the handler: the core's writer also holds the uncommitted changes of every other
     * update request.
     */
    public void rollback() throws IOException {
        try (final ChainWriter writer = new ChainWriter()) {
            writer.rollback();
            writer.finish();
        }
    }

    /**
     * One processor instance of the update chain together with the request it belongs to; used by one thread.
     * finish() is called after successful processing only, close() always (as Solr's update handlers do).
     */
    private final class ChainWriter implements Closeable {

        private final SolrQueryRequest request;
        private final UpdateRequestProcessor processor;

        ChainWriter() {
            this.request = new SolrQueryRequestBase(core, params);
            boolean created = false;
            try {
                this.processor = Objects.requireNonNull(
                        chain.createProcessor(request, new SolrQueryResponse()), "the update chain created no processor");
                created = true;
            } finally {
                if (!created) {
                    request.close();
                }
            }
        }

        void add(final SolrInputDocument document) throws IOException {
            final AddUpdateCommand add = flagged(new AddUpdateCommand(request));
            add.solrDoc = document;
            // overwrite: a later document with the same uniqueKey replaces the earlier one (Lucene updateDocument);
            // without it the update handler adds the document as is (addDocument). When the schema has _root_, the
            // update handler replaces by that field, i.e. the earlier root document together with its children.
            add.overwrite = options.dedup();
            processor.processAdd(add);
        }

        void deleteAll() throws IOException {
            final DeleteUpdateCommand delete = flagged(new DeleteUpdateCommand(request));
            delete.query = "*:*";
            processor.processDelete(delete);
        }

        void commit(final boolean mergeToOneSegment, final boolean openSearcher) throws IOException {
            final CommitUpdateCommand commit = new CommitUpdateCommand(request, mergeToOneSegment);
            if (mergeToOneSegment) {
                commit.maxOptimizeSegments = 1;
            }
            commit.openSearcher = openSearcher;
            commit.waitSearcher = openSearcher;
            processor.processCommit(commit);
        }

        void rollback() throws IOException {
            processor.processRollback(new RollbackUpdateCommand(request));
        }

        /**
         * Applies the import-wide flags. Every add and delete needs them: a delete without IGNORE_AUTOCOMMIT schedules
         * an autoCommit / autoSoftCommit just as an add does.
         */
        private <T extends UpdateCommand> T flagged(final T command) {
            if (ignoreAutoCommit) {
                command.setFlags(command.getFlags() | UpdateCommand.IGNORE_AUTOCOMMIT);
            }
            return command;
        }

        void finish() throws IOException {
            processor.finish();
        }

        @Override
        public void close() throws IOException {
            try {
                processor.close();
            } finally {
                request.close();
            }
        }
    }

    /**
     * Number of records skipped so far under the SKIP policy. A record with child documents counts once.
     */
    public long getSkipped() {
        return skipped.get();
    }

    /**
     * Number of child documents added so far by importFiles, in addition to the records it returned.
     */
    public long getChildDocuments() {
        return childDocuments.get();
    }

    private void handleInvalidRecord(final String file, final GenericRecord record, final RuntimeException cause) {
        if (options.invalidRecordPolicy() == InvalidRecordPolicy.FAIL) {
            throw new IllegalArgumentException(
                    "invalid record in " + file + ": " + cause.getMessage() + " record=" + abbreviate(record), cause);
        }
        final long count = skipped.incrementAndGet();
        if (count <= MAX_LOGGED_INVALID_RECORDS) {
            LOG.warn("skipping invalid record in {}: {} record={}", file, cause.getMessage(), abbreviate(record));
        } else if (count == MAX_LOGGED_INVALID_RECORDS + 1) {
            LOG.warn("further invalid records are not logged individually");
        }
    }

    /**
     * The record as text for a log line, cut off after its beginning (where the key usually is): a record with
     * child documents can be megabytes long.
     */
    static String abbreviate(final GenericRecord record) {
        final String text = String.valueOf(record);
        if (text.length() <= MAX_LOGGED_RECORD_CHARS) {
            return text;
        }
        return text.substring(0, MAX_LOGGED_RECORD_CHARS) + "... (" + text.length() + " characters in all)";
    }

    private static String rate(final long count, final double seconds) {
        return seconds <= 0 ? "-" : String.format(Locale.ROOT, "%.0f", count / seconds);
    }

    private static ThreadFactory threadFactory(final String prefix) {
        final AtomicInteger n = new AtomicInteger();
        return runnable -> {
            final Thread thread = new Thread(runnable, prefix + "-" + n.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    /**
     * Explicit field names of the schema. Dynamic fields are not expanded, so only explicitly declared
     * fields are imported.
     */
    static Set<String> fieldNames(final IndexSchema schema) {
        return Set.copyOf(schema.getFields().keySet());
    }

}
