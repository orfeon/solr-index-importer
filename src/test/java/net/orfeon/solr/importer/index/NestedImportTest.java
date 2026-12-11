package net.orfeon.solr.importer.index;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.solr.client.solrj.embedded.EmbeddedSolrServer;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.SolrQueryResponse;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Imports records with two levels of nested arrays (manual, sections, chunks) as child documents into a real core
 * (src/test/resources/solr-home/nested) and checks them with the queries one runs against nested documents.
 */
public class NestedImportTest {

    @ClassRule
    public static final TemporaryFolder TEMP = new TemporaryFolder();

    private static final Set<String> NESTED = Set.of("sections", "sections.chunks");
    /** Every root document: the "parents filter" of block join queries. */
    private static final String ROOTS = "*:* -_nest_path_:*";
    private static final int DIMENSION = 4;

    // Vectors are arrays of double, as BigQuery exports them (it has no 32-bit float).
    private static final Schema CHUNK = SchemaBuilder.record("Chunk").fields()
            .optionalString("id")
            .optionalString("text")
            .optionalLong("page")
            .name("vector").type().optional().array().items().doubleType()
            .name("vector_sq").type().optional().array().items().doubleType()
            .endRecord();
    private static final Schema SECTION = SchemaBuilder.record("Section").fields()
            .optionalString("id")
            .optionalString("heading")
            .name("chunks").type().optional().array().items(CHUNK)
            .endRecord();
    private static final Schema MANUAL = SchemaBuilder.record("Manual").fields()
            .requiredString("id")
            .optionalString("title")
            .optionalString("kind")
            .name("sections").type().optional().array().items(SECTION)
            .endRecord();

    private static CoreContainer container;
    private static SolrCore core;
    private static EmbeddedSolrServer solr;

    @BeforeClass
    public static void startCore() throws IOException {
        final Path home = TEMP.newFolder("solr-home").toPath();
        IndexImporterTest.copyTree(Path.of("src/test/resources/solr-home"), home);
        container = CoreContainer.createAndLoad(home);
        core = container.getCore("nested");
        solr = new EmbeddedSolrServer(container, "nested");
    }

    @AfterClass
    public static void stopCore() {
        if (core != null) {
            core.close();
        }
        if (container != null) {
            container.shutdown();
        }
    }

    @Before
    public void emptyIndex() throws IOException {
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 1, true, NESTED);
        importer.deleteAll();
        importer.commit(false, true);
    }

    @Test
    public void termOfAGrandchildFindsItsRoot() throws Exception {
        final String file = avro(
                manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "plain hay"))),
                manual("m-2", section("m-2/s0", chunk("m-2/s0/c0", "plain hay")),
                        section("m-2/s1", chunk("m-2/s1/c0", "more hay"), chunk("m-2/s1/c1", "the needle here"))),
                manual("m-3"));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 1, true, NESTED);

        assertEquals(3, importer.importFiles(List.of(file)));
        importer.commit(false, true);

        // 3 sections and 4 chunks next to the 3 roots
        assertEquals(7, importer.getChildDocuments());
        assertEquals(10, count("*:*"));
        assertEquals(3, count(ROOTS));
        assertEquals(List.of("m-2"), ids(query("q", "{!parent which=$roots}text:needle", "roots", ROOTS)));
    }

    @Test
    public void childTransformerReturnsBothLevelsInInputOrder() throws Exception {
        final GenericRecord emptySection = section("m-1/s2");
        emptySection.put("chunks", List.of());
        final String file = avro(manual("m-1",
                section("m-1/s0", chunk("m-1/s0/c0", "a"), chunk("m-1/s0/c1", "b"), chunk("m-1/s0/c2", "c")),
                section("m-1/s1", chunk("m-1/s1/c0", "d")),
                emptySection,
                section("m-1/s3")));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 1, true, NESTED);
        importer.importFiles(List.of(file));
        importer.commit(false, true);

        final SolrDocument manual = query("q", "{!term f=id}m-1", "fl", "*,[child limit=-1]").get(0);
        final List<SolrDocument> sections = children(manual, "sections");
        assertEquals(List.of("m-1/s0", "m-1/s1", "m-1/s2", "m-1/s3"), ids(sections));
        assertEquals(List.of("m-1/s0/c0", "m-1/s0/c1", "m-1/s0/c2"), ids(children(sections.get(0), "chunks")));
        // A single child is a list of one and is numbered like any other, so the shape does not depend on the data.
        assertEquals(List.of("m-1/s1/c0"), ids(children(sections.get(1), "chunks")));
        assertEquals("/sections#1/chunks#0",
                query("q", "{!term f=id}m-1/s1/c0", "fl", "id,_nest_path_").get(0).getFieldValue("_nest_path_"));
        // An empty array and a null one attach nothing.
        assertFalse(sections.get(2).containsKey("chunks"));
        assertFalse(sections.get(3).containsKey("chunks"));
        // Field names start over in a child: the heading of a section is "heading", not "sections.heading".
        assertEquals("heading of m-1/s0", sections.get(0).getFieldValue("heading"));
        assertFalse(manual.containsKey("sections.heading"));
    }

    @Test
    public void parallelImportAndMergeKeepTheBlocksAndNestedKnnWorks() throws Exception {
        final Random random = new Random(42);
        final List<GenericRecord> manuals = new ArrayList<>();
        final List<String> orderOf43 = new ArrayList<>();
        double[] target = null;
        long children = 0;
        for (int m = 0; m < 300; m++) {
            final List<GenericRecord> sections = new ArrayList<>();
            for (int s = 0; s < 1 + m % 4; s++) {
                final List<GenericRecord> chunks = new ArrayList<>();
                for (int c = 0; c < 1 + (m + s) % 5; c++) {
                    final String id = "m-" + m + "/s" + s + "/c" + c;
                    final double[] vector = random.doubles(DIMENSION, -1, 1).toArray();
                    chunks.add(chunk(id, m == 42 && s == 1 && c == 2 ? "the needle" : "hay", vector));
                    if (m == 77 && s == 0 && c == 0) {
                        target = vector;
                    }
                    if (m == 43) {
                        orderOf43.add(id);
                    }
                    children++;
                }
                sections.add(section("m-" + m + "/s" + s, chunks.toArray(GenericRecord[]::new)));
                children++;
            }
            manuals.add(manual("m-" + m, sections.toArray(GenericRecord[]::new)));
        }
        // Two files, so that two reader threads feed four indexer threads.
        final List<String> files = List.of(
                avro(manuals.subList(0, 150).toArray(GenericRecord[]::new)),
                avro(manuals.subList(150, 300).toArray(GenericRecord[]::new)));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 4, true, NESTED);

        assertEquals(300, importer.importFiles(files));
        importer.commit(true, true);

        assertEquals(children, importer.getChildDocuments());
        assertEquals(300 + children, count("*:*"));
        assertEquals(1, (int) core.withSearcher(s -> s.getIndexReader().leaves().size()));
        assertEquals(List.of("m-42"), ids(query("q", "{!parent which=$roots}text:needle", "roots", ROOTS)));

        final List<String> chunksOf43 = new ArrayList<>();
        // The names of the nested fields have to be in fl ("fl=id,[child]" alone returns no children), and the
        // transformer returns 10 children unless told otherwise.
        final SolrDocument manual43 = query("q", "{!term f=id}m-43", "fl", "id,sections,chunks,[child limit=-1]").get(0);
        for (final SolrDocument section : children(manual43, "sections")) {
            chunksOf43.addAll(ids(children(section, "chunks")));
        }
        assertEquals(orderOf43, chunksOf43);

        // kNN over the vectors of the grandchildren, one hit per root (Solr 10.1 nested vector search).
        final String vector = Arrays.toString(target);
        for (final String field : List.of("vector", "vector_sq")) {
            final List<String> nearest = ids(query("q", "{!parent which=$roots score=max v=$knn}",
                    "knn", "{!knn f=" + field + " topK=10 childrenOf=$roots}" + vector, "roots", ROOTS, "rows", "20"));
            assertEquals(field, "m-77", nearest.get(0));
            assertEquals(field, 10, Set.copyOf(nearest).size());
        }
        // ... restricted by a condition on the roots.
        final SolrDocumentList odd = query("q", "{!parent which=$roots score=max v=$knn}",
                "knn", "{!knn f=vector topK=5 childrenOf=$roots parents.preFilter=$only}" + vector,
                "only", "kind:odd", "roots", ROOTS, "fl", "id,kind");
        assertEquals("m-77", odd.get(0).getFieldValue("id"));
        assertTrue(odd.stream().allMatch(d -> "odd".equals(d.getFieldValue("kind"))));
        final SolrDocumentList even = query("q", "{!parent which=$roots score=max v=$knn}",
                "knn", "{!knn f=vector topK=5 childrenOf=$roots parents.preFilter=$only}" + vector,
                "only", "kind:even", "roots", ROOTS, "fl", "id,kind");
        assertEquals(5, even.size());
        assertTrue(even.stream().allMatch(d -> "even".equals(d.getFieldValue("kind"))));
    }

    @Test
    public void invalidChildFailsTheImportByDefault() throws IOException {
        final String file = avro(manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "ok", 1, 0, 0))));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 1, true, NESTED);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> importer.importFiles(List.of(file)));
        assertTrue(e.getMessage(), e.getMessage().contains("invalid record"));
        // Solr names the child document that was rejected.
        assertTrue(e.getMessage(), e.getMessage().contains("m-1/s0/c0"));
    }

    @Test
    public void invalidChildSkipsTheWholeBlockUnderSkipPolicy() throws Exception {
        final String file = avro(
                manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "ok"))),
                // one chunk with a vector of 3 dimensions among valid ones
                manual("m-bad", section("m-bad/s0", chunk("m-bad/s0/c0", "ok")),
                        section("m-bad/s1", chunk("m-bad/s1/c0", "ok"), chunk("m-bad/s1/c1", "bad", 1, 0, 0))),
                manual("m-3", section("m-3/s0", chunk("m-3/s0/c0", "ok"))));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.SKIP, 2, true, NESTED);

        assertEquals(2, importer.importFiles(List.of(file)));
        importer.commit(false, true);

        assertEquals(1, importer.getSkipped());
        assertEquals(4, importer.getChildDocuments());
        assertEquals(0, count("{!term f=_root_}m-bad"));
        assertEquals(6, count("*:*"));
    }

    @Test
    public void repeatedRootKeyReplacesTheWholeBlock() throws Exception {
        final String file = avro(
                manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "old")), section("m-1/s1", chunk("m-1/s1/c0", "old")),
                        section("m-1/s2", chunk("m-1/s2/c0", "old"))),
                manual("m-2", section("m-2/s0", chunk("m-2/s0/c0", "other"))),
                manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "new"))));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 1, true, NESTED);

        assertEquals(3, importer.importFiles(List.of(file)));
        importer.commit(false, true);

        // The later m-1 (root, one section, one chunk) is all that is left of m-1.
        assertEquals(3, count("{!term f=_root_}m-1"));
        assertEquals(0, count("{!term f=id}m-1/s2"));
        assertEquals(0, count("text:old"));
        assertEquals(2, count(ROOTS));
    }

    @Test
    public void withoutDedupBothBlocksAreKept() throws Exception {
        final String file = avro(
                manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "old")), section("m-1/s1")),
                manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "new"))));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 1, false, NESTED);

        importer.importFiles(List.of(file));
        importer.commit(false, true);

        assertEquals(4 + 3, count("{!term f=_root_}m-1"));
    }

    @Test
    public void withoutNestedFieldsTheRecordsAreFlattened() throws Exception {
        final String file = avro(manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "a")), section("m-1/s1")));
        final IndexImporter importer = new IndexImporter(core, new ModifiableSolrParams(),
                new IndexImporter.Options(IndexImporter.InvalidRecordPolicy.FAIL, 1, true), true);

        assertEquals(1, importer.importFiles(List.of(file)));
        importer.commit(false, true);

        assertEquals(0, importer.getChildDocuments());
        assertEquals(1, count("*:*"));
        final SolrDocument manual = query("q", "{!term f=id}m-1", "fl", "*,[child]").get(0);
        assertEquals(List.of("heading of m-1/s0", "heading of m-1/s1"), List.copyOf(manual.getFieldValues("sections.heading")));
        assertFalse(manual.containsKey("sections"));
    }

    @Test
    public void onlyTheNamedLevelIsNested() throws Exception {
        // "sections.chunks" is not named: the chunks are flattened into their section (no such fields in the schema).
        final String file = avro(manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "a"), chunk("m-1/s0/c1", "b"))));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 1, true, Set.of("sections"));

        importer.importFiles(List.of(file));
        importer.commit(false, true);

        assertEquals(1, importer.getChildDocuments());
        assertEquals(2, count("*:*"));
    }

    @Test
    public void childWithoutKeyGetsOneFromSolr() throws Exception {
        final String file = avro(manual("m-1", section(null, chunk(null, "a"), chunk(null, "b"))));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 1, true, NESTED);

        importer.importFiles(List.of(file));
        importer.commit(false, true);

        assertEquals(List.of("m-1", "m-1/sections#0", "m-1/sections#0/chunks#0", "m-1/sections#0/chunks#1"),
                ids(query("q", "{!term f=_root_}m-1", "sort", "id asc")));
    }

    @Test
    public void doubleVectorsAreAcceptedByBothVectorFieldTypes() throws Exception {
        final Schema flat = SchemaBuilder.record("Flat").fields()
                .requiredString("id")
                .name("vector").type().array().items().doubleType().noDefault()
                .name("vector_sq").type().array().items().doubleType().noDefault()
                .endRecord();
        final List<GenericRecord> records = new ArrayList<>();
        for (final double[] vector : new double[][] {{1, 0, 0, 0}, {0, 1, 0, 0}, {0, 0, 1, 0}}) {
            final GenericRecord record = new GenericData.Record(flat);
            record.put("id", "v" + records.size());
            record.put("vector", boxed(vector));
            record.put("vector_sq", boxed(vector));
            records.add(record);
        }
        final IndexImporter importer = new IndexImporter(core, new ModifiableSolrParams(),
                new IndexImporter.Options(IndexImporter.InvalidRecordPolicy.FAIL, 1, true), true);

        assertEquals(3, importer.importFiles(List.of(avro(flat, records.toArray(GenericRecord[]::new)))));
        importer.commit(false, true);

        assertEquals(List.of("v1"), ids(query("q", "{!knn f=vector topK=1}[0.1, 0.9, 0.0, 0.0]")));
        assertEquals(List.of("v2"), ids(query("q", "{!knn f=vector_sq topK=1}[0.0, 0.1, 0.9, 0.0]")));
    }

    @Test
    public void schemaWithoutRootFieldIsRejectedUpFront() {
        try (SolrCore items = container.getCore("items")) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> new IndexImporter(items, new ModifiableSolrParams(), options(IndexImporter.InvalidRecordPolicy.SKIP, 1, true, NESTED), true));
            assertTrue(e.getMessage(), e.getMessage().contains("_root_"));
        }
    }

    @Test
    public void nestedFieldThatIsNoArrayOfRecordsFailsBeforeAnyRecordIsRead() throws IOException {
        final String file = avro(manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "a"))));
        for (final int threads : new int[] {1, 3}) {
            // misspelled: the chunks would be flattened without notice, and nothing fails under SKIP
            final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.SKIP, threads, true, Set.of("sections", "section.chunks"));

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> importer.importFiles(List.of(file)));
            assertTrue(e.getMessage(), e.getMessage().contains("section.chunks"));
            assertEquals(0, importer.getSkipped());
        }
    }

    @Test
    public void handlerTakesNestedFieldsAndReportsChildDocuments() throws Exception {
        final String file = avro(
                manual("m-1", section("m-1/s0", chunk("m-1/s0/c0", "hay"))),
                manual("m-2", section("m-2/s0", chunk("m-2/s0/c0", "needle"), chunk("m-2/s0/c1", "hay"))));
        final ModifiableSolrParams params = new ModifiableSolrParams();
        params.set("path", file);
        params.set("nestedFields", "sections, sections.chunks");
        params.set("bufferMB", "8");
        final SolrQueryResponse response = new SolrQueryResponse();
        try (SolrQueryRequest request = new SolrQueryRequestBase(core, params)) {
            core.getRequestHandler("/import/avro").handleRequest(request, response);
        }

        assertNull(response.getException());
        final NamedList<Object> values = response.getValues();
        assertEquals(2L, values.get("documents"));
        assertEquals(5L, values.get("childDocuments"));
        assertEquals(List.of("m-2"), ids(query("q", "{!parent which=$roots}text:needle", "roots", ROOTS)));
    }

    @Test
    public void invalidRecordIsAbbreviatedInTheErrorMessage() throws IOException {
        // A record with child documents can be megabytes long; the message must not carry all of it.
        final String file = avro(manual("m-1",
                section("m-1/s0", chunk("m-1/s0/c0", "x".repeat(200_000)), chunk("m-1/s0/c1", "bad", 1, 0, 0))));
        final IndexImporter importer = importer(IndexImporter.InvalidRecordPolicy.FAIL, 1, true, NESTED);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> importer.importFiles(List.of(file)));
        assertTrue(e.getMessage().contains("\"id\": \"m-1\""));
        assertTrue(e.getMessage().contains("characters in all"));
        assertTrue("length " + e.getMessage().length(), e.getMessage().length() < 10_000);
    }

    @Test
    public void bufferSmallerThanAnyRecordStillImportsEverything() throws Exception {
        final List<GenericRecord> manuals = new ArrayList<>();
        for (int m = 0; m < 200; m++) {
            manuals.add(manual("m-" + m, section("m-" + m + "/s0", chunk("m-" + m + "/s0/c0", "text " + m))));
        }
        final List<String> files = List.of(
                avro(manuals.subList(0, 100).toArray(GenericRecord[]::new)),
                avro(manuals.subList(100, 200).toArray(GenericRecord[]::new)));
        // One byte: the budget is full as soon as anything is pending, so the batches pass one at a time.
        final IndexImporter importer = new IndexImporter(core, new ModifiableSolrParams(),
                new IndexImporter.Options(IndexImporter.InvalidRecordPolicy.FAIL, 4, true, NESTED, 1), true);

        assertEquals(200, importer.importFiles(files));
        importer.commit(false, true);

        assertEquals(200, count(ROOTS));
        assertEquals(600, count("*:*"));
    }

    private static IndexImporter importer(
            final IndexImporter.InvalidRecordPolicy policy,
            final int threads,
            final boolean dedup,
            final Set<String> nestedFields) {
        return new IndexImporter(core, new ModifiableSolrParams(), options(policy, threads, dedup, nestedFields), true);
    }

    private static IndexImporter.Options options(
            final IndexImporter.InvalidRecordPolicy policy,
            final int threads,
            final boolean dedup,
            final Set<String> nestedFields) {
        return new IndexImporter.Options(policy, threads, dedup, nestedFields, IndexImporter.Options.defaultBufferBytes());
    }

    private static SolrDocumentList query(final String... pairs) throws Exception {
        final ModifiableSolrParams params = new ModifiableSolrParams();
        for (int i = 0; i < pairs.length; i += 2) {
            params.set(pairs[i], pairs[i + 1]);
        }
        return solr.query(params).getResults();
    }

    private static long count(final String q) throws Exception {
        return query("q", q, "rows", "0").getNumFound();
    }

    private static List<String> ids(final Collection<SolrDocument> documents) {
        return documents.stream().map(d -> (String) d.getFieldValue("id")).toList();
    }

    /** The child documents under the key, which the [child] transformer returns as a list. */
    private static List<SolrDocument> children(final SolrDocument parent, final String key) {
        final Object value = parent.getFieldValue(key);
        assertTrue(key + " of " + parent.getFieldValue("id") + " is " + value, value instanceof Collection);
        final List<SolrDocument> children = new ArrayList<>();
        for (final Object child : (Collection<?>) value) {
            children.add((SolrDocument) child);
        }
        return children;
    }

    private static GenericRecord manual(final String id, final GenericRecord... sections) {
        final GenericRecord record = new GenericData.Record(MANUAL);
        record.put("id", id);
        record.put("title", "title of " + id);
        final String number = id.substring(id.indexOf('-') + 1);
        record.put("kind", number.chars().allMatch(Character::isDigit) && Integer.parseInt(number) % 2 == 0 ? "even" : "odd");
        record.put("sections", sections.length == 0 ? null : List.of(sections));
        return record;
    }

    private static GenericRecord section(final String id, final GenericRecord... chunks) {
        final GenericRecord record = new GenericData.Record(SECTION);
        record.put("id", id);
        record.put("heading", "heading of " + id);
        record.put("chunks", chunks.length == 0 ? null : List.of(chunks));
        return record;
    }

    /** A chunk with the vector in both vector fields; without a vector when none is given. */
    private static GenericRecord chunk(final String id, final String text, final double... vector) {
        final GenericRecord record = new GenericData.Record(CHUNK);
        record.put("id", id);
        record.put("text", text);
        record.put("page", 1L);
        if (vector.length > 0) {
            record.put("vector", boxed(vector));
            record.put("vector_sq", boxed(vector));
        }
        return record;
    }

    private static List<Double> boxed(final double[] vector) {
        return Arrays.stream(vector).boxed().toList();
    }

    private static String avro(final GenericRecord... records) throws IOException {
        return avro(MANUAL, records);
    }

    private static String avro(final Schema schema, final GenericRecord... records) throws IOException {
        final File file = TEMP.newFile("manuals-" + System.nanoTime() + ".avro");
        try (DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(schema))) {
            writer.create(schema, file);
            for (final GenericRecord record : records) {
                writer.append(record);
            }
        }
        return file.getAbsolutePath();
    }

}
