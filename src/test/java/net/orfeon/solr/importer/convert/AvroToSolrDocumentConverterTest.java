package net.orfeon.solr.importer.convert;

import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.solr.common.SolrInputDocument;
import org.junit.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class AvroToSolrDocumentConverterTest {

    private static final Schema CHILD = SchemaBuilder.record("child").fields()
            .requiredString("name")
            .optionalInt("age")
            .endRecord();

    private static final Schema SCHEMA = SchemaBuilder.record("doc").fields()
            .requiredString("id")
            .optionalString("title")
            .optionalLong("count")
            .name("date").type(LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT))).noDefault()
            .name("ts").type().optional().type(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)))
            .name("tags").type().array().items().stringType().noDefault()
            .name("nullableTags").type().optional().array().items().nullable().stringType()
            .name("payload").type().optional().bytesType()
            .name("price").type().optional().type(LogicalTypes.decimal(38, 9).addToSchema(Schema.create(Schema.Type.BYTES)))
            .name("child").type().optional().type(CHILD)
            .name("children").type().array().items(CHILD).noDefault()
            .endRecord();

    @Test
    public void nullFieldsAreOmittedInsteadOfDefaulted() {
        final GenericRecord record = base();
        record.put("title", null);
        record.put("count", null);
        record.put("ts", null);
        record.put("nullableTags", null);
        record.put("payload", null);
        record.put("child", null);

        final SolrInputDocument doc = AvroToSolrDocumentConverter.convert(record);

        assertEquals("1", doc.getFieldValue("id"));
        assertFalse(doc.containsKey("title"));
        assertFalse(doc.containsKey("count"));
        assertFalse(doc.containsKey("ts"));
        assertFalse(doc.containsKey("nullableTags"));
        assertFalse(doc.containsKey("payload"));
        assertFalse(doc.containsKey("child"));
        assertFalse(doc.containsKey("child.name"));
        assertNull(doc.getChildDocuments());
    }

    @Test
    public void scalarsAndLogicalTypesAreConverted() {
        final GenericRecord record = base();
        record.put("title", "hello");
        record.put("count", 7L);
        record.put("ts", 1_700_000_000_000_000L);
        record.put("payload", ByteBuffer.wrap(new byte[]{1, 2, 3}));
        // BigQuery NUMERIC 12.34 exported as decimal(38, 9): unscaled 12340000000 in two's complement.
        record.put("price", ByteBuffer.wrap(new BigDecimal("12.340000000").unscaledValue().toByteArray()));

        final SolrInputDocument doc = AvroToSolrDocumentConverter.convert(record);

        assertEquals(new BigDecimal("12.340000000"), doc.getFieldValue("price"));
        assertEquals("hello", doc.getFieldValue("title"));
        assertEquals(7L, doc.getFieldValue("count"));
        assertEquals(new Date(19_000L * 24 * 60 * 60 * 1000), doc.getFieldValue("date"));
        assertEquals(new Date(1_700_000_000_000L), doc.getFieldValue("ts"));
        assertArrayEquals(new byte[]{1, 2, 3}, (byte[]) doc.getFieldValue("payload"));
    }

    @Test
    public void arraysBecomeMultiValuedFieldsAndSkipNullElements() {
        final GenericRecord record = base();
        record.put("tags", List.of("a", "b"));
        record.put("nullableTags", Arrays.asList("x", null, "y"));

        final SolrInputDocument doc = AvroToSolrDocumentConverter.convert(record);

        assertEquals(List.of("a", "b"), List.copyOf(doc.getFieldValues("tags")));
        assertEquals(List.of("x", "y"), List.copyOf(doc.getFieldValues("nullableTags")));
    }

    @Test
    public void nestedRecordsAreFlattenedWithDottedNames() {
        final GenericRecord record = base();
        record.put("child", child("c", 3));
        record.put("children", List.of(child("d", null), child("e", 5)));

        final SolrInputDocument doc = AvroToSolrDocumentConverter.convert(record);

        // Unless the array is named as a nested field, nesting is expressed by field names only.
        assertNull(doc.getChildDocuments());
        assertEquals("c", doc.getFieldValue("child.name"));
        assertEquals(3, doc.getFieldValue("child.age"));
        assertEquals(List.of("d", "e"), List.copyOf(doc.getFieldValues("children.name")));
        assertEquals(List.of(5), List.copyOf(doc.getFieldValues("children.age")));
    }

    @Test
    public void fieldNamesRestrictOutputToSchemaFields() {
        final GenericRecord record = base();
        record.put("title", "hello");
        record.put("count", 7L);
        record.put("child", child("c", 3));

        final SolrInputDocument doc = AvroToSolrDocumentConverter.convert(record, Set.of("id", "count", "child.name"));

        assertTrue(doc.containsKey("id"));
        assertTrue(doc.containsKey("count"));
        assertFalse(doc.containsKey("title"));
        assertTrue(doc.containsKey("child.name"));
        assertFalse(doc.containsKey("child.age"));
    }

    private static final Schema CHUNK = SchemaBuilder.record("chunk").fields()
            .requiredString("text")
            .name("vector").type().optional().array().items().doubleType()
            .endRecord();
    private static final Schema SECTION = SchemaBuilder.record("section").fields()
            .requiredString("heading")
            .name("chunks").type().optional().array().items().nullable().type(CHUNK)
            .name("notes").type().optional().array().items().stringType()
            .endRecord();
    private static final Schema BOOK = SchemaBuilder.record("book").fields()
            .requiredString("id")
            .name("sections").type().optional().array().items(SECTION)
            .name("cover").type().optional().type(CHUNK)
            .endRecord();

    @Test
    public void namedArraysOfRecordsBecomeChildDocuments() {
        final GenericRecord book = book("b1",
                section("one", chunk("a", 0.5, 1.5), null, chunk("b")),
                section("two", chunk("c")));
        ((GenericRecord) ((List<?>) book.get("sections")).get(0)).put("notes", List.of("n1", "n2"));

        final SolrInputDocument doc = AvroToSolrDocumentConverter.convert(book, null, Set.of("sections", "sections.chunks"));

        assertEquals(Set.of("id", "sections"), Set.copyOf(doc.getFieldNames()));
        final List<SolrInputDocument> sections = children(doc, "sections");
        assertEquals(2, sections.size());
        // Field names start over in a child document; arrays that are not named are multi-valued fields as before.
        assertEquals("one", sections.get(0).getFieldValue("heading"));
        assertEquals(List.of("n1", "n2"), List.copyOf(sections.get(0).getFieldValues("notes")));
        final List<SolrInputDocument> chunks = children(sections.get(0), "chunks");
        assertEquals(2, chunks.size());
        assertEquals("a", chunks.get(0).getFieldValue("text"));
        assertEquals(List.of(0.5, 1.5), List.copyOf(chunks.get(0).getFieldValues("vector")));
        assertEquals("b", chunks.get(1).getFieldValue("text"));
        // A single child is a list of one as well.
        assertEquals(1, children(sections.get(1), "chunks").size());
        assertEquals(6, AvroToSolrDocumentConverter.documentCount(doc));
        assertNull(doc.getChildDocuments());
    }

    @Test
    public void nullAndEmptyNestedArraysAttachNothing() {
        final GenericRecord withNull = book("b1");
        withNull.put("sections", null);
        final GenericRecord emptySection = section("one");
        emptySection.put("chunks", Arrays.asList((Object) null));

        final SolrInputDocument none = AvroToSolrDocumentConverter.convert(withNull, null, Set.of("sections", "sections.chunks"));
        final SolrInputDocument empty = AvroToSolrDocumentConverter.convert(book("b2"), null, Set.of("sections"));
        final SolrInputDocument onlyNulls = AvroToSolrDocumentConverter.convert(book("b3", emptySection), null, Set.of("sections", "sections.chunks"));

        assertFalse(none.containsKey("sections"));
        assertFalse(empty.containsKey("sections"));
        assertFalse(children(onlyNulls, "sections").get(0).containsKey("chunks"));
        assertEquals(1, AvroToSolrDocumentConverter.documentCount(none));
        assertEquals(2, AvroToSolrDocumentConverter.documentCount(onlyNulls));
    }

    @Test
    public void fieldNamesFilterAppliesToTheNamesInsideAChild() {
        final GenericRecord book = book("b1", section("one", chunk("a", 0.5)));

        final SolrInputDocument doc = AvroToSolrDocumentConverter.convert(
                book, Set.of("id", "text", "sections.heading"), Set.of("sections", "sections.chunks"));

        final SolrInputDocument section = children(doc, "sections").get(0);
        // "sections.heading" is the name of the flattened field; in the child document the field is "heading".
        assertFalse(section.containsKey("heading"));
        assertFalse(section.containsKey("sections.heading"));
        final SolrInputDocument chunk = children(section, "chunks").get(0);
        assertEquals(Set.of("text"), Set.copyOf(chunk.getFieldNames()));
    }

    @Test
    public void nestedArrayInsideAFlattenedArrayIsAttachedUnderItsDottedName() {
        final GenericRecord book = book("b1", section("one", chunk("a"), chunk("b")), section("two", chunk("c")));

        final SolrInputDocument doc = AvroToSolrDocumentConverter.convert(book, null, Set.of("sections.chunks"));

        assertEquals(List.of("one", "two"), List.copyOf(doc.getFieldValues("sections.heading")));
        final List<SolrInputDocument> chunks = children(doc, "sections.chunks");
        assertEquals(List.of("a", "b", "c"), chunks.stream().map(c -> c.getFieldValue("text")).toList());
        assertEquals(4, AvroToSolrDocumentConverter.documentCount(doc));
    }

    @Test
    public void nestedFieldsMustBeArraysOfRecords() {
        AvroToSolrDocumentConverter.checkNestedFields(BOOK, Set.of());
        AvroToSolrDocumentConverter.checkNestedFields(BOOK, Set.of("sections", "sections.chunks"));
        AvroToSolrDocumentConverter.checkNestedFields(BOOK, Set.of("sections.chunks"));

        for (final String path : List.of("section", "sections.chunk", "sections.notes", "sections.heading", "cover", "id.x", "sections.chunks.vector")) {
            final IllegalArgumentException e = assertThrows(path, IllegalArgumentException.class,
                    () -> AvroToSolrDocumentConverter.checkNestedFields(BOOK, Set.of("sections", path)));
            assertTrue(e.getMessage(), e.getMessage().contains("[" + path + "]"));
        }
    }

    /** The child documents under the name; they must have been attached as one collection. */
    private static List<SolrInputDocument> children(final SolrInputDocument doc, final String name) {
        final Object value = doc.getField(name).getValue();
        assertTrue(name + " is " + value, value instanceof Collection);
        return ((Collection<?>) value).stream().map(SolrInputDocument.class::cast).toList();
    }

    private static GenericRecord book(final String id, final GenericRecord... sections) {
        final GenericRecord record = new GenericData.Record(BOOK);
        record.put("id", id);
        record.put("sections", List.of(sections));
        return record;
    }

    private static GenericRecord section(final String heading, final GenericRecord... chunks) {
        final GenericRecord record = new GenericData.Record(SECTION);
        record.put("heading", heading);
        record.put("chunks", Arrays.asList(chunks));
        return record;
    }

    private static GenericRecord chunk(final String text, final Double... vector) {
        final GenericRecord record = new GenericData.Record(CHUNK);
        record.put("text", text);
        record.put("vector", vector.length == 0 ? null : List.of(vector));
        return record;
    }

    private static GenericRecord base() {
        final GenericRecord record = new GenericData.Record(SCHEMA);
        record.put("id", "1");
        record.put("date", 19_000);
        record.put("tags", List.of());
        record.put("children", List.of());
        return record;
    }

    private static GenericRecord child(final String name, final Integer age) {
        final GenericRecord record = new GenericData.Record(CHILD);
        record.put("name", name);
        record.put("age", age);
        return record;
    }

}
