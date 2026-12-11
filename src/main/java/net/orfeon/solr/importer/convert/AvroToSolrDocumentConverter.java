package net.orfeon.solr.importer.convert;

import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.SolrInputField;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Converts Avro records into SolrInputDocuments.
 *
 * Field naming: nested records are flattened into the document, their fields named "parent.child";
 * arrays become multi-valued fields (an array of records yields one multi-valued field per leaf).
 * Null values (and null elements of arrays) are omitted, so a document without a value for a field
 * simply has no such field in the index.
 * When a collection of field names is given, only leaf fields whose (dotted) name is in it are emitted;
 * this is used to restrict output to fields that exist in the Solr schema. Nested records are always
 * descended into.
 *
 * Child documents: an array of records whose path is named in the set of nested fields is not flattened.
 * Each of its records becomes a Solr child document, attached to the enclosing document under the field's name
 * (Solr's labelled child documents; the update chain's NestedUpdateProcessor fills _root_ and _nest_path_ from
 * them). A path is the dotted chain of Avro field names from the top-level record, e.g. "sections" and
 * "sections.chunks". Field names start over inside a child document: a field "text" of a record of
 * "sections.chunks" is the field "text" of that child document, and the field-name filter is applied to that
 * name. A null or empty array attaches nothing. Arrays that are not named stay flattened.
 */
public final class AvroToSolrDocumentConverter {

    private static final DateTimeFormatter TIME_FORMAT = DateTimeFormatter.ISO_LOCAL_TIME;
    private static final Conversions.DecimalConversion DECIMAL = new Conversions.DecimalConversion();

    private AvroToSolrDocumentConverter() {
    }

    public static SolrInputDocument convert(final GenericRecord record) {
        return convert(record, null);
    }

    public static SolrInputDocument convert(final GenericRecord record, final Collection<String> fieldNames) {
        return convert(record, fieldNames, Set.of());
    }

    /**
     * @param fieldNames   names of the leaf fields to emit; null for all
     * @param nestedFields paths of the arrays of records to turn into child documents; empty to flatten everything
     */
    public static SolrInputDocument convert(
            final GenericRecord record,
            final Collection<String> fieldNames,
            final Set<String> nestedFields) {

        final SolrInputDocument doc = new SolrInputDocument();
        addRecord(doc, record, null, "", fieldNames, nestedFields);
        return doc;
    }

    /**
     * Number of Solr documents the document stands for: itself plus its child documents at every level.
     */
    public static int documentCount(final SolrInputDocument doc) {
        int count = 1;
        for (final SolrInputField field : doc) {
            // Children are always attached as a collection (see addChildren).
            if (field.getValue() instanceof Collection<?> values) {
                for (final Object value : values) {
                    if (!(value instanceof SolrInputDocument child)) {
                        break;
                    }
                    count += documentCount(child);
                }
            }
        }
        return count;
    }

    /**
     * Checks that every nested field is an array of records in the schema and throws an IllegalArgumentException
     * naming those that are not (a misspelled path would otherwise be flattened without notice).
     */
    public static void checkNestedFields(final Schema schema, final Set<String> nestedFields) {
        final Set<String> invalid = new TreeSet<>();
        for (final String path : nestedFields) {
            if (!isArrayOfRecords(schema, path)) {
                invalid.add(path);
            }
        }
        if (!invalid.isEmpty()) {
            throw new IllegalArgumentException("nested fields " + invalid + " are not arrays of records in the Avro schema "
                    + schema.getFullName());
        }
    }

    private static boolean isArrayOfRecords(final Schema root, final String path) {
        Schema schema = root;
        boolean array = false;
        for (final String name : path.split("\\.", -1)) {
            if (schema.getType() != Schema.Type.RECORD) {
                return false;
            }
            final Schema.Field field = schema.getField(name);
            if (field == null) {
                return false;
            }
            // Arrays on the way are looked through, as the converter does when it flattens them.
            schema = AvroSchemas.unnestUnion(field.schema());
            array = false;
            while (schema.getType() == Schema.Type.ARRAY) {
                schema = AvroSchemas.unnestUnion(schema.getElementType());
                array = true;
            }
        }
        return array && schema.getType() == Schema.Type.RECORD;
    }

    /**
     * @param parentName name prefix of the fields inside the document being built; null at its top level
     * @param docPath    path of the child document being built, "" for the top-level document
     */
    private static void addRecord(
            final SolrInputDocument doc,
            final GenericRecord record,
            final String parentName,
            final String docPath,
            final Collection<String> fieldNames,
            final Set<String> nestedFields) {

        for (final Schema.Field field : record.getSchema().getFields()) {
            final Object value = record.get(field.pos());
            if (value == null) {
                continue;
            }
            final String name = parentName == null ? field.name() : parentName + "." + field.name();
            addValue(doc, name, docPath, AvroSchemas.unnestUnion(field.schema()), value, fieldNames, nestedFields);
        }
    }

    private static void addValue(
            final SolrInputDocument doc,
            final String name,
            final String docPath,
            final Schema schema,
            final Object value,
            final Collection<String> fieldNames,
            final Set<String> nestedFields) {

        switch (schema.getType()) {
            case RECORD -> addRecord(doc, (GenericRecord) value, name, docPath, fieldNames, nestedFields);
            case ARRAY -> {
                final Schema elementSchema = AvroSchemas.unnestUnion(schema.getElementType());
                if (elementSchema.getType() == Schema.Type.RECORD && !nestedFields.isEmpty()) {
                    final String path = docPath.isEmpty() ? name : docPath + "." + name;
                    if (nestedFields.contains(path)) {
                        addChildren(doc, name, path, (Collection<?>) value, fieldNames, nestedFields);
                        return;
                    }
                }
                for (final Object element : (Collection<?>) value) {
                    if (element != null) {
                        addValue(doc, name, docPath, elementSchema, element, fieldNames, nestedFields);
                    }
                }
            }
            case MAP, NULL, UNION -> {
                // Maps have no natural Solr field representation; unions were unnested by the caller.
            }
            default -> {
                // The field-name filter applies to leaf fields only, so nested records are always descended into.
                if (fieldNames == null || fieldNames.contains(name)) {
                    doc.addField(name, toSolrValue(schema, value));
                }
            }
        }
    }

    /**
     * Attaches the records as child documents of doc under the name.
     * The value is always a list, also for a single child: Solr numbers the children of a list in _nest_path_
     * ("/sections#0") and returns them as a list from the [child] transformer, whereas a lone document value gets
     * no number ("/sections#") and comes back as a single document, so the shape would depend on the data.
     */
    @SuppressWarnings("unchecked")
    private static void addChildren(
            final SolrInputDocument doc,
            final String name,
            final String path,
            final Collection<?> records,
            final Collection<String> fieldNames,
            final Set<String> nestedFields) {

        final List<SolrInputDocument> children = new ArrayList<>(records.size());
        for (final Object record : records) {
            if (record != null) {
                final SolrInputDocument child = new SolrInputDocument();
                addRecord(child, (GenericRecord) record, null, path, fieldNames, nestedFields);
                children.add(child);
            }
        }
        if (children.isEmpty()) {
            return;
        }
        // The name comes up again when the array sits inside a flattened array of records.
        final SolrInputField existing = doc.getField(name);
        if (existing == null) {
            doc.setField(name, children);
        } else {
            ((Collection<Object>) existing.getValue()).addAll(children);
        }
    }

    /**
     * Converts a scalar Avro value to the Java type Solr expects for the matching field type.
     * Logical date and timestamp types become java.util.Date (UTC); time types become ISO local time strings;
     * decimal (BigQuery NUMERIC/BIGNUMERIC) becomes java.math.BigDecimal, which Solr's numeric and string
     * field types accept.
     */
    static Object toSolrValue(final Schema schema, final Object value) {
        final LogicalType logicalType = schema.getLogicalType();
        return switch (schema.getType()) {
            case BOOLEAN, FLOAT, DOUBLE -> value;
            case ENUM, STRING -> value.toString();
            case FIXED -> {
                if (logicalType instanceof LogicalTypes.Decimal) {
                    yield DECIMAL.fromFixed((GenericData.Fixed) value, schema, logicalType);
                }
                yield ((GenericData.Fixed) value).bytes();
            }
            case BYTES -> {
                if (logicalType instanceof LogicalTypes.Decimal) {
                    yield DECIMAL.fromBytes((ByteBuffer) value, schema, logicalType);
                }
                yield toBytes((ByteBuffer) value);
            }
            case INT -> {
                final int intValue = (Integer) value;
                if (LogicalTypes.date().equals(logicalType)) {
                    yield Date.from(LocalDate.ofEpochDay(intValue).atStartOfDay().toInstant(ZoneOffset.UTC));
                }
                if (LogicalTypes.timeMillis().equals(logicalType)) {
                    yield LocalTime.ofNanoOfDay(intValue * 1_000_000L).format(TIME_FORMAT);
                }
                yield intValue;
            }
            case LONG -> {
                final long longValue = (Long) value;
                if (LogicalTypes.timestampMillis().equals(logicalType)) {
                    yield new Date(longValue);
                }
                if (LogicalTypes.timestampMicros().equals(logicalType)) {
                    yield new Date(longValue / 1000L);
                }
                if (LogicalTypes.timeMicros().equals(logicalType)) {
                    yield LocalTime.ofNanoOfDay(longValue * 1_000L).format(TIME_FORMAT);
                }
                yield longValue;
            }
            default -> throw new IllegalArgumentException("not a scalar schema: " + schema);
        };
    }

    private static byte[] toBytes(final ByteBuffer buffer) {
        final ByteBuffer duplicate = buffer.duplicate();
        final byte[] bytes = new byte[duplicate.remaining()];
        duplicate.get(bytes);
        return bytes;
    }

}
