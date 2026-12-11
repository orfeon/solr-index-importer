package net.orfeon.solr.importer.source;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;

import java.io.Closeable;
import java.util.Iterator;

/**
 * Streams records out of a single data file.
 * Implementations exist per file format (currently Avro); the schema is exposed as an Avro schema
 * so that the rest of the importer stays format agnostic.
 */
public interface RecordReader extends Iterator<GenericRecord>, Closeable {

    Schema getSchema();

    /**
     * Number of bytes read from the file so far. Readers read ahead (a whole block at a time for Avro), so this
     * is not the position of the last record returned; it measures how much input the records returned so far
     * were decoded from, which is what the importer bounds the records it holds in memory by.
     */
    long getBytesRead();

}
