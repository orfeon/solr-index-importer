package net.orfeon.solr.importer.source;

import org.apache.avro.Schema;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

/**
 * Reads an Avro container file record by record without loading the whole file into memory.
 */
public class AvroRecordReader implements RecordReader {

    private final CountingInputStream input;
    private final DataFileStream<GenericRecord> stream;

    public AvroRecordReader(final InputStream input) throws IOException {
        this.input = new CountingInputStream(input);
        this.stream = new DataFileStream<>(this.input, new GenericDatumReader<>());
    }

    @Override
    public Schema getSchema() {
        return stream.getSchema();
    }

    @Override
    public long getBytesRead() {
        return input.count;
    }

    @Override
    public boolean hasNext() {
        return stream.hasNext();
    }

    @Override
    public GenericRecord next() {
        return stream.next();
    }

    @Override
    public void close() throws IOException {
        stream.close();
    }

    /**
     * Counts the bytes handed to the Avro decoder. Used by the one thread that reads the records.
     */
    private static final class CountingInputStream extends FilterInputStream {

        private long count;

        CountingInputStream(final InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            final int value = in.read();
            if (value >= 0) {
                count++;
            }
            return value;
        }

        @Override
        public int read(final byte[] buffer, final int offset, final int length) throws IOException {
            final int read = in.read(buffer, offset, length);
            if (read > 0) {
                count += read;
            }
            return read;
        }

        @Override
        public long skip(final long n) throws IOException {
            final long skipped = in.skip(n);
            count += skipped;
            return skipped;
        }

        @Override
        public boolean markSupported() {
            return false;
        }
    }

}
