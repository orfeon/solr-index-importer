package net.orfeon.solr.importer.cli;

import net.orfeon.solr.importer.index.IndexImporter;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.store.FSDirectory;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

/**
 * Runs the CLI import against the example "books" core (example/conf, Solr's default native lock) and the example
 * "manuals" core with child documents (example/nested), and checks the index it leaves behind after the container
 * has been shut down.
 */
public class AvroImportTest {

    private static final String SAMPLE = "example/data/books.avro";
    private static final int SAMPLE_RECORDS = 1000;
    private static final String NESTED_SAMPLE = "example/nested/data/manuals.avro";
    private static final int NESTED_SAMPLE_RECORDS = 100;
    private static final int NESTED_SAMPLE_CHILDREN = 1474;

    @Rule
    public final TemporaryFolder temp = new TemporaryFolder();

    private final IndexImporter.Options options = new IndexImporter.Options(IndexImporter.InvalidRecordPolicy.FAIL, 4, true);

    @Test
    public void importReplacesTheIndexWithOneMergedSegment() throws IOException {
        final Path home = booksHome();
        final Path core = home.resolve("books");

        assertEquals(SAMPLE_RECORDS, AvroImport.run(home, "books", SAMPLE, options, null));
        assertIndex(core.resolve("data/index"));

        // A second run replaces the documents instead of adding to them.
        assertEquals(SAMPLE_RECORDS, AvroImport.run(home, "books", SAMPLE, options, ""));
        assertIndex(core.resolve("data/index"));
        assertFalse(Files.exists(core.resolve("data/tlog")));
    }

    @Test
    public void failedImportLeavesTheCommittedIndexUntouched() throws IOException {
        final Path home = booksHome();
        assertEquals(SAMPLE_RECORDS, AvroImport.run(home, "books", SAMPLE, options, null));

        // The second run deletes everything and adds some documents before the broken file fails it. Closing the
        // core must not commit that state (Lucene's IndexWriter commits on close).
        final Path data = temp.newFolder("data").toPath();
        Files.copy(Path.of(SAMPLE), data.resolve("books.avro"));
        Files.write(data.resolve("broken.avro"), new byte[] {1, 2, 3, 4});
        assertThrows(IOException.class, () -> AvroImport.run(home, "books", data.toString(), options, null));

        assertIndex(home.resolve("books/data/index"));
    }

    @Test
    public void twoCoresOfOneSolrHomeAreBuiltByTwoRuns() throws IOException {
        // What an image with several cores needs: one run per core against the same Solr home. The second core has
        // child documents (nested fields are a setting of the run, so they can differ per core).
        final Path home = booksHome();
        addCore(home, "manuals", "example/nested/conf");
        final IndexImporter.Options nested = new IndexImporter.Options(IndexImporter.InvalidRecordPolicy.FAIL, 4, true,
                Set.of("sections", "sections.chunks"), IndexImporter.Options.defaultBufferBytes());

        assertEquals(SAMPLE_RECORDS, AvroImport.run(home, "books", SAMPLE, options, null));
        // The return value counts records, i.e. root documents; the index also holds their child documents.
        assertEquals(NESTED_SAMPLE_RECORDS, AvroImport.run(home, "manuals", NESTED_SAMPLE, nested, null));

        assertIndex(home.resolve("books/data/index"));
        assertIndex(home.resolve("manuals/data/index"), NESTED_SAMPLE_RECORDS + NESTED_SAMPLE_CHILDREN);
    }

    private Path booksHome() throws IOException {
        final Path home = temp.newFolder("solr-home").toPath();
        Files.copy(Path.of("docker/solr.xml"), home.resolve("solr.xml"));
        addCore(home, "books", "example/conf");
        return home;
    }

    private static void addCore(final Path home, final String name, final String conf) throws IOException {
        final Path core = Files.createDirectories(home.resolve(name));
        Files.writeString(core.resolve("core.properties"), "name=" + name + "\n");
        copyTree(Path.of(conf), core.resolve("conf"));
    }

    private static void assertIndex(final Path indexDir) throws IOException {
        assertIndex(indexDir, SAMPLE_RECORDS);
    }

    private static void assertIndex(final Path indexDir, final int documents) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(FSDirectory.open(indexDir))) {
            assertEquals(documents, reader.numDocs());
            assertEquals(documents, reader.maxDoc());
            assertEquals(1, reader.leaves().size());
        }
    }

    private static void copyTree(final Path from, final Path to) throws IOException {
        try (Stream<Path> paths = Files.walk(from)) {
            for (final Path path : paths.toList()) {
                final Path target = to.resolve(from.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(path, target);
                }
            }
        }
    }

}
