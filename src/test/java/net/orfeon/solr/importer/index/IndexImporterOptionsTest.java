package net.orfeon.solr.importer.index;

import org.junit.Test;

import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class IndexImporterOptionsTest {

    @Test
    public void invalidRecordPolicyDefaultsToFail() {
        assertEquals(IndexImporter.InvalidRecordPolicy.FAIL, IndexImporter.InvalidRecordPolicy.parse(null));
        assertEquals(IndexImporter.InvalidRecordPolicy.FAIL, IndexImporter.InvalidRecordPolicy.parse(" "));
        assertEquals(IndexImporter.InvalidRecordPolicy.SKIP, IndexImporter.InvalidRecordPolicy.parse(" skip "));
        assertThrows(IllegalArgumentException.class, () -> IndexImporter.InvalidRecordPolicy.parse("ignore"));
    }

    @Test
    public void threadsDefaultToAvailableProcessors() {
        assertEquals(Runtime.getRuntime().availableProcessors(), IndexImporter.Options.parseThreads(null));
        assertEquals(Runtime.getRuntime().availableProcessors(), IndexImporter.Options.parseThreads(""));
        assertEquals(4, IndexImporter.Options.parseThreads(" 4 "));
        assertThrows(NumberFormatException.class, () -> IndexImporter.Options.parseThreads("many"));
        assertThrows(IllegalArgumentException.class,
                () -> new IndexImporter.Options(IndexImporter.InvalidRecordPolicy.FAIL, 0, true));
    }

    @Test
    public void dedupDefaultsToTrue() {
        assertTrue(IndexImporter.Options.parseDedup(null));
        assertTrue(IndexImporter.Options.parseDedup(""));
        assertTrue(IndexImporter.Options.parseDedup("true"));
        assertFalse(IndexImporter.Options.parseDedup(" false "));
        assertFalse(IndexImporter.Options.parseDedup("FALSE"));
        assertThrows(IllegalArgumentException.class, () -> IndexImporter.Options.parseDedup("yes"));
        assertThrows(IllegalArgumentException.class, () -> IndexImporter.Options.parseDedup("1"));
        assertTrue(IndexImporter.Options.DEFAULT.dedup());
        assertEquals(IndexImporter.InvalidRecordPolicy.FAIL, IndexImporter.Options.DEFAULT.invalidRecordPolicy());
    }

    @Test
    public void nestedFieldsDefaultToNone() {
        assertEquals(Set.of(), IndexImporter.Options.DEFAULT.nestedFields());
        assertEquals(Set.of(), IndexImporter.Options.parseNestedFields(null));
        assertEquals(Set.of(), IndexImporter.Options.parseNestedFields(" , "));
        assertEquals(Set.of("sections", "sections.chunks"), IndexImporter.Options.parseNestedFields(" sections ,sections.chunks,"));
        for (final String path : new String[] {"sections.", ".chunks", "a..b", "a b", "a/b", "1a"}) {
            assertThrows(path, IllegalArgumentException.class, () -> new IndexImporter.Options(
                    IndexImporter.InvalidRecordPolicy.FAIL, 1, true, Set.of(path), 1024));
        }
        // Avro's Java library accepts letters and digits beyond ASCII in field names, so such paths are valid.
        final String unicode = "章.節_2";
        assertEquals(Set.of(unicode), new IndexImporter.Options(
                IndexImporter.InvalidRecordPolicy.FAIL, 1, true, Set.of(unicode), 1024).nestedFields());
    }

    @Test
    public void bufferDefaultsToAFractionOfTheHeap() {
        final long megabyte = 1024L * 1024L;
        assertEquals(Math.max(16 * megabyte, Runtime.getRuntime().maxMemory() / 16), IndexImporter.Options.defaultBufferBytes());
        assertEquals(IndexImporter.Options.defaultBufferBytes(), IndexImporter.Options.DEFAULT.bufferBytes());
        assertEquals(IndexImporter.Options.defaultBufferBytes(), IndexImporter.Options.parseBufferMegabytes(" "));
        assertEquals(64 * megabyte, IndexImporter.Options.parseBufferMegabytes(" 64 "));
        assertThrows(NumberFormatException.class, () -> IndexImporter.Options.parseBufferMegabytes("64m"));
        assertThrows(IllegalArgumentException.class, () -> IndexImporter.Options.parseBufferMegabytes("0"));
        assertThrows(IllegalArgumentException.class, () -> new IndexImporter.Options(
                IndexImporter.InvalidRecordPolicy.FAIL, 1, true, Set.of(), 0));
    }

    @Test
    public void byteBudgetAdmitsBatchesWhileLessThanItsCapacityIsPending() throws InterruptedException {
        final IndexImporter.ByteBudget budget = new IndexImporter.ByteBudget(100);
        assertTrue(budget.tryAcquire(60, 0));
        assertTrue(budget.tryAcquire(40, 0));
        // full: nothing is admitted until something is released, not even an empty batch
        assertFalse(budget.tryAcquire(1, 10));
        assertFalse(budget.tryAcquire(0, 10));
        budget.release(40);
        // below the capacity again: the next batch passes whatever its size (the bound is overshot by one batch),
        // so a batch larger than the whole budget is not starved by smaller ones
        assertTrue(budget.tryAcquire(500, 0));
        assertEquals(560, budget.used());
        assertFalse(budget.tryAcquire(1, 10));
        budget.release(60);
        assertFalse(budget.tryAcquire(1, 10));
        budget.release(500);
        assertEquals(0, budget.used());

        // a waiting thread is woken by a release
        assertTrue(budget.tryAcquire(100, 0));
        final Thread releaser = new Thread(() -> budget.release(100));
        releaser.start();
        assertTrue(budget.tryAcquire(100, 10_000));
        releaser.join();
    }

}
