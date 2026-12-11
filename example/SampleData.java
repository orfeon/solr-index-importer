import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;

import java.io.File;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Generates the fictitious sample data sets. Deterministic (fixed seeds), so re-running it reproduces the same
 * records (the files differ in the random sync marker Avro puts into each file it writes).
 *
 * Run with the importer jar on the classpath (Avro is bundled in it; Avro needs slf4j-api at runtime):
 *
 *   java -cp "target/solr-index-importer-0.1-full.jar:$HOME/.m2/repository/org/slf4j/slf4j-api/2.0.20/slf4j-api-2.0.20.jar" example/SampleData.java
 *
 * Without arguments it writes example/data/books.avro: a catalog of 1,000 made-up books from made-up publishers.
 * Optional arguments: the output file and the record count.
 * For example "example/SampleData.java build/data/books.avro 500000" produces a larger file for throughput measurements.
 *
 * With "manuals" as the first argument it writes example/nested/data/manuals.avro: 100 made-up product manuals,
 * each with sections, each section with chunks of text that carry a vector (two levels of nested arrays, to be
 * imported as child documents with IMPORT_NESTED_FIELDS=sections,sections.chunks). The vectors are random numbers
 * around one centre per section heading, not the output of an embedding model.
 * Optional arguments after "manuals": the output file, the number of manuals, the vector dimension (default 8),
 * the characters per chunk (default 120) and the average number of child documents per manual (default 15).
 * Every 2,500 manuals one of them (number 1000, 3500, ...) is 50 times that large. For example
 * "example/SampleData.java manuals build/data/manuals.avro 5000 512 900 60" produces about 300,000 child documents
 * with 512-dimensional vectors, among them two manuals of about 3,000 child documents, for memory measurements.
 */
public class SampleData {

    static final int COUNT = 1000;

    static final String[] TOPICS = {"検索エンジン", "分散システム", "データベース", "機械学習", "ストリーム処理", "コンパイラ",
            "ネットワーク", "暗号技術", "関数型プログラミング", "オペレーティングシステム", "統計モデリング", "グラフ理論"};
    static final String[] PREFIXES = {"はじめての", "実践", "詳解", "入門", "図解", "徹底理解", "現場で使う", "ゼロから学ぶ"};
    static final String[] SUFFIXES = {"", " 第2版", " 実装編", " 設計編", " 演習問題集"};
    static final String[] CATEGORIES = {"programming", "infrastructure", "data", "theory", "security"};
    static final String[] PUBLISHERS = {"架空技術出版", "サンプル書房", "ダミー社", "例示出版", "仮想メディア"};
    static final String[] SURNAMES = {"架空", "仮名", "例示", "試験", "見本", "模擬", "仮想", "設例"};
    static final String[] GIVEN_NAMES = {"太郎", "花子", "一郎", "美咲", "健", "さくら", "翔", "葵"};
    static final String[] TAGS = {"初心者向け", "中級者向け", "上級者向け", "演習付き", "サンプルコード付き", "理論", "実践"};

    static final Schema SCHEMA = SchemaBuilder.record("Book").namespace("example").fields()
            .requiredString("id")
            .requiredString("title")
            .requiredString("author")
            .requiredString("publisher")
            .requiredString("category")
            .requiredLong("price")
            .name("published").type(LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG))).noDefault()
            .name("tags").type().array().items().stringType().noDefault()
            .optionalString("description")
            .endRecord();

    public static void main(final String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("manuals")) {
            manuals(args);
            return;
        }
        final File out = new File(args.length > 0 ? args[0] : "example/data/books.avro");
        final int count = args.length > 1 ? Integer.parseInt(args[1]) : COUNT;
        out.getParentFile().mkdirs();
        final Random random = new Random(20260912L);
        try (final DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(SCHEMA))) {
            writer.setCodec(CodecFactory.snappyCodec());
            writer.create(SCHEMA, out);
            for (int i = 1; i <= count; i++) {
                final String topic = pick(random, TOPICS);
                final GenericRecord record = new GenericData.Record(SCHEMA);
                record.put("id", String.format("B%06d", i));
                record.put("title", pick(random, PREFIXES) + topic + pick(random, SUFFIXES));
                record.put("author", pick(random, SURNAMES) + " " + pick(random, GIVEN_NAMES));
                record.put("publisher", pick(random, PUBLISHERS));
                record.put("category", pick(random, CATEGORIES));
                record.put("price", 1800L + 200L * random.nextInt(20));
                record.put("published", LocalDate.of(2015 + random.nextInt(11), 1 + random.nextInt(12), 1 + random.nextInt(28))
                        .atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli());
                record.put("tags", tags(random));
                record.put("description", random.nextInt(10) == 0 ? null
                        : topic + "の基礎から応用までを架空の事例で解説するサンプル書籍です。");
                writer.append(record);
            }
        }
        System.out.println("wrote " + count + " records to " + out);
    }

    // ---- manuals: two levels of nested arrays -----------------------------------------------------------------

    static final String[] PRODUCTS = {"架空ルーター AR-100", "サンプル複合機 SP-20", "ダミー掃除機 DC-7", "例示カメラ EX-5",
            "仮想スピーカー VS-3", "見本プロジェクター MP-40", "模擬洗濯機 MW-9", "試験用モニター TM-27"};
    static final String[] HEADINGS = {"はじめに", "安全上のご注意", "設置", "初期設定", "基本操作", "ネットワーク接続",
            "お手入れ", "トラブルシューティング", "仕様", "保証とサポート"};
    static final String[] WORDS = {"本体", "電源", "ボタン", "ランプ", "ケーブル", "設定", "画面", "メニュー", "接続", "確認",
            "点滅", "点灯", "再起動", "初期化", "更新", "ネットワーク", "無線", "有線", "パスワード", "アカウント", "登録", "解除",
            "交換", "清掃", "フィルター", "カバー", "トレイ", "用紙", "インク", "レンズ", "音量", "明るさ", "解像度", "入力", "出力",
            "端子", "アダプター", "バッテリー", "充電", "省電力", "タイマー", "予約", "履歴", "通知", "エラー", "番号", "症状",
            "原因", "対処", "手順", "注意", "警告", "禁止", "推奨", "付属品", "別売り", "保証", "修理", "窓口", "型番"};
    static final String[] PARTICLES = {"を", "が", "の", "に", "で", "と", "から", "まで", "は", "も"};
    static final String[] ENDINGS = {"します。", "してください。", "できます。", "を確認します。", "が必要です。", "の場合があります。"};

    static final Schema CHUNK = SchemaBuilder.record("Chunk").namespace("example").fields()
            .requiredString("id")
            .requiredString("text")
            .requiredLong("page")
            // An array of double, as BigQuery exports FLOAT64 arrays.
            .name("embedding").type().array().items().doubleType().noDefault()
            .endRecord();
    static final Schema SECTION = SchemaBuilder.record("Section").namespace("example").fields()
            .requiredString("id")
            .requiredString("heading")
            .requiredLong("level")
            .requiredLong("page_start")
            .name("chunks").type().array().items(CHUNK).noDefault()
            .endRecord();
    static final Schema MANUAL = SchemaBuilder.record("Manual").namespace("example").fields()
            .requiredString("id")
            .requiredString("title")
            .requiredString("product")
            .name("published").type(LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG))).noDefault()
            .name("sections").type().array().items(SECTION).noDefault()
            .endRecord();

    static void manuals(final String[] args) throws Exception {
        final File out = new File(args.length > 1 ? args[1] : "example/nested/data/manuals.avro");
        final int count = args.length > 2 ? Integer.parseInt(args[2]) : 100;
        final int dimension = args.length > 3 ? Integer.parseInt(args[3]) : 8;
        final int chunkChars = args.length > 4 ? Integer.parseInt(args[4]) : 120;
        final int children = args.length > 5 ? Integer.parseInt(args[5]) : 15;
        // children = sections * (1 + chunks per section), with about as many chunks per section as its square root
        final int chunksPerSection = Math.max(1, (int) Math.round(Math.sqrt(children)));
        final int sectionsPerManual = Math.max(1, (int) Math.round(children / (chunksPerSection + 1.0)));

        out.getParentFile().mkdirs();
        final Random random = new Random(20261211L);
        long written = 0;
        try (final DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(MANUAL))) {
            writer.setCodec(CodecFactory.snappyCodec());
            writer.create(MANUAL, out);
            for (int i = 1; i <= count; i++) {
                final String id = String.format("M%06d", i);
                final String product = pick(random, PRODUCTS);
                final boolean large = i % 2500 == 1000;
                final int sectionCount = large ? sectionsPerManual * 50 : around(random, sectionsPerManual);
                final List<GenericRecord> sections = new ArrayList<>(sectionCount);
                long page = 1;
                for (int s = 0; s < sectionCount; s++) {
                    final int heading = s < HEADINGS.length ? s : random.nextInt(HEADINGS.length);
                    final GenericRecord section = new GenericData.Record(SECTION);
                    section.put("id", id + "/s" + s);
                    section.put("heading", HEADINGS[heading]);
                    section.put("level", 1L + random.nextInt(2));
                    section.put("page_start", page);
                    final int chunkCount = around(random, chunksPerSection);
                    final List<GenericRecord> chunks = new ArrayList<>(chunkCount);
                    for (int c = 0; c < chunkCount; c++) {
                        final GenericRecord chunk = new GenericData.Record(CHUNK);
                        chunk.put("id", id + "/s" + s + "/c" + c);
                        chunk.put("text", text(random, product, HEADINGS[heading], chunkChars));
                        chunk.put("page", page);
                        chunk.put("embedding", embedding(random, heading, dimension));
                        chunks.add(chunk);
                        page += random.nextInt(2);
                    }
                    section.put("chunks", chunks);
                    sections.add(section);
                    written += 1 + chunkCount;
                    page++;
                }
                final GenericRecord manual = new GenericData.Record(MANUAL);
                manual.put("id", id);
                manual.put("title", product + " 取扱説明書");
                manual.put("product", product);
                manual.put("published", LocalDate.of(2018 + random.nextInt(8), 1 + random.nextInt(12), 1 + random.nextInt(28))
                        .atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli());
                manual.put("sections", sections);
                writer.append(manual);
            }
        }
        System.out.println("wrote " + count + " manuals with " + written + " child documents to " + out);
    }

    /** A count between half and one and a half times the mean, at least 1. */
    static int around(final Random random, final int mean) {
        return Math.max(1, (int) Math.round(mean * (0.5 + random.nextDouble())));
    }

    /** Made-up sentences of words drawn at random, so that the text compresses about as much as prose does. */
    static String text(final Random random, final String product, final String heading, final int chars) {
        final StringBuilder text = new StringBuilder(chars + 32);
        text.append(product).append("の").append(heading).append("について説明します。");
        while (text.length() < chars) {
            final int words = 2 + random.nextInt(4);
            for (int w = 0; w < words; w++) {
                text.append(pick(random, WORDS)).append(w < words - 1 ? pick(random, PARTICLES) : "");
            }
            text.append(pick(random, ENDINGS));
        }
        return text.toString();
    }

    /** A random vector near the centre of its heading: chunks of sections with the same heading are neighbours. */
    static List<Double> embedding(final Random random, final int heading, final int dimension) {
        final List<Double> vector = new ArrayList<>(dimension);
        for (int d = 0; d < dimension; d++) {
            vector.add((d % HEADINGS.length == heading ? 1.0 : 0.0) + 0.3 * random.nextGaussian());
        }
        return vector;
    }

    static String pick(final Random random, final String[] values) {
        return values[random.nextInt(values.length)];
    }

    static List<String> tags(final Random random) {
        final List<String> tags = new ArrayList<>();
        final int count = 1 + random.nextInt(3);
        while (tags.size() < count) {
            final String tag = pick(random, TAGS);
            if (!tags.contains(tag)) {
                tags.add(tag);
            }
        }
        return tags;
    }

}
