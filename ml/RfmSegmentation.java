import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.spark.ml.Pipeline;
import org.apache.spark.ml.PipelineModel;
import org.apache.spark.ml.PipelineStage;
import org.apache.spark.ml.clustering.KMeans;
import org.apache.spark.ml.evaluation.ClusteringEvaluator;
import org.apache.spark.ml.feature.StandardScaler;
import org.apache.spark.ml.feature.VectorAssembler;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

/**
 * RFM 用户分群：R=最近行为距参考日天数，F=购买次数，M=购买次数代理值。
 */
public class RfmSegmentation {
    private static final int CLUSTER_COUNT = 4;
    private static final long RANDOM_SEED = 42L;

    public static void main(String[] args) throws Exception {
        String hdfsRoot = System.getenv().getOrDefault(
                "TAOBAO_HDFS_ROOT",
                "hdfs://localhost:9000/user/" + System.getProperty("user.name") + "/hadoop-lab/taobao");
        String inputPath = args.length > 0 ? args[0] : hdfsRoot + "/ods/events.csv";
        String outputFile = args.length > 1
                ? args[1]
                : Paths.get(System.getProperty("user.dir"), "output", "rfm_segments.json").toString();
        String modelPath = args.length > 2 ? args[2] : hdfsRoot + "/models/kmeans-rfm";
        String usersOutputFile = args.length > 3
                ? args[3]
                : Paths.get(System.getProperty("user.dir"), "output", "rfm_users.tsv").toString();

        SparkSession spark = SparkSession.builder()
                .appName("TaobaoRfmSegmentation")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        StructType schema = new StructType()
                .add("user_id", DataTypes.LongType)
                .add("item_id", DataTypes.LongType)
                .add("category_id", DataTypes.LongType)
                .add("behavior_type", DataTypes.StringType)
                .add("ts", DataTypes.LongType);

        Dataset<Row> events = spark.read()
                .option("header", "false")
                .schema(schema)
                .csv(inputPath);
        long referenceTs = events.agg(max("ts")).head().getLong(0) + 86_400L;

        Dataset<Row> rfm = events.groupBy("user_id")
                .agg(
                        max("ts").as("last_ts"),
                        sum(when(col("behavior_type").equalTo("buy"), 1).otherwise(0)).as("frequency"),
                        countDistinct(
                                when(col("behavior_type").equalTo("buy"), col("item_id"))
                        ).as("monetary")
                )
                .withColumn(
                        "recency_days",
                        round(lit(referenceTs).minus(col("last_ts")).divide(86_400.0), 4)
                )
                .withColumn("log_frequency", log1p(col("frequency")))
                .withColumn("log_monetary", log1p(col("monetary")))
                .select(
                        "user_id",
                        "recency_days",
                        "frequency",
                        "monetary",
                        "log_frequency",
                        "log_monetary"
                );

        VectorAssembler assembler = new VectorAssembler()
                .setInputCols(new String[]{"recency_days", "log_frequency", "log_monetary"})
                .setOutputCol("features");
        StandardScaler scaler = new StandardScaler()
                .setInputCol("features")
                .setOutputCol("scaled_features")
                .setWithMean(true)
                .setWithStd(true);
        KMeans kmeans = new KMeans()
                .setK(CLUSTER_COUNT)
                .setSeed(RANDOM_SEED)
                .setMaxIter(30)
                .setFeaturesCol("scaled_features")
                .setPredictionCol("cluster_id");

        Pipeline pipeline = new Pipeline()
                .setStages(new PipelineStage[]{assembler, scaler, kmeans});
        PipelineModel model = pipeline.fit(rfm);
        Dataset<Row> predicted = model.transform(rfm);

        double silhouette = new ClusteringEvaluator()
                .setFeaturesCol("scaled_features")
                .setPredictionCol("cluster_id")
                .setMetricName("silhouette")
                .setDistanceMeasure("squaredEuclidean")
                .evaluate(predicted);

        List<Row> clusterRows = predicted.groupBy("cluster_id")
                .agg(
                        count("*").as("users"),
                        avg("recency_days").as("avg_recency"),
                        avg("frequency").as("avg_frequency"),
                        avg("monetary").as("avg_monetary")
                )
                .collectAsList();
        List<Segment> segments = labelSegments(clusterRows);
        Map<Integer, String> segmentNames = new HashMap<>();
        for (Segment segment : segments) {
            segmentNames.put(segment.clusterId, segment.name);
        }

        long totalUsers = rfm.count();
        List<Row> sampleRows = new ArrayList<>();
        for (Segment segment : segments) {
            List<Row> sample = predicted
                    .filter(col("cluster_id").equalTo(segment.clusterId))
                    .select("user_id", "recency_days", "frequency", "monetary", "cluster_id")
                    .orderBy(rand(RANDOM_SEED))
                    .limit(100)
                    .collectAsList();
            sampleRows.addAll(sample);
        }
        List<Row> allUserRows = predicted
                .select("user_id", "recency_days", "frequency", "monetary", "cluster_id")
                .orderBy(desc("frequency"), asc("recency_days"), asc("user_id"))
                .collectAsList();

        String json = toJson(
                totalUsers,
                silhouette,
                segments,
                sampleRows,
                segmentNames
        );
        writeFile(Paths.get(outputFile), json);
        writeUserTsv(Paths.get(usersOutputFile), allUserRows, segmentNames);
        model.write().overwrite().save(modelPath);

        System.out.printf(
                Locale.ROOT,
                "users=%d silhouette=%.4f segments=%d%n",
                totalUsers,
                silhouette,
                segments.size()
        );
        for (Segment segment : segments) {
            System.out.printf(
                    Locale.ROOT,
                    "%s users=%d avgR=%.2f avgF=%.2f avgM=%.2f%n",
                    segment.name,
                    segment.users,
                    segment.avgRecency,
                    segment.avgFrequency,
                    segment.avgMonetary
            );
        }
        System.out.println("model=" + modelPath);
        System.out.println("output=" + outputFile);
        System.out.println("users_output=" + usersOutputFile);
        spark.stop();
    }

    private static List<Segment> labelSegments(List<Row> rows) {
        double minRecency = rows.stream().mapToDouble(row -> row.getDouble(2)).min().orElse(0);
        double maxRecency = rows.stream().mapToDouble(row -> row.getDouble(2)).max().orElse(1);
        double maxFrequency = rows.stream().mapToDouble(row -> row.getDouble(3)).max().orElse(1);
        double maxMonetary = rows.stream().mapToDouble(row -> row.getDouble(4)).max().orElse(1);
        List<Segment> segments = new ArrayList<>();
        for (Row row : rows) {
            Segment segment = new Segment();
            segment.clusterId = row.getInt(0);
            segment.users = row.getLong(1);
            segment.avgRecency = row.getDouble(2);
            segment.avgFrequency = row.getDouble(3);
            segment.avgMonetary = row.getDouble(4);
            double recencyScore = (maxRecency - segment.avgRecency)
                    / Math.max(maxRecency - minRecency, 1e-9);
            segment.health = recencyScore
                    + segment.avgFrequency / Math.max(maxFrequency, 1e-9)
                    + segment.avgMonetary / Math.max(maxMonetary, 1e-9);
            segments.add(segment);
        }
        segments.sort(Comparator.comparingDouble((Segment row) -> row.health).reversed());
        String[] names = {"高价值用户", "活跃用户", "潜力用户", "流失风险用户"};
        for (int index = 0; index < segments.size(); index++) {
            segments.get(index).name = names[Math.min(index, names.length - 1)];
        }
        return segments;
    }

    private static String toJson(
            long totalUsers,
            double silhouette,
            List<Segment> segments,
            List<Row> sampleRows,
            Map<Integer, String> segmentNames
    ) {
        StringBuilder json = new StringBuilder(128 * 1024);
        json.append('{');
        json.append("\"generated_at\":\"")
                .append(LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")))
                .append("\",");
        json.append("\"algorithm\":\"KMeans\",\"k\":")
                .append(CLUSTER_COUNT)
                .append(",\"users\":")
                .append(totalUsers)
                .append(",\"silhouette\":")
                .append(number(silhouette))
                .append(",\"features\":[\"recency_days\",\"log_frequency\",\"log_monetary\"],");
        json.append("\"segments\":[");
        for (int index = 0; index < segments.size(); index++) {
            Segment segment = segments.get(index);
            if (index > 0) {
                json.append(',');
            }
            json.append('{')
                    .append("\"cluster_id\":").append(segment.clusterId).append(',')
                    .append("\"name\":\"").append(segment.name).append("\",")
                    .append("\"users\":").append(segment.users).append(',')
                    .append("\"share\":").append(number(segment.users * 1.0 / totalUsers)).append(',')
                    .append("\"avg_recency_days\":").append(number(segment.avgRecency)).append(',')
                    .append("\"avg_frequency\":").append(number(segment.avgFrequency)).append(',')
                    .append("\"avg_monetary\":").append(number(segment.avgMonetary))
                    .append('}');
        }
        json.append("],\"sample_users\":[");
        for (int index = 0; index < sampleRows.size(); index++) {
            Row row = sampleRows.get(index);
            if (index > 0) {
                json.append(',');
            }
            int clusterId = row.getInt(4);
            json.append('{')
                    .append("\"user_id\":").append(row.getLong(0)).append(',')
                    .append("\"recency_days\":").append(number(row.getDouble(1))).append(',')
                    .append("\"frequency\":").append(row.getLong(2)).append(',')
                    .append("\"monetary\":").append(row.getLong(3)).append(',')
                    .append("\"cluster_id\":").append(clusterId).append(',')
                    .append("\"segment\":\"").append(segmentNames.get(clusterId)).append('"')
                    .append('}');
        }
        json.append("]}");
        return json.toString();
    }

    private static String number(double value) {
        return String.format(Locale.ROOT, "%.4f", value);
    }

    private static void writeUserTsv(
            Path path,
            List<Row> rows,
            Map<Integer, String> segmentNames
    ) throws IOException {
        StringBuilder tsv = new StringBuilder(3 * 1024 * 1024);
        tsv.append("user_id\trecency_days\tfrequency\tmonetary\tcluster_id\tsegment\n");
        for (Row row : rows) {
            int clusterId = row.getInt(4);
            tsv.append(row.getLong(0)).append('\t')
                    .append(number(row.getDouble(1))).append('\t')
                    .append(row.getLong(2)).append('\t')
                    .append(row.getLong(3)).append('\t')
                    .append(clusterId).append('\t')
                    .append(segmentNames.get(clusterId)).append('\n');
        }
        writeFile(path, tsv.toString());
    }

    private static void writeFile(Path path, String content) throws IOException {
        Files.createDirectories(path.toAbsolutePath().getParent());
        Path temporary = Paths.get(path.toString() + ".tmp");
        Files.write(temporary, content.getBytes(StandardCharsets.UTF_8));
        Files.move(temporary, path, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    private static class Segment {
        private int clusterId;
        private String name;
        private long users;
        private double avgRecency;
        private double avgFrequency;
        private double avgMonetary;
        private double health;
    }
}
