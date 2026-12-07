import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import org.apache.spark.ml.classification.GBTClassificationModel;
import org.apache.spark.ml.feature.VectorAssembler;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;
import static org.apache.spark.ml.functions.vector_to_array;

/**
 * 实时行为流：窗口指标 + 会话转化打分
 * 数据源: socket 9999（producer.py 发送 JSON 行）
 */
public class RealtimeJob {

    private static final String[] FEATURES = {
        "duration_sec", "view_cnt", "cart_cnt", "fav_cnt",
        "unique_items", "cat_cnt", "start_hour", "weekday",
        "cart_view_ratio", "fav_view_ratio", "view_per_item"
    };

    private static final List<String> HISTORY = new ArrayList<>();

    public static void main(String[] args) throws Exception {
        String hdfsRoot = System.getenv().getOrDefault(
                "TAOBAO_HDFS_ROOT",
                "hdfs://localhost:9000/user/" + System.getProperty("user.name") + "/hadoop-lab/taobao");
        String modelPath = args.length > 0 ? args[0]
                : hdfsRoot + "/models/gbt";
        String outDir = args.length > 1 ? args[1]
                : System.getProperty("user.dir");

        SparkSession spark = SparkSession.builder()
                .appName("TaobaoRealtime")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        GBTClassificationModel model = GBTClassificationModel.load(modelPath);

        StructType schema = new StructType()
                .add("user_id", "long")
                .add("item_id", "long")
                .add("category_id", "long")
                .add("behavior_type", "string")
                .add("ts", "long");

        Dataset<Row> stream = spark.readStream()
                .format("socket")
                .option("host", "localhost")
                .option("port", 9999)
                .load()
                .select(from_json(col("value"), schema).as("e"))
                .select("e.*");

        stream.writeStream()
                .foreachBatch((Dataset<Row> batch, Long batchId) -> {
                    if (batch.isEmpty()) {
                        return;
                    }
                    handleBatch(batch, model, outDir);
                })
                .trigger(Trigger.ProcessingTime("5 seconds"))
                .outputMode("append")
                .start()
                .awaitTermination();
    }

    private static void handleBatch(Dataset<Row> batch, GBTClassificationModel model, String outDir) {
        long events = batch.count();
        long users = batch.select("user_id").distinct().count();
        long pv = batch.filter(col("behavior_type").equalTo("pv")).count();
        long cart = batch.filter(col("behavior_type").equalTo("cart")).count();
        long fav = batch.filter(col("behavior_type").equalTo("fav")).count();
        long buy = batch.filter(col("behavior_type").equalTo("buy")).count();
        double cartRate = pv == 0 ? 0 : cart * 1.0 / pv;
        double buyRate = pv == 0 ? 0 : buy * 1.0 / pv;

        String time = new SimpleDateFormat("HH:mm:ss").format(new Date());
        String point = String.format("{\"t\":\"%s\",\"events\":%d,\"buy\":%d}", time, events, buy);
        HISTORY.add(point);
        while (HISTORY.size() > 40) {
            HISTORY.remove(0);
        }
        String metrics = String.format(
                "{\"updated\":\"%s\",\"events\":%d,\"users\":%d,\"pv\":%d,\"cart\":%d,"
                        + "\"fav\":%d,\"buy\":%d,\"cart_rate\":%.4f,\"buy_rate\":%.4f,\"history\":[%s]}",
                time, events, users, pv, cart, fav, buy, cartRate, buyRate,
                String.join(",", HISTORY));
        writeFile(Paths.get(outDir, "metrics.json"), metrics);

        Dataset<Row> agg = batch.groupBy("user_id").agg(
                count(when(col("behavior_type").equalTo("pv"), 1)).as("view_cnt"),
                count(when(col("behavior_type").equalTo("cart"), 1)).as("cart_cnt"),
                count(when(col("behavior_type").equalTo("fav"), 1)).as("fav_cnt"),
                min(col("ts")).as("start_ts"),
                max(col("ts")).as("end_ts"),
                countDistinct(col("item_id")).as("unique_items"),
                countDistinct(col("category_id")).as("cat_cnt")
        )
                .withColumn("duration_sec", col("end_ts").minus(col("start_ts")))
                .withColumn("start_hour", hour(to_timestamp(from_unixtime(col("start_ts")))))
                .withColumn("weekday", dayofweek(to_timestamp(from_unixtime(col("start_ts")))))
                .withColumn("cart_view_ratio", col("cart_cnt").divide(greatest(col("view_cnt"), lit(1L))))
                .withColumn("fav_view_ratio", col("fav_cnt").divide(greatest(col("view_cnt"), lit(1L))))
                .withColumn("view_per_item", col("view_cnt").divide(greatest(col("unique_items"), lit(1L))));

        VectorAssembler assembler = new VectorAssembler()
                .setInputCols(FEATURES)
                .setOutputCol("features");
        Dataset<Row> feats = assembler.transform(agg);
        Dataset<Row> scored = model.transform(feats)
                .withColumn("score", vector_to_array(col("probability"), "float64").getItem(1))
                .select("user_id", "score")
                .orderBy(col("score").desc())
                .limit(10);

        List<String> top = new ArrayList<>();
        for (Row r : scored.collectAsList()) {
            top.add(String.format("{\"user\":%d,\"score\":%.4f}", r.getLong(0), r.getDouble(1)));
        }
        String scores = String.format("{\"updated\":\"%s\",\"top\":[%s]}", time, String.join(",", top));
        writeFile(Paths.get(outDir, "scores.json"), scores);

        System.out.printf("[%s] batch events=%d users=%d cartRate=%.3f buyRate=%.3f topScore=%s%n",
                time, events, users, cartRate, buyRate, top.isEmpty() ? "-" : top.get(0));
    }

    private static void writeFile(Path path, String content) {
        try {
            Files.createDirectories(path.getParent());
            Path tmp = Paths.get(path.toString() + ".tmp");
            Files.write(tmp, content.getBytes(StandardCharsets.UTF_8));
            Files.move(tmp, path, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            System.err.println("write failed: " + e.getMessage());
        }
    }
}
