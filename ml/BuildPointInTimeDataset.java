import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

/**
 * Creates leak-free prediction examples.
 *
 * Each session contributes one observation after its first three events.
 * Features use only those first three events; the label is whether a purchase
 * occurs later in the same 30-minute session.
 */
public class BuildPointInTimeDataset {
    private static final int PREFIX_EVENTS = 8;
    private static final long SESSION_GAP_SECONDS = 30 * 60;

    public static void main(String[] args) {
        String hdfsRoot = System.getenv().getOrDefault(
                "TAOBAO_HDFS_ROOT",
                "hdfs://localhost:9000/user/" + System.getProperty("user.name") + "/hadoop-lab/taobao");
        String inputPath = args.length > 0 ? args[0] : hdfsRoot + "/ods/events.csv";
        String outputPath = args.length > 1 ? args[1] : hdfsRoot + "/ml/point_in_time";

        SparkSession spark = SparkSession.builder()
                .appName("TaobaoPointInTimeDataset")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        spark.conf().set("spark.sql.shuffle.partitions", "8");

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

        WindowSpec userOrder = Window
                .partitionBy("user_id")
                .orderBy(col("ts").asc(), col("item_id").asc());
        Dataset<Row> sequenced = events
                .withColumn("previous_ts", lag(col("ts"), 1).over(userOrder))
                .withColumn(
                        "new_session",
                        when(
                                col("previous_ts").isNull()
                                        .or(col("ts").minus(col("previous_ts")).gt(SESSION_GAP_SECONDS)),
                                lit(1)
                        ).otherwise(lit(0))
                )
                .withColumn(
                        "session_no",
                        sum(col("new_session")).over(userOrder.rowsBetween(
                                Window.unboundedPreceding(), Window.currentRow()
                        ))
                );

        WindowSpec sessionOrder = Window
                .partitionBy("user_id", "session_no")
                .orderBy(col("ts").asc(), col("item_id").asc());
        Dataset<Row> withSequence = sequenced.withColumn(
                "event_seq",
                row_number().over(sessionOrder)
        );

        Dataset<Row> prefix = withSequence
                .filter(col("event_seq").leq(PREFIX_EVENTS))
                .groupBy("user_id", "session_no")
                .agg(
                        min(col("ts")).as("session_start_ts"),
                        max(col("ts")).as("prediction_ts"),
                        count(lit(1)).as("prefix_event_count"),
                        sum(when(col("behavior_type").equalTo("pv"), 1).otherwise(0)).as("view_cnt"),
                        sum(when(col("behavior_type").equalTo("cart"), 1).otherwise(0)).as("cart_cnt"),
                        sum(when(col("behavior_type").equalTo("fav"), 1).otherwise(0)).as("fav_cnt"),
                        sum(when(col("behavior_type").equalTo("buy"), 1).otherwise(0)).as("prefix_buy_cnt"),
                        countDistinct("item_id").as("unique_items"),
                        countDistinct("category_id").as("cat_cnt")
                );

        Dataset<Row> future = withSequence
                .groupBy("user_id", "session_no")
                .agg(
                        max(
                                when(
                                        col("event_seq").gt(PREFIX_EVENTS)
                                                .and(col("behavior_type").equalTo("buy")),
                                        lit(1)
                                ).otherwise(lit(0))
                        ).as("label"),
                        sum(
                                when(col("event_seq").gt(PREFIX_EVENTS), lit(1)).otherwise(lit(0))
                        ).as("future_event_count"),
                        max(col("ts")).as("session_end_ts")
                );

        Dataset<Row> fullSessionStats = withSequence
                .groupBy("user_id", "session_no")
                .agg(
                        min(col("ts")).as("history_start_ts"),
                        sum(when(col("behavior_type").equalTo("pv"), 1).otherwise(0))
                                .as("session_pv_cnt"),
                        sum(when(col("behavior_type").equalTo("cart"), 1).otherwise(0))
                                .as("session_cart_cnt"),
                        sum(when(col("behavior_type").equalTo("buy"), 1).otherwise(0))
                                .as("session_buy_cnt")
                );
        WindowSpec historyWindow = Window
                .partitionBy("user_id")
                .orderBy(col("history_start_ts").asc())
                .rowsBetween(Window.unboundedPreceding(), -1L);
        Dataset<Row> history = fullSessionStats
                .withColumn(
                        "prior_session_count",
                        coalesce(count(col("session_no")).over(historyWindow), lit(0))
                )
                .withColumn(
                        "prior_buy_cnt",
                        coalesce(sum(col("session_buy_cnt")).over(historyWindow), lit(0))
                )
                .withColumn(
                        "prior_cart_cnt",
                        coalesce(sum(col("session_cart_cnt")).over(historyWindow), lit(0))
                )
                .withColumn(
                        "prior_view_cnt",
                        coalesce(sum(col("session_pv_cnt")).over(historyWindow), lit(0))
                )
                .withColumn(
                        "prior_buy_rate",
                        round(
                                col("prior_buy_cnt").divide(
                                        greatest(col("prior_session_count"), lit(1))
                                ),
                                4
                        )
                )
                .select(
                        "user_id",
                        "session_no",
                        "prior_session_count",
                        "prior_buy_cnt",
                        "prior_cart_cnt",
                        "prior_view_cnt",
                        "prior_buy_rate"
                );

        Dataset<Row> dataset = prefix
                .join(future, new String[]{"user_id", "session_no"}, "inner")
                .join(history, new String[]{"user_id", "session_no"}, "left")
                .na().fill(0L, new String[]{
                        "prior_session_count",
                        "prior_buy_cnt",
                        "prior_cart_cnt",
                        "prior_view_cnt"
                })
                .na().fill(0.0, new String[]{"prior_buy_rate"})
                .filter(col("prefix_event_count").equalTo(PREFIX_EVENTS))
                .filter(col("prefix_buy_cnt").equalTo(0))
                .withColumn(
                        "duration_sec",
                        col("prediction_ts").minus(col("session_start_ts"))
                )
                .withColumn(
                        "start_hour",
                        hour(from_unixtime(col("session_start_ts")))
                )
                .withColumn(
                        "weekday",
                        dayofweek(from_unixtime(col("session_start_ts")))
                )
                .withColumn(
                        "cart_view_ratio",
                        round(
                                col("cart_cnt").divide(greatest(col("view_cnt"), lit(1))),
                                4
                        )
                )
                .withColumn(
                        "fav_view_ratio",
                        round(
                                col("fav_cnt").divide(greatest(col("view_cnt"), lit(1))),
                                4
                        )
                )
                .withColumn(
                        "view_per_item",
                        round(
                                col("view_cnt").divide(greatest(col("unique_items"), lit(1))),
                                4
                        )
                )
                .withColumn("label", col("label").cast(DataTypes.DoubleType))
                .filter(col("prediction_ts").geq(unix_timestamp(lit("2017-11-25 00:00:00"))))
                .filter(col("prediction_ts").lt(unix_timestamp(lit("2017-12-04 00:00:00"))))
                .withColumn(
                        "dataset_split",
                        when(
                                col("prediction_ts").lt(unix_timestamp(lit("2017-12-02 00:00:00"))),
                                lit("train")
                        ).otherwise(lit("test"))
                );

        dataset.cache();
        long total = dataset.count();
        long trainCount = dataset.filter(col("dataset_split").equalTo("train")).count();
        long testCount = total - trainCount;
        long positive = dataset.filter(col("label").equalTo(1.0)).count();
        long trainPositive = dataset
                .filter(col("dataset_split").equalTo("train").and(col("label").equalTo(1.0)))
                .count();
        long testPositive = positive - trainPositive;

        System.out.printf(
                "samples=%d train=%d test=%d positive=%d (%.2f%%)%n",
                total,
                trainCount,
                testCount,
                positive,
                positive * 100.0 / Math.max(total, 1)
        );
        System.out.printf(
                "train_positive=%d (%.2f%%) test_positive=%d (%.2f%%)%n",
                trainPositive,
                trainPositive * 100.0 / Math.max(trainCount, 1),
                testPositive,
                testPositive * 100.0 / Math.max(testCount, 1)
        );
        System.out.println("output=" + outputPath);

        dataset.write()
                .mode("overwrite")
                .partitionBy("dataset_split")
                .parquet(outputPath);
        spark.stop();
    }
}
