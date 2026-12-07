import java.util.Arrays;

import org.apache.spark.ml.classification.GBTClassificationModel;
import org.apache.spark.ml.classification.GBTClassifier;
import org.apache.spark.ml.classification.LogisticRegression;
import org.apache.spark.ml.classification.LogisticRegressionModel;
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator;
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator;
import org.apache.spark.ml.feature.VectorAssembler;
import org.apache.spark.ml.linalg.Vector;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.when;
import static org.apache.spark.ml.functions.vector_to_array;

/**
 * 淘宝用户购买转化预测：逻辑回归 vs 梯度提升树
 */
public class TrainModel {

    private static final String[] FEATURES = {
        "duration_sec", "view_cnt", "cart_cnt", "fav_cnt",
        "unique_items", "cat_cnt", "start_hour", "weekday",
        "cart_view_ratio", "fav_view_ratio", "view_per_item"
    };

    public static void main(String[] args) throws Exception {
        String hdfsRoot = System.getenv().getOrDefault(
                "TAOBAO_HDFS_ROOT",
                "hdfs://localhost:9000/user/" + System.getProperty("user.name") + "/hadoop-lab/taobao");
        String datasetPath = args.length > 0 ? args[0]
                : hdfsRoot + "/ml/sessions";
        String modelBase = args.length > 1 ? args[1]
                : hdfsRoot + "/models";
        String topPath = args.length > 2 ? args[2]
                : hdfsRoot + "/ml/top_sessions";

        SparkSession spark = SparkSession.builder()
                .appName("TaobaoConversionModel")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        Dataset<Row> raw = spark.read().parquet(datasetPath);
        long total = raw.count();
        long pos = raw.filter(col("label").equalTo(1.0)).count();
        long neg = total - pos;
        System.out.println("========== 数据概况 ==========");
        System.out.println("样本数: " + total + "，正样本: " + pos + "，负样本: " + neg
                + String.format("，正样本比例 %.2f%%", pos * 100.0 / total));

        VectorAssembler assembler = new VectorAssembler()
                .setInputCols(FEATURES)
                .setOutputCol("features");
        Dataset<Row> data = assembler.transform(raw);

        Dataset<Row> trainRaw;
        Dataset<Row> testRaw;
        if (Arrays.asList(data.columns()).contains("dataset_split")) {
            trainRaw = data.filter(col("dataset_split").equalTo("train"));
            testRaw = data.filter(col("dataset_split").equalTo("test"));
            System.out.println("评估方式: 按预测时间点切分");
        } else {
            Dataset<Row>[] splits = data.randomSplit(new double[]{0.8, 0.2}, 42L);
            trainRaw = splits[0];
            testRaw = splits[1];
            System.out.println("评估方式: 随机 80/20 切分");
        }

        long trainCount = trainRaw.count();
        long trainPos = trainRaw.filter(col("label").equalTo(1.0)).count();
        long trainNeg = trainCount - trainPos;
        double wPos = trainCount / (2.0 * Math.max(trainPos, 1));
        double wNeg = trainCount / (2.0 * Math.max(trainNeg, 1));
        Dataset<Row> train = trainRaw.withColumn("weight",
                when(col("label").equalTo(1.0), wPos).otherwise(wNeg));
        Dataset<Row> test = testRaw.cache();
        System.out.printf("类别权重: 正=%.3f，负=%.3f%n", wPos, wNeg);
        train = train.cache();
        System.out.println("训练集: " + trainCount + "，测试集: " + test.count());

        // 基线：全部预测为购买
        double baselineAcc = test.filter(col("label").equalTo(1.0)).count() * 1.0 / test.count();
        System.out.printf("%n========== 基线 ==========%n");
        System.out.printf("全部预测为购买：accuracy=%.4f，AUC=0.5000%n", baselineAcc);

        // 逻辑回归
        LogisticRegression lr = new LogisticRegression()
                .setMaxIter(100)
                .setRegParam(0.01)
                .setElasticNetParam(0.0)
                .setLabelCol("label")
                .setFeaturesCol("features")
                .setWeightCol("weight");
        LogisticRegressionModel lrModel = lr.fit(train);
        Dataset<Row> lrPred = lrModel.transform(test);
        evaluate("逻辑回归", lrPred, FEATURES);

        Vector lrCoef = lrModel.coefficients();
        System.out.println("LR 系数（按绝对值 Top5）：");
        Integer[] idx = new Integer[FEATURES.length];
        for (int i = 0; i < FEATURES.length; i++) idx[i] = i;
        Arrays.sort(idx, (a, b) -> Double.compare(Math.abs(lrCoef.apply(b)), Math.abs(lrCoef.apply(a))));
        for (int k = 0; k < 5; k++) {
            System.out.printf("  %s = %.4f%n", FEATURES[idx[k]], lrCoef.apply(idx[k]));
        }

        // 梯度提升树
        GBTClassifier gbt = new GBTClassifier()
                .setMaxDepth(5)
                .setMaxIter(50)
                .setStepSize(0.1)
                .setLabelCol("label")
                .setFeaturesCol("features")
                .setWeightCol("weight");
        GBTClassificationModel gbtModel = gbt.fit(train);
        Dataset<Row> gbtPred = gbtModel.transform(test);
        evaluate("梯度提升树", gbtPred, FEATURES);

        System.out.println("GBT 特征重要性：");
        Vector fi = gbtModel.featureImportances();
        double[] imp = new double[FEATURES.length];
        for (int i = 0; i < FEATURES.length; i++) imp[i] = fi.apply(i);
        Arrays.sort(idx, (a, b) -> Double.compare(imp[b], imp[a]));
        for (int k = 0; k < FEATURES.length; k++) {
            System.out.printf("  %-18s %.4f%n", FEATURES[idx[k]], imp[idx[k]]);
        }

        // 保存模型
        lrModel.write().overwrite().save(modelBase + "/lr");
        gbtModel.write().overwrite().save(modelBase + "/gbt");
        System.out.println("模型已保存: " + modelBase + "/lr, " + modelBase + "/gbt");

        // 用 GBT 给测试时间段的预测样本打分，输出 Top100 高潜用户
        Dataset<Row> scored = gbtModel.transform(test)
                .withColumn("score", vector_to_array(col("probability"), "float64").getItem(1))
                    .select("user_id", "session_no", "prediction_ts", "label", "score")
                .orderBy(col("score").desc())
                .limit(100);
        scored.coalesce(1).write().mode("overwrite")
                .option("header", "true").csv(topPath);
        System.out.println("Top100 高转化会话已写入: " + topPath);

        System.out.println("========== 完成 ==========");
        spark.stop();
    }

    private static void evaluate(String name, Dataset<Row> pred, String[] features) {
        BinaryClassificationEvaluator aucEval = new BinaryClassificationEvaluator()
                .setLabelCol("label")
                .setRawPredictionCol("rawPrediction")
                .setMetricName("areaUnderROC");
        MulticlassClassificationEvaluator accEval = new MulticlassClassificationEvaluator()
                .setLabelCol("label").setPredictionCol("prediction").setMetricName("accuracy");
        MulticlassClassificationEvaluator f1Eval = new MulticlassClassificationEvaluator()
                .setLabelCol("label").setPredictionCol("prediction").setMetricName("f1");
        MulticlassClassificationEvaluator precEval = new MulticlassClassificationEvaluator()
                .setLabelCol("label").setPredictionCol("prediction").setMetricName("weightedPrecision");
        MulticlassClassificationEvaluator recEval = new MulticlassClassificationEvaluator()
                .setLabelCol("label").setPredictionCol("prediction").setMetricName("weightedRecall");

        double tp = pred.filter(col("label").equalTo(1.0).and(col("prediction").equalTo(1.0))).count();
        double fp = pred.filter(col("label").equalTo(0.0).and(col("prediction").equalTo(1.0))).count();
        double tn = pred.filter(col("label").equalTo(0.0).and(col("prediction").equalTo(0.0))).count();
        double fn = pred.filter(col("label").equalTo(1.0).and(col("prediction").equalTo(0.0))).count();

        System.out.println();
        System.out.println("========== " + name + " ==========");
        System.out.printf("AUC=%.4f  Accuracy=%.4f  F1=%.4f  Precision=%.4f  Recall=%.4f%n",
                aucEval.evaluate(pred), accEval.evaluate(pred), f1Eval.evaluate(pred),
                precEval.evaluate(pred), recEval.evaluate(pred));
        System.out.printf("混淆矩阵: TP=%.0f FP=%.0f TN=%.0f FN=%.0f%n", tp, fp, tn, fn);
    }
}
