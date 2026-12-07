import java.io.IOException;
import java.io.Serializable;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.Date;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.spark.api.java.function.FlatMapGroupsWithStateFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.ml.classification.GBTClassificationModel;
import org.apache.spark.ml.feature.VectorAssembler;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.GroupState;
import org.apache.spark.sql.streaming.GroupStateTimeout;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;
import static org.apache.spark.ml.functions.vector_to_array;

/**
 * Real-time metrics with cross-batch session state.
 *
 * A session is scored once, immediately after its eighth event. Model features
 * are frozen at that point so they match the point-in-time training samples.
 */
public class RealtimeJob {
    private static final int PREFIX_EVENTS = 8;
    private static final long SESSION_GAP_SECONDS = 30 * 60;
    private static final int MAX_CACHED_SCORES = 500;
    private static final List<String> HISTORY = new ArrayList<>();
    private static final Map<String, ScoreRecord> SCORE_CACHE = new LinkedHashMap<>();
    private static volatile boolean HBASE_CONNECTED;

    private static final String[] FEATURES = {
        "duration_sec", "view_cnt", "cart_cnt", "fav_cnt",
        "unique_items", "cat_cnt", "start_hour", "weekday",
        "cart_view_ratio", "fav_view_ratio", "view_per_item",
        "prior_session_count", "prior_buy_cnt", "prior_cart_cnt",
        "prior_view_cnt", "prior_buy_rate"
    };

    public static void main(String[] args) throws Exception {
        String hdfsRoot = System.getenv().getOrDefault(
                "TAOBAO_HDFS_ROOT",
                "hdfs://localhost:9000/user/" + System.getProperty("user.name") + "/hadoop-lab/taobao");
        String modelPath = args.length > 0 ? args[0] : hdfsRoot + "/models/gbt";
        String outDir = args.length > 1 ? args[1] : System.getProperty("user.dir");
        String checkpointDir = args.length > 2
                ? args[2]
                : Paths.get(outDir, "checkpoint-session").toString();
        String inputDir = System.getenv().getOrDefault(
                "TAOBAO_STREAM_DIR",
                Paths.get(outDir, "stream-input").toString()
        );
        if (inputDir.startsWith("/")) {
            inputDir = "file://" + inputDir;
        }
        if (checkpointDir.startsWith("/")) {
            checkpointDir = "file://" + checkpointDir;
        }

        SparkSession spark = SparkSession.builder()
                .appName("TaobaoRealtimeStateful")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        spark.conf().set("spark.sql.shuffle.partitions", "4");
        HBaseRestSink hbaseSink = new HBaseRestSink(
                System.getenv().getOrDefault("HBASE_REST_URL", "http://localhost:8086")
        );

        GBTClassificationModel model = GBTClassificationModel.load(modelPath);
        StructType schema = new StructType()
                .add("user_id", "long")
                .add("item_id", "long")
                .add("category_id", "long")
                .add("behavior_type", "string")
                .add("ts", "long");

        Dataset<Row> events = spark.readStream()
                .format("text")
                .option("path", inputDir)
                .option("maxFilesPerTrigger", "500")
                .load()
                .select(from_json(col("value"), schema).as("event"))
                .select("event.*");

        FlatMapGroupsWithStateFunction<Long, Row, UserSessionState, SessionSnapshot> stateUpdate =
                (userId, rows, state) -> updateSession(userId, rows, state);

        Dataset<SessionSnapshot> snapshots = events
                .groupByKey(
                        (MapFunction<Row, Long>) row -> row.getLong(0),
                        Encoders.LONG()
                )
                .flatMapGroupsWithState(
                        stateUpdate,
                        OutputMode.Update(),
                        Encoders.javaSerialization(UserSessionState.class),
                        Encoders.bean(SessionSnapshot.class),
                        GroupStateTimeout.ProcessingTimeTimeout()
                );

        snapshots.writeStream()
                .option("checkpointLocation", checkpointDir)
                .foreachBatch((Dataset<SessionSnapshot> batch, Long batchId) -> {
                    Dataset<Row> rows = batch.toDF();
                    if (!rows.isEmpty()) {
                        handleBatch(rows, model, outDir, hbaseSink);
                    }
                })
                .trigger(Trigger.ProcessingTime("5 seconds"))
                .outputMode("update")
                .start()
                .awaitTermination();
    }

    private static Iterator<SessionSnapshot> updateSession(
            Long userId,
            Iterator<Row> rows,
            GroupState<UserSessionState> groupState
    ) {
        if (groupState.hasTimedOut()) {
            groupState.remove();
            return java.util.Collections.emptyIterator();
        }

        List<Row> batchEvents = new ArrayList<>();
        rows.forEachRemaining(batchEvents::add);
        if (batchEvents.isEmpty()) {
            return java.util.Collections.emptyIterator();
        }
        batchEvents.sort(Comparator
                .comparingLong((Row row) -> row.getLong(4))
                .thenComparingLong(row -> row.getLong(1)));

        UserSessionState state = groupState.exists() ? groupState.get() : new UserSessionState();
        boolean becameEligible = false;
        for (Row event : batchEvents) {
            long timestamp = event.getLong(4);
            if (state.sessionStartTs == 0
                    || timestamp < state.lastEventTs
                    || timestamp - state.lastEventTs > SESSION_GAP_SECONDS) {
                state.reset(timestamp);
            }
            state.lastEventTs = Math.max(state.lastEventTs, timestamp);
            state.totalEventCount++;
            state.deltaEvents++;

            String behavior = event.getString(3);
            if ("pv".equals(behavior)) {
                state.deltaPv++;
                state.sessionPvCnt++;
            } else if ("cart".equals(behavior)) {
                state.deltaCart++;
                state.sessionCartCnt++;
            } else if ("fav".equals(behavior)) {
                state.deltaFav++;
                state.sessionFavCnt++;
            } else if ("buy".equals(behavior)) {
                state.deltaBuy++;
                state.sessionBuyCnt++;
            }

            if (state.prefixObserved < PREFIX_EVENTS) {
                if (state.prefixObserved == 0) {
                    state.prefixStartTs = timestamp;
                }
                state.prefixObserved++;
                state.prefixItems.add(event.getLong(1));
                state.prefixCategories.add(event.getLong(2));
                if ("pv".equals(behavior)) {
                    state.prefixViewCnt++;
                } else if ("cart".equals(behavior)) {
                    state.prefixCartCnt++;
                } else if ("fav".equals(behavior)) {
                    state.prefixFavCnt++;
                } else if ("buy".equals(behavior)) {
                    state.prefixBuyCnt++;
                }
                state.prefixPredictionTs = timestamp;
                if (state.prefixObserved == PREFIX_EVENTS) {
                    state.freezeModelFeatures();
                    becameEligible = state.modelReady;
                }
            }
        }

        state.batchCount++;
        groupState.update(state);
        groupState.setTimeoutDuration("24 hours");
        return java.util.Collections.singletonList(
                SessionSnapshot.from(userId, state, becameEligible)
        ).iterator();
    }

    private static void handleBatch(
            Dataset<Row> rawBatch,
            GBTClassificationModel model,
            String outDir,
            HBaseRestSink hbaseSink
    ) {
        Dataset<Row> batch = rawBatch.selectExpr(
                "userId AS user_id",
                "sessionId AS session_id",
                "sessionStartTs AS session_start_ts",
                "lastEventTs AS last_event_ts",
                "predictionTs AS prediction_ts",
                "eligibleThisBatch AS eligible_this_batch",
                "totalEventCount AS total_event_count",
                "prefixEventCount AS prefix_event_count",
                "batchCount AS session_batches",
                "deltaEvents AS delta_events",
                "deltaPv AS delta_pv",
                "deltaCart AS delta_cart",
                "deltaFav AS delta_fav",
                "deltaBuy AS delta_buy",
                "durationSec AS duration_sec",
                "viewCnt AS view_cnt",
                "cartCnt AS cart_cnt",
                "favCnt AS fav_cnt",
                "uniqueItems AS unique_items",
                "catCnt AS cat_cnt",
                "startHour AS start_hour",
                "weekday AS weekday",
                "cartViewRatio AS cart_view_ratio",
                "favViewRatio AS fav_view_ratio",
                "viewPerItem AS view_per_item",
                "priorSessionCount AS prior_session_count",
                "priorBuyCnt AS prior_buy_cnt",
                "priorCartCnt AS prior_cart_cnt",
                "priorViewCnt AS prior_view_cnt",
                "priorBuyRate AS prior_buy_rate"
        );

        Row aggregate = batch.agg(
                sum(col("delta_events")).as("events"),
                count(col("user_id")).as("users"),
                sum(col("delta_pv")).as("pv"),
                sum(col("delta_cart")).as("cart"),
                sum(col("delta_fav")).as("fav"),
                sum(col("delta_buy")).as("buy")
        ).head();
        long events = aggregate.isNullAt(0) ? 0 : aggregate.getLong(0);
        long users = aggregate.getLong(1);
        long pv = aggregate.isNullAt(2) ? 0 : aggregate.getLong(2);
        long cart = aggregate.isNullAt(3) ? 0 : aggregate.getLong(3);
        long fav = aggregate.isNullAt(4) ? 0 : aggregate.getLong(4);
        long buy = aggregate.isNullAt(5) ? 0 : aggregate.getLong(5);
        double cartRate = pv == 0 ? 0 : cart * 1.0 / pv;
        double buyRate = pv == 0 ? 0 : buy * 1.0 / pv;

        String time = new SimpleDateFormat("HH:mm:ss").format(new Date());
        String point = String.format(
                "{\"t\":\"%s\",\"events\":%d,\"buy\":%d}",
                time,
                events,
                buy
        );
        HISTORY.add(point);
        while (HISTORY.size() > 40) {
            HISTORY.remove(0);
        }

        Dataset<Row> eligible = batch.filter(col("eligible_this_batch").equalTo(true));
        if (!eligible.isEmpty()) {
            VectorAssembler assembler = new VectorAssembler()
                    .setInputCols(FEATURES)
                    .setOutputCol("features");
            Dataset<Row> features = assembler.transform(eligible);
            Dataset<Row> scored = model.transform(features)
                    .withColumn("score", vector_to_array(col("probability"), "float64").getItem(1))
                    .select(
                            "user_id",
                            "session_id",
                            "score",
                            "prediction_ts",
                            "prefix_event_count",
                            "session_batches",
                            "view_cnt",
                            "cart_cnt",
                            "fav_cnt"
                    )
                    .orderBy(col("score").desc());
            List<ScoreRecord> batchScores = new ArrayList<>();
            for (Row row : scored.collectAsList()) {
                String sessionId = row.getString(1);
                ScoreRecord record = new ScoreRecord(
                        row.getLong(0),
                        sessionId,
                        row.getDouble(2),
                        row.getLong(3),
                        row.getLong(4),
                        row.getLong(5),
                        row.getLong(6),
                        row.getLong(7),
                        row.getLong(8)
                );
                SCORE_CACHE.put(sessionId, record);
                batchScores.add(record);
            }
            while (SCORE_CACHE.size() > MAX_CACHED_SCORES) {
                Iterator<String> iterator = SCORE_CACHE.keySet().iterator();
                if (iterator.hasNext()) {
                    iterator.next();
                    iterator.remove();
                }
            }
            HBASE_CONNECTED = hbaseSink.writeAll(batchScores);
        }

        List<ScoreRecord> topScores = new ArrayList<>(SCORE_CACHE.values());
        topScores.sort(Comparator.comparingDouble((ScoreRecord row) -> row.score).reversed());
        List<String> top = new ArrayList<>();
        for (ScoreRecord row : topScores.subList(0, Math.min(10, topScores.size()))) {
            top.add(row.toJson());
        }

        String metrics = String.format(
                "{\"updated\":\"%s\",\"events\":%d,\"users\":%d,\"pv\":%d,\"cart\":%d,"
                        + "\"fav\":%d,\"buy\":%d,\"cart_rate\":%.4f,\"buy_rate\":%.4f,"
                        + "\"stateful\":true,\"hbase\":%s,\"history\":[%s]}",
                time,
                events,
                users,
                pv,
                cart,
                fav,
                buy,
                cartRate,
                buyRate,
                HBASE_CONNECTED,
                String.join(",", HISTORY)
        );
        writeFile(Paths.get(outDir, "metrics.json"), metrics);
        writeFile(
                Paths.get(outDir, "scores.json"),
                String.format("{\"updated\":\"%s\",\"top\":[%s]}", time, String.join(",", top))
        );

        System.out.printf(
                "[%s] batch events=%d users=%d cartRate=%.3f buyRate=%.3f topScore=%s%n",
                time,
                events,
                users,
                cartRate,
                buyRate,
                top.isEmpty() ? "-" : top.get(0)
        );
    }

    private static void writeFile(Path path, String content) {
        try {
            Files.createDirectories(path.getParent());
            Path temporary = Paths.get(path.toString() + ".tmp");
            Files.write(temporary, content.getBytes(StandardCharsets.UTF_8));
            Files.move(temporary, path, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException error) {
            System.err.println("write failed: " + error.getMessage());
        }
    }

    public static class UserSessionState implements Serializable {
        private long sessionStartTs;
        private long lastEventTs;
        private long totalEventCount;
        private long deltaEvents;
        private long deltaPv;
        private long deltaCart;
        private long deltaFav;
        private long deltaBuy;
        private long sessionPvCnt;
        private long sessionCartCnt;
        private long sessionFavCnt;
        private long sessionBuyCnt;
        private long completedSessionCount;
        private long historyBuyCnt;
        private long historyCartCnt;
        private long historyViewCnt;
        private long batchCount;
        private int prefixObserved;
        private long prefixStartTs;
        private long prefixPredictionTs;
        private long prefixViewCnt;
        private long prefixCartCnt;
        private long prefixFavCnt;
        private long prefixBuyCnt;
        private Set<Long> prefixItems = new HashSet<>();
        private Set<Long> prefixCategories = new HashSet<>();
        private boolean modelReady;
        private long durationSec;
        private long viewCnt;
        private long cartCnt;
        private long favCnt;
        private long uniqueItems;
        private long catCnt;
        private long startHour;
        private long weekday;
        private double cartViewRatio;
        private double favViewRatio;
        private double viewPerItem;
        private long priorSessionCount;
        private long priorBuyCnt;
        private long priorCartCnt;
        private long priorViewCnt;
        private double priorBuyRate;

        public UserSessionState() {
        }

        void reset(long timestamp) {
            if (sessionStartTs != 0) {
                completedSessionCount++;
                historyBuyCnt += sessionBuyCnt;
                historyCartCnt += sessionCartCnt;
                historyViewCnt += sessionPvCnt;
            }
            sessionStartTs = timestamp;
            lastEventTs = timestamp;
            totalEventCount = 0;
            deltaEvents = 0;
            deltaPv = 0;
            deltaCart = 0;
            deltaFav = 0;
            deltaBuy = 0;
            sessionPvCnt = 0;
            sessionCartCnt = 0;
            sessionFavCnt = 0;
            sessionBuyCnt = 0;
            batchCount = 0;
            prefixObserved = 0;
            prefixStartTs = 0;
            prefixPredictionTs = 0;
            prefixViewCnt = 0;
            prefixCartCnt = 0;
            prefixFavCnt = 0;
            prefixBuyCnt = 0;
            prefixItems.clear();
            prefixCategories.clear();
            modelReady = false;
        }

        void freezeModelFeatures() {
            modelReady = prefixBuyCnt == 0;
            durationSec = prefixPredictionTs - prefixStartTs;
            viewCnt = prefixViewCnt;
            cartCnt = prefixCartCnt;
            favCnt = prefixFavCnt;
            uniqueItems = prefixItems.size();
            catCnt = prefixCategories.size();
            startHour = hourOf(prefixStartTs);
            weekday = dayOfWeek(prefixStartTs);
            cartViewRatio = cartCnt * 1.0 / Math.max(viewCnt, 1);
            favViewRatio = favCnt * 1.0 / Math.max(viewCnt, 1);
            viewPerItem = viewCnt * 1.0 / Math.max(uniqueItems, 1);
            priorSessionCount = completedSessionCount;
            priorBuyCnt = historyBuyCnt;
            priorCartCnt = historyCartCnt;
            priorViewCnt = historyViewCnt;
            priorBuyRate = priorBuyCnt * 1.0 / Math.max(priorSessionCount, 1);
        }

        private static long hourOf(long timestamp) {
            return java.time.Instant.ofEpochSecond(timestamp)
                    .atZone(java.time.ZoneId.systemDefault())
                    .getHour();
        }

        private static long dayOfWeek(long timestamp) {
            java.time.DayOfWeek day = java.time.Instant.ofEpochSecond(timestamp)
                    .atZone(java.time.ZoneId.systemDefault())
                    .getDayOfWeek();
            return day.getValue() % 7 + 1L;
        }
    }

    public static class SessionSnapshot {
        private long userId;
        private String sessionId;
        private long sessionStartTs;
        private long lastEventTs;
        private long predictionTs;
        private boolean eligibleThisBatch;
        private long totalEventCount;
        private long prefixEventCount;
        private long batchCount;
        private long deltaEvents;
        private long deltaPv;
        private long deltaCart;
        private long deltaFav;
        private long deltaBuy;
        private long durationSec;
        private long viewCnt;
        private long cartCnt;
        private long favCnt;
        private long uniqueItems;
        private long catCnt;
        private long startHour;
        private long weekday;
        private double cartViewRatio;
        private double favViewRatio;
        private double viewPerItem;
        private long priorSessionCount;
        private long priorBuyCnt;
        private long priorCartCnt;
        private long priorViewCnt;
        private double priorBuyRate;

        public SessionSnapshot() {
        }

        static SessionSnapshot from(long userId, UserSessionState state, boolean eligible) {
            SessionSnapshot snapshot = new SessionSnapshot();
            snapshot.userId = userId;
            snapshot.sessionId = userId + "-" + state.sessionStartTs;
            snapshot.sessionStartTs = state.sessionStartTs;
            snapshot.lastEventTs = state.lastEventTs;
            snapshot.predictionTs = state.prefixPredictionTs;
            snapshot.eligibleThisBatch = eligible;
            snapshot.totalEventCount = state.totalEventCount;
            snapshot.prefixEventCount = state.prefixObserved;
            snapshot.batchCount = state.batchCount;
            snapshot.deltaEvents = state.deltaEvents;
            snapshot.deltaPv = state.deltaPv;
            snapshot.deltaCart = state.deltaCart;
            snapshot.deltaFav = state.deltaFav;
            snapshot.deltaBuy = state.deltaBuy;
            snapshot.durationSec = state.durationSec;
            snapshot.viewCnt = state.viewCnt;
            snapshot.cartCnt = state.cartCnt;
            snapshot.favCnt = state.favCnt;
            snapshot.uniqueItems = state.uniqueItems;
            snapshot.catCnt = state.catCnt;
            snapshot.startHour = state.startHour;
            snapshot.weekday = state.weekday;
            snapshot.cartViewRatio = state.cartViewRatio;
            snapshot.favViewRatio = state.favViewRatio;
            snapshot.viewPerItem = state.viewPerItem;
            snapshot.priorSessionCount = state.priorSessionCount;
            snapshot.priorBuyCnt = state.priorBuyCnt;
            snapshot.priorCartCnt = state.priorCartCnt;
            snapshot.priorViewCnt = state.priorViewCnt;
            snapshot.priorBuyRate = state.priorBuyRate;
            return snapshot;
        }

        public long getUserId() { return userId; }
        public void setUserId(long userId) { this.userId = userId; }
        public String getSessionId() { return sessionId; }
        public void setSessionId(String sessionId) { this.sessionId = sessionId; }
        public long getSessionStartTs() { return sessionStartTs; }
        public void setSessionStartTs(long sessionStartTs) { this.sessionStartTs = sessionStartTs; }
        public long getLastEventTs() { return lastEventTs; }
        public void setLastEventTs(long lastEventTs) { this.lastEventTs = lastEventTs; }
        public long getPredictionTs() { return predictionTs; }
        public void setPredictionTs(long predictionTs) { this.predictionTs = predictionTs; }
        public boolean getEligibleThisBatch() { return eligibleThisBatch; }
        public void setEligibleThisBatch(boolean eligibleThisBatch) { this.eligibleThisBatch = eligibleThisBatch; }
        public long getTotalEventCount() { return totalEventCount; }
        public void setTotalEventCount(long totalEventCount) { this.totalEventCount = totalEventCount; }
        public long getPrefixEventCount() { return prefixEventCount; }
        public void setPrefixEventCount(long prefixEventCount) { this.prefixEventCount = prefixEventCount; }
        public long getBatchCount() { return batchCount; }
        public void setBatchCount(long batchCount) { this.batchCount = batchCount; }
        public long getDeltaEvents() { return deltaEvents; }
        public void setDeltaEvents(long deltaEvents) { this.deltaEvents = deltaEvents; }
        public long getDeltaPv() { return deltaPv; }
        public void setDeltaPv(long deltaPv) { this.deltaPv = deltaPv; }
        public long getDeltaCart() { return deltaCart; }
        public void setDeltaCart(long deltaCart) { this.deltaCart = deltaCart; }
        public long getDeltaFav() { return deltaFav; }
        public void setDeltaFav(long deltaFav) { this.deltaFav = deltaFav; }
        public long getDeltaBuy() { return deltaBuy; }
        public void setDeltaBuy(long deltaBuy) { this.deltaBuy = deltaBuy; }
        public long getDurationSec() { return durationSec; }
        public void setDurationSec(long durationSec) { this.durationSec = durationSec; }
        public long getViewCnt() { return viewCnt; }
        public void setViewCnt(long viewCnt) { this.viewCnt = viewCnt; }
        public long getCartCnt() { return cartCnt; }
        public void setCartCnt(long cartCnt) { this.cartCnt = cartCnt; }
        public long getFavCnt() { return favCnt; }
        public void setFavCnt(long favCnt) { this.favCnt = favCnt; }
        public long getUniqueItems() { return uniqueItems; }
        public void setUniqueItems(long uniqueItems) { this.uniqueItems = uniqueItems; }
        public long getCatCnt() { return catCnt; }
        public void setCatCnt(long catCnt) { this.catCnt = catCnt; }
        public long getStartHour() { return startHour; }
        public void setStartHour(long startHour) { this.startHour = startHour; }
        public long getWeekday() { return weekday; }
        public void setWeekday(long weekday) { this.weekday = weekday; }
        public double getCartViewRatio() { return cartViewRatio; }
        public void setCartViewRatio(double cartViewRatio) { this.cartViewRatio = cartViewRatio; }
        public double getFavViewRatio() { return favViewRatio; }
        public void setFavViewRatio(double favViewRatio) { this.favViewRatio = favViewRatio; }
        public double getViewPerItem() { return viewPerItem; }
        public void setViewPerItem(double viewPerItem) { this.viewPerItem = viewPerItem; }
        public long getPriorSessionCount() { return priorSessionCount; }
        public void setPriorSessionCount(long priorSessionCount) { this.priorSessionCount = priorSessionCount; }
        public long getPriorBuyCnt() { return priorBuyCnt; }
        public void setPriorBuyCnt(long priorBuyCnt) { this.priorBuyCnt = priorBuyCnt; }
        public long getPriorCartCnt() { return priorCartCnt; }
        public void setPriorCartCnt(long priorCartCnt) { this.priorCartCnt = priorCartCnt; }
        public long getPriorViewCnt() { return priorViewCnt; }
        public void setPriorViewCnt(long priorViewCnt) { this.priorViewCnt = priorViewCnt; }
        public double getPriorBuyRate() { return priorBuyRate; }
        public void setPriorBuyRate(double priorBuyRate) { this.priorBuyRate = priorBuyRate; }
    }

    private static class HBaseRestSink implements Serializable {
        private final String baseUrl;

        HBaseRestSink(String baseUrl) {
            this.baseUrl = baseUrl.replaceAll("/+$", "");
        }

        boolean writeAll(List<ScoreRecord> records) {
            try {
                long updatedAt = System.currentTimeMillis();
                for (ScoreRecord record : records) {
                    String hbaseRow = String.format(
                            "%013d-%s",
                            Long.MAX_VALUE - updatedAt,
                            record.session
                    );
                    String payload = String.format(
                            "{\"Row\":[{\"key\":\"%s\",\"Cell\":["
                                    + "{\"column\":\"%s\",\"$\":\"%s\"},"
                                    + "{\"column\":\"%s\",\"$\":\"%s\"},"
                                    + "{\"column\":\"%s\",\"$\":\"%s\"},"
                                    + "{\"column\":\"%s\",\"$\":\"%s\"},"
                                    + "{\"column\":\"%s\",\"$\":\"%s\"},"
                                    + "{\"column\":\"%s\",\"$\":\"%s\"},"
                                    + "{\"column\":\"%s\",\"$\":\"%s\"},"
                                    + "{\"column\":\"%s\",\"$\":\"%s\"},"
                                    + "{\"column\":\"%s\",\"$\":\"%s\"},"
                                    + "{\"column\":\"%s\",\"$\":\"%s\"}"
                                    + "]}]}",
                            encode(hbaseRow),
                            encode("score:session_id"), encode(record.session),
                            encode("score:probability"), encode(Double.toString(record.score)),
                            encode("score:prediction_ts"), encode(Long.toString(record.predictionTs)),
                            encode("score:event_count"), encode(Long.toString(record.eventCount)),
                            encode("score:batches"), encode(Long.toString(record.batches)),
                            encode("score:updated_at"), encode(Long.toString(updatedAt)),
                            encode("score:user_id"), encode(Long.toString(record.user)),
                            encode("score:view_count"), encode(Long.toString(record.viewCount)),
                            encode("score:cart_count"), encode(Long.toString(record.cartCount)),
                            encode("score:fav_count"), encode(Long.toString(record.favCount))
                    );
                    putRow(hbaseRow, payload);
                }
                return true;
            } catch (IOException error) {
                System.err.println("HBase REST write failed: " + error.getMessage());
                return false;
            }
        }

        private void putRow(String rowKey, String payload) throws IOException {
            String url = String.format(
                    "%s/taobao_realtime_session/%s",
                    baseUrl,
                    encodePath(rowKey)
            );
            HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
            connection.setRequestMethod("PUT");
            connection.setConnectTimeout(1500);
            connection.setReadTimeout(1500);
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setRequestProperty("Accept", "application/json");
            try (OutputStream output = connection.getOutputStream()) {
                output.write(payload.getBytes(StandardCharsets.UTF_8));
            }
            int status = connection.getResponseCode();
            if (status < 200 || status >= 300) {
                throw new IOException("HTTP " + status + " for row " + rowKey);
            }
            connection.disconnect();
        }

        private String encode(String value) {
            return Base64.getEncoder()
                    .encodeToString(value.getBytes(StandardCharsets.UTF_8));
        }

        private String encodePath(String value) {
            return encode(value)
                    .replace("+", "%2B")
                    .replace("/", "%2F")
                    .replace("=", "%3D");
        }
    }

    private static class ScoreRecord {
        private final long user;
        private final String session;
        private final double score;
        private final long predictionTs;
        private final long eventCount;
        private final long batches;
        private final long viewCount;
        private final long cartCount;
        private final long favCount;

        ScoreRecord(
                long user,
                String session,
                double score,
                long predictionTs,
                long eventCount,
                long batches,
                long viewCount,
                long cartCount,
                long favCount
        ) {
            this.user = user;
            this.session = session;
            this.score = score;
            this.predictionTs = predictionTs;
            this.eventCount = eventCount;
            this.batches = batches;
            this.viewCount = viewCount;
            this.cartCount = cartCount;
            this.favCount = favCount;
        }

        String toJson() {
            String predictionTime = new SimpleDateFormat("HH:mm:ss")
                    .format(new Date(predictionTs * 1000L));
            return String.format(
                    "{\"user\":%d,\"session\":\"%s\",\"score\":%.4f,"
                            + "\"prediction_time\":\"%s\",\"event_count\":%d,"
                            + "\"batches\":%d,"
                            + "\"view_count\":%d,\"cart_count\":%d,\"fav_count\":%d}",
                    user,
                    session,
                    score,
                    predictionTime,
                    eventCount,
                    batches,
                    viewCount,
                    cartCount,
                    favCount
            );
        }
    }
}
