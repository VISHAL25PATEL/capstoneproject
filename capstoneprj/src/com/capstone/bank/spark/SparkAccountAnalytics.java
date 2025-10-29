package com.capstone.bank.spark;

import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import static org.apache.spark.sql.functions.*;

public class SparkAccountAnalytics {
    public static void main(String[] args) throws Exception {

        // ✅ 1. Create SparkSession
        SparkSession spark = SparkSession.builder()
                .appName("AccountAnalytics")
                .master("local[*]")
                .config("spark.driver.memory", "2g")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        // ✅ 2. Read streaming data from Kafka
        Dataset<Row> df = spark
                .readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", "localhost:9092")
                .option("subscribe", "account-topic")
                .option("startingOffsets", "earliest")
                .load();

        // ✅ 3. Parse the JSON data
        Dataset<Row> accountDF = df.selectExpr("CAST(value AS STRING)")
                .select(from_json(col("value"),
                        Encoders.bean(com.capstone.bank.model.Account.class).schema()).as("data"))
                .select("data.*");

        // ✅ 4. Filter and write each account type to different formats
        StreamingQuery caQuery = accountDF.filter("accountType = 'CA'")
                .select("accountNumber", "customerId", "branch")
                .writeStream()
                .format("csv")
                .option("path", "C:/capstone/ca")
                .option("checkpointLocation", "C:/capstone/chk_ca")
                .outputMode("append")
                .start();

        StreamingQuery sbQuery = accountDF.filter("accountType = 'SB'")
                .select("accountNumber", "customerId", "branch")
                .writeStream()
                .format("json")
                .option("path", "C:/capstone/sb")
                .option("checkpointLocation", "C:/capstone/chk_sb")
                .outputMode("append")
                .start();

        StreamingQuery rdQuery = accountDF.filter("accountType = 'RD'")
                .select("accountNumber", "customerId", "branch")
                .writeStream()
                .format("avro")
                .option("path", "C:/capstone/rd")
                .option("checkpointLocation", "C:/capstone/chk_rd")
                .outputMode("append")
                .start();

        StreamingQuery loanQuery = accountDF.filter("accountType = 'LOAN'")
                .select("accountNumber", "customerId", "branch")
                .writeStream()
                .format("parquet")
                .option("path", "C:/capstone/loan")
                .option("checkpointLocation", "C:/capstone/chk_loan")
                .outputMode("append")
                .start();

        // ✅ 5. Aggregation and write to MySQL
        Dataset<Row> aggDF = accountDF.groupBy("branch", "accountType")
                .agg(count("*").alias("number_of_accts"));

        StreamingQuery aggQuery = aggDF.writeStream()
                .foreachBatch((batchDF, batchId) -> {
                    batchDF.write()
                            .format("jdbc")
                            .option("url", "jdbc:mysql://localhost:3306/bankdb")
                            .option("dbtable", "account_analytics_tbl")
                            .option("user", "root")
                            .option("password", "Password@1")
                            .mode(SaveMode.Append)
                            .save();
                })
                .outputMode("update")
                .trigger(Trigger.ProcessingTime("30 seconds"))
                .option("checkpointLocation", "C:/capstone/chk_mysql")
                .start();

        // ✅ 6. Keep all queries running
        caQuery.awaitTermination();
        sbQuery.awaitTermination();
        rdQuery.awaitTermination();
        loanQuery.awaitTermination();
        aggQuery.awaitTermination();
    }
}
