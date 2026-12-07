package com.logistics.batch;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.io.File;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;

import static org.apache.spark.sql.functions.*;

/**
 * Logistics Batch Processor
 * 
 * This class implements the Batch Processing Layer for the Logistics Performance Analysis.
 * It performs historical analytics on the Smart Logistics Supply Chain Dataset.
 * 
 * Tasks:
 * 1. Data Setup & Ingestion - Load CSV from HDFS
 * 2. Asset Utilization Score - Calculate per Asset_ID
 * 3. Top Delay Reasons - Top 5 most frequent
 * 4. Route Performance Ranking - Top 10 regions by Waiting_Time
 * 5. Batch Result Storage - Store results to HDFS as Parquet
 */
public class LogisticsBatchProcessor {

    private SparkSession spark;
    private String hdfsInputPath;
    private String hdfsOutputPath;
    private String localReportPath;
    private StringBuilder reportBuilder;
    private long totalRecords;
    private String startTime;

    public LogisticsBatchProcessor(String hdfsInputPath, String hdfsOutputPath) {
        this.hdfsInputPath = hdfsInputPath;
        this.hdfsOutputPath = hdfsOutputPath;
        this.localReportPath = "/opt/spark-apps/results";
        this.reportBuilder = new StringBuilder();
        this.startTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
    }

    /**
     * Initialize SparkSession configured for Standalone mode with HDFS
     */
    public void initializeSpark() {
        spark = SparkSession.builder()
                .appName("Logistics Batch Processor")
                .master("spark://spark-master:7077")
                .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
                .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/spark-warehouse")
                .config("spark.executor.memory", "1g")
                .config("spark.driver.memory", "1g")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");
        System.out.println("=== SparkSession initialized successfully ===");
        System.out.println("Spark Version: " + spark.version());
    }

    /**
     * Task 1: Data Setup & Ingestion
     * Load historical CSV data from HDFS into Spark DataFrame
     */
    public Dataset<Row> loadData() {
        System.out.println("\n=== Task 1: Loading Data from HDFS ===");
        System.out.println("Input Path: " + hdfsInputPath);

        Dataset<Row> df = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(hdfsInputPath);

        totalRecords = df.count();
        System.out.println("Data loaded successfully!");
        System.out.println("Total Records: " + totalRecords);
        System.out.println("\nSchema:");
        df.printSchema();
        
        System.out.println("\nSample Data (first 5 rows):");
        df.show(5, false);

        // Add to report
        reportBuilder.append("\n==========================================================================\n");
        reportBuilder.append("                    TASK 1: DATA SETUP & INGESTION\n");
        reportBuilder.append("==========================================================================\n\n");
        reportBuilder.append("Input Path: ").append(hdfsInputPath).append("\n");
        reportBuilder.append("Total Records Loaded: ").append(totalRecords).append("\n");
        reportBuilder.append("Schema Columns: ").append(String.join(", ", df.columns())).append("\n");

        return df;
    }

    /**
     * Task 2: Asset Utilization Score
     * Calculate average Asset_Utilization and total Logistics_Delay per Asset_ID
     */
    public Dataset<Row> calculateAssetUtilizationScore(Dataset<Row> df) {
        System.out.println("\n=== Task 2: Calculating Asset Utilization Scores ===");

        Dataset<Row> assetScores = df.groupBy("Asset_ID")
                .agg(
                    avg("Asset_Utilization").alias("Avg_Asset_Utilization"),
                    sum("Logistics_Delay").alias("Total_Logistics_Delay"),
                    count("*").alias("Total_Records")
                )
                .orderBy(desc("Avg_Asset_Utilization"));

        System.out.println("Asset Utilization Scores calculated!");
        System.out.println("\nTop 10 Assets by Utilization:");
        assetScores.show(10, false);

        // Add to report
        reportBuilder.append("\n==========================================================================\n");
        reportBuilder.append("                    TASK 2: ASSET UTILIZATION SCORES\n");
        reportBuilder.append("==========================================================================\n\n");
        reportBuilder.append("Objective: Calculate average Asset_Utilization and total Logistics_Delay per Asset_ID\n");
        reportBuilder.append("Method: Spark DataFrame API (groupBy, agg)\n\n");
        reportBuilder.append("RESULTS:\n");
        reportBuilder.append(String.format("%-12s %-25s %-25s %-15s\n", "Asset_ID", "Avg_Utilization(%)", "Total_Delay", "Records"));
        reportBuilder.append("-----------------------------------------------------------------------------\n");
        
        List<Row> rows = assetScores.collectAsList();
        for (Row row : rows) {
            reportBuilder.append(String.format("%-12s %-25.2f %-25d %-15d\n",
                row.getString(0),
                row.getDouble(1),
                row.getLong(2),
                row.getLong(3)));
        }
        reportBuilder.append("\nTotal Assets Analyzed: ").append(rows.size()).append("\n");

        return assetScores;
    }

    /**
     * Task 3: Top Delay Reasons
     * Identify the top 5 most frequent Logistics_Delay_Reason values
     */
    public Dataset<Row> findTopDelayReasons(Dataset<Row> df) {
        System.out.println("\n=== Task 3: Finding Top 5 Delay Reasons ===");

        Dataset<Row> delayReasons = df
                .filter(col("Logistics_Delay_Reason").isNotNull())
                .filter(col("Logistics_Delay_Reason").notEqual(""))
                .groupBy("Logistics_Delay_Reason")
                .agg(
                    count("*").alias("Occurrence_Count"),
                    avg("Logistics_Delay").alias("Avg_Delay_Duration")
                )
                .orderBy(desc("Occurrence_Count"))
                .limit(5);

        System.out.println("Top 5 Delay Reasons identified!");
        delayReasons.show(5, false);

        // Add to report
        reportBuilder.append("\n==========================================================================\n");
        reportBuilder.append("                    TASK 3: TOP DELAY REASONS\n");
        reportBuilder.append("==========================================================================\n\n");
        reportBuilder.append("Objective: Identify the top 5 most frequent Logistics_Delay_Reason values\n");
        reportBuilder.append("Method: Count aggregation, sort, and limit\n\n");
        reportBuilder.append("TOP 5 DELAY REASONS:\n");
        reportBuilder.append(String.format("%-25s %-15s %-20s\n", "Delay_Reason", "Count", "Avg_Delay(%)"));
        reportBuilder.append("------------------------------------------------------------\n");
        
        List<Row> rows = delayReasons.collectAsList();
        for (Row row : rows) {
            reportBuilder.append(String.format("%-25s %-15d %-20.2f\n",
                row.getString(0),
                row.getLong(1),
                row.getDouble(2)));
        }

        return delayReasons;
    }

    /**
     * Task 4: Route Performance Ranking
     * Find top 10 regions (grouped by Latitude/Longitude) with highest average Waiting_Time
     * Uses Spark Window Functions for geographic ranking
     */
    public Dataset<Row> calculateRoutePerformanceRanking(Dataset<Row> df) {
        System.out.println("\n=== Task 4: Calculating Route Performance Ranking ===");

        // Round coordinates to create geographic regions (grid-based approach)
        // Rounding to 1 decimal place creates ~11km x 11km regions at the equator
        Dataset<Row> regionData = df
                .withColumn("Region_Lat", round(col("Latitude"), 1))
                .withColumn("Region_Lon", round(col("Longitude"), 1));

        // Aggregate by region
        Dataset<Row> regionAggregated = regionData
                .groupBy("Region_Lat", "Region_Lon")
                .agg(
                    avg("Waiting_Time").alias("Avg_Waiting_Time"),
                    count("*").alias("Total_Shipments"),
                    avg("Logistics_Delay").alias("Avg_Logistics_Delay")
                );

        // Define window specification for ranking
        WindowSpec windowSpec = Window.orderBy(desc("Avg_Waiting_Time"));

        // Apply ranking using Window Function
        Dataset<Row> rankedRegions = regionAggregated
                .withColumn("Performance_Rank", row_number().over(windowSpec))
                .withColumn("Percentile_Rank", percent_rank().over(windowSpec))
                .filter(col("Performance_Rank").leq(10))
                .orderBy("Performance_Rank");

        System.out.println("Route Performance Ranking calculated using Window Functions!");
        System.out.println("\nTop 10 Regions with Highest Average Waiting Time:");
        rankedRegions.show(10, false);

        // Add to report
        reportBuilder.append("\n==========================================================================\n");
        reportBuilder.append("               TASK 4: ROUTE PERFORMANCE RANKING\n");
        reportBuilder.append("==========================================================================\n\n");
        reportBuilder.append("Objective: Find top 10 regions with highest average Waiting_Time\n");
        reportBuilder.append("Method: Spark Window Functions (row_number, percent_rank)\n\n");
        reportBuilder.append("TOP 10 REGIONS BY WAITING TIME:\n");
        reportBuilder.append(String.format("%-12s %-12s %-18s %-8s %-15s\n", 
            "Region_Lat", "Region_Lon", "Avg_Wait_Time", "Rank", "Percentile"));
        reportBuilder.append("-----------------------------------------------------------------\n");
        
        List<Row> rows = rankedRegions.collectAsList();
        for (Row row : rows) {
            reportBuilder.append(String.format("%-12.1f %-12.1f %-18.2f %-8d %-15.2f\n",
                row.getDouble(0),
                row.getDouble(1),
                row.getDouble(2),
                row.getInt(5),
                row.getDouble(6) * 100));
        }

        return rankedRegions;
    }

    /**
     * Task 5: Batch Result Storage
     * Store final aggregated results back to HDFS as Parquet files
     * Also exports CSV files and generates reports
     */
    public void saveResultsToHDFS(Dataset<Row> assetScores, Dataset<Row> delayReasons, 
                                   Dataset<Row> routeRanking) {
        System.out.println("\n=== Task 5: Saving Results to HDFS ===");

        String assetScoresPath = hdfsOutputPath + "/asset_utilization_scores";
        String delayReasonsPath = hdfsOutputPath + "/top_delay_reasons";
        String routeRankingPath = hdfsOutputPath + "/route_performance_ranking";
        
        // CSV export paths
        String csvAssetScores = hdfsOutputPath + "/csv/asset_utilization_scores";
        String csvDelayReasons = hdfsOutputPath + "/csv/top_delay_reasons";
        String csvRouteRanking = hdfsOutputPath + "/csv/route_performance_ranking";

        // Save Asset Utilization Scores (Parquet + CSV)
        System.out.println("Saving Asset Utilization Scores to: " + assetScoresPath);
        assetScores.write().mode("overwrite").parquet(assetScoresPath);
        assetScores.coalesce(1).write().mode("overwrite").option("header", "true").csv(csvAssetScores);
        System.out.println("Asset Utilization Scores saved successfully!");

        // Save Top Delay Reasons (Parquet + CSV)
        System.out.println("Saving Top Delay Reasons to: " + delayReasonsPath);
        delayReasons.write().mode("overwrite").parquet(delayReasonsPath);
        delayReasons.coalesce(1).write().mode("overwrite").option("header", "true").csv(csvDelayReasons);
        System.out.println("Top Delay Reasons saved successfully!");

        // Save Route Performance Ranking (Parquet + CSV)
        System.out.println("Saving Route Performance Ranking to: " + routeRankingPath);
        routeRanking.write().mode("overwrite").parquet(routeRankingPath);
        routeRanking.coalesce(1).write().mode("overwrite").option("header", "true").csv(csvRouteRanking);
        System.out.println("Route Performance Ranking saved successfully!");

        // Add storage info to report
        reportBuilder.append("\n==========================================================================\n");
        reportBuilder.append("                    TASK 5: BATCH RESULT STORAGE\n");
        reportBuilder.append("==========================================================================\n\n");
        reportBuilder.append("Storage Format: Parquet (compressed) + CSV\n\n");
        reportBuilder.append("HDFS Output Locations:\n");
        reportBuilder.append("  - Asset Utilization Scores: ").append(assetScoresPath).append("\n");
        reportBuilder.append("  - Top Delay Reasons: ").append(delayReasonsPath).append("\n");
        reportBuilder.append("  - Route Performance Ranking: ").append(routeRankingPath).append("\n");
        reportBuilder.append("\nCSV Export Locations:\n");
        reportBuilder.append("  - ").append(csvAssetScores).append("\n");
        reportBuilder.append("  - ").append(csvDelayReasons).append("\n");
        reportBuilder.append("  - ").append(csvRouteRanking).append("\n");

        System.out.println("\n=== All results saved to HDFS successfully! ===");
    }

    /**
     * Generate and save the final report
     */
    private void generateReport() {
        String endTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        
        StringBuilder finalReport = new StringBuilder();
        finalReport.append("==========================================================================\n");
        finalReport.append("                     BATCH PROCESSING RESULTS REPORT\n");
        finalReport.append("              Real-Time & Batch Logistics Performance Analysis\n");
        finalReport.append("==========================================================================\n\n");
        finalReport.append("Report Generated: ").append(endTime).append("\n");
        finalReport.append("Processing Engine: Apache Spark ").append(spark.version()).append("\n");
        finalReport.append("Storage: Hadoop HDFS\n");
        finalReport.append("Input Path: ").append(hdfsInputPath).append("\n");
        finalReport.append("Output Path: ").append(hdfsOutputPath).append("\n");
        finalReport.append("Total Records Processed: ").append(totalRecords).append("\n");
        finalReport.append("Start Time: ").append(startTime).append("\n");
        finalReport.append("End Time: ").append(endTime).append("\n");
        finalReport.append("Status: COMPLETED SUCCESSFULLY\n");
        
        // Append all task results
        finalReport.append(reportBuilder.toString());
        
        // Add summary
        finalReport.append("\n==========================================================================\n");
        finalReport.append("                           SUMMARY\n");
        finalReport.append("==========================================================================\n\n");
        finalReport.append("All tasks completed successfully:\n");
        finalReport.append("  ✓ Task 1: Data Setup & Ingestion - ").append(totalRecords).append(" records loaded\n");
        finalReport.append("  ✓ Task 2: Asset Utilization Score - Calculated per Asset_ID\n");
        finalReport.append("  ✓ Task 3: Top Delay Reasons - Top 5 identified\n");
        finalReport.append("  ✓ Task 4: Route Performance Ranking - Top 10 regions ranked\n");
        finalReport.append("  ✓ Task 5: Batch Result Storage - Saved to HDFS as Parquet + CSV\n");
        finalReport.append("\n==========================================================================\n");
        finalReport.append("                              END OF REPORT\n");
        finalReport.append("==========================================================================\n");

        // Save report to HDFS
        try {
            Dataset<Row> reportDf = spark.createDataset(
                java.util.Collections.singletonList(finalReport.toString()),
                org.apache.spark.sql.Encoders.STRING()
            ).toDF("report");
            
            reportDf.coalesce(1).write()
                .mode("overwrite")
                .text(hdfsOutputPath + "/BATCH_RESULTS_REPORT");
            
            System.out.println("\n=== Report saved to HDFS: " + hdfsOutputPath + "/BATCH_RESULTS_REPORT ===");
        } catch (Exception e) {
            System.err.println("Warning: Could not save report to HDFS: " + e.getMessage());
        }

        // Also print report to console
        System.out.println("\n" + finalReport.toString());
    }

    /**
     * Execute the complete batch processing pipeline
     */
    public void runBatchPipeline() {
        System.out.println("╔════════════════════════════════════════════════════════════╗");
        System.out.println("║     LOGISTICS BATCH PROCESSING PIPELINE - STARTING         ║");
        System.out.println("╚════════════════════════════════════════════════════════════╝");

        try {
            // Initialize Spark
            initializeSpark();

            // Task 1: Load Data
            Dataset<Row> logisticsData = loadData();
            logisticsData.cache(); // Cache for multiple operations

            // Task 2: Asset Utilization Score
            Dataset<Row> assetScores = calculateAssetUtilizationScore(logisticsData);

            // Task 3: Top Delay Reasons
            Dataset<Row> delayReasons = findTopDelayReasons(logisticsData);

            // Task 4: Route Performance Ranking
            Dataset<Row> routeRanking = calculateRoutePerformanceRanking(logisticsData);

            // Task 5: Save Results to HDFS
            saveResultsToHDFS(assetScores, delayReasons, routeRanking);

            // Generate and save report
            generateReport();

            System.out.println("\n╔════════════════════════════════════════════════════════════╗");
            System.out.println("║     LOGISTICS BATCH PROCESSING PIPELINE - COMPLETED        ║");
            System.out.println("║                                                            ║");
            System.out.println("║     📊 Report generated and saved to HDFS                  ║");
            System.out.println("║     📁 Results saved as Parquet + CSV                      ║");
            System.out.println("╚════════════════════════════════════════════════════════════╝");

        } catch (Exception e) {
            System.err.println("Error in batch processing pipeline: " + e.getMessage());
            e.printStackTrace();
        } finally {
            if (spark != null) {
                spark.stop();
            }
        }
    }

    public static void main(String[] args) {
        // Default HDFS paths
        String inputPath = "hdfs://namenode:9000/data/logistics_data.csv";
        String outputPath = "hdfs://namenode:9000/output/batch_results";

        // Allow override from command line arguments
        if (args.length >= 1) {
            inputPath = args[0];
        }
        if (args.length >= 2) {
            outputPath = args[1];
        }

        LogisticsBatchProcessor processor = new LogisticsBatchProcessor(inputPath, outputPath);
        processor.runBatchPipeline();
    }
}
