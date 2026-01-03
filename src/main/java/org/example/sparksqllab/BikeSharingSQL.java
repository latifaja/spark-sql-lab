package org.example.sparksqllab;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class BikeSharingSQL {

    public static void main(String[] args) {

        // 1. Create Spark Session
        SparkSession spark = SparkSession.builder()
                .appName("Bike Sharing Spark SQL")
                .master("local[*]")
                .config("spark.ui.enabled", "false")  // désactive UI
                // désactive tous les sinks de metrics
                .config("spark.metrics.conf.*.sink.servlet.class", "")
                .config("spark.metrics.conf.*.sink.servlet.path", "")
                .config("spark.metrics.conf.*.sink.jmx.class", "")
                .config("spark.metrics.conf.*.sink.graphite.class", "")
                .getOrCreate();



        // 2. Load CSV file
        Dataset<Row> df = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("bike_sharing.csv");

        // ================================
        // 1. Data Loading & Exploration
        // ================================

        // Display schema
        df.printSchema();

        // Show first 5 rows
        df.show(5);

        // Number of rentals
        System.out.println("Total rentals: " + df.count());

        // ================================
        // 2. Create Temporary View
        // ================================
        df.createOrReplaceTempView("bike_rentals_view");

        // ================================
        // 3. Basic SQL Queries
        // ================================

        // 1. Rentals longer than 30 minutes
        spark.sql(
                "SELECT * FROM bike_rentals_view WHERE duration_minutes > 30"
        ).show();

        // 2. Rentals starting at Station A
        spark.sql(
                "SELECT * FROM bike_rentals_view WHERE start_station = 'Station A'"
        ).show();

        // 3. Total revenue
        spark.sql(
                "SELECT SUM(price) AS total_revenue FROM bike_rentals_view"
        ).show();

        // ================================
        // 4. Aggregation Queries
        // ================================

        // 1. Rentals per start station
        spark.sql(
                "SELECT start_station, COUNT(*) AS rentals_count " +
                        "FROM bike_rentals_view " +
                        "GROUP BY start_station"
        ).show();

        // 2. Average duration per station
        spark.sql(
                "SELECT start_station, AVG(duration_minutes) AS avg_duration " +
                        "FROM bike_rentals_view " +
                        "GROUP BY start_station"
        ).show();

        // 3. Station with highest rentals
        spark.sql(
                "SELECT start_station, COUNT(*) AS rentals_count " +
                        "FROM bike_rentals_view " +
                        "GROUP BY start_station " +
                        "ORDER BY rentals_count DESC LIMIT 1"
        ).show();

        // ================================
        // 5. Time-Based Analysis
        // ================================

        // 1. Extract hour
        spark.sql(
                "SELECT rental_id, hour(start_time) AS start_hour " +
                        "FROM bike_rentals_view"
        ).show();

        // 2. Rentals per hour (peak hours)
        spark.sql(
                "SELECT hour(start_time) AS hour, COUNT(*) AS rentals " +
                        "FROM bike_rentals_view " +
                        "GROUP BY hour(start_time) " +
                        "ORDER BY rentals DESC"
        ).show();

        // 3. Most popular station in the morning (7–12)
        spark.sql(
                "SELECT start_station, COUNT(*) AS rentals " +
                        "FROM bike_rentals_view " +
                        "WHERE hour(start_time) BETWEEN 7 AND 12 " +
                        "GROUP BY start_station " +
                        "ORDER BY rentals DESC LIMIT 1"
        ).show();

        // ================================
        // 6. User Behavior Analysis
        // ================================

        // 1. Average age
        spark.sql(
                "SELECT AVG(age) AS average_age FROM bike_rentals_view"
        ).show();

        // 2. Users by gender
        spark.sql(
                "SELECT gender, COUNT(*) AS count " +
                        "FROM bike_rentals_view " +
                        "GROUP BY gender"
        ).show();

        // 3. Most active age group
        spark.sql(
                "SELECT " +
                        "CASE " +
                        " WHEN age BETWEEN 18 AND 30 THEN '18-30' " +
                        " WHEN age BETWEEN 31 AND 40 THEN '31-40' " +
                        " WHEN age BETWEEN 41 AND 50 THEN '41-50' " +
                        " ELSE '51+' " +
                        "END AS age_group, COUNT(*) AS rentals " +
                        "FROM bike_rentals_view " +
                        "GROUP BY age_group " +
                        "ORDER BY rentals DESC"
        ).show();

        // Stop Spark
        spark.stop();
    }
}
