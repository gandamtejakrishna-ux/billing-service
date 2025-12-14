//package com.energy
//
//import com.typesafe.config.ConfigFactory
//import org.apache.spark.sql.{SparkSession, DataFrame, Row}
//import org.apache.spark.sql.functions._
//import java.sql.DriverManager
//import java.time.{LocalDate, YearMonth}
//import java.time.format.DateTimeFormatter
//
//object MonthlyBillingJob {
//
//  /**
//   * Usage:
//   *  - packaged jar and run via spark-submit
//   *  - relies on application.conf for DB + S3 config
//   *
//   * Behavior:
//   *  - reads parquet for target billing month
//   *  - verifies completeness (optional check by days present)
//   *  - aggregates consumption per household
//   *  - joins household -> customer -> billing_plan for rate calculation
//   *  - upserts results into billing_history
//   *  - idempotent via unique constraint (household_id, billing_month)
//   */
//
//  def main(args: Array[String]): Unit = {
//    val config = ConfigFactory.load()
//
//    // targetMonth optional arg: "yyyy-MM" else previous month
//    import java.time.LocalDate
//    import java.time.format.DateTimeFormatter
//
//    // Always bill current month dynamically
//    val targetMonthStr = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyy-MM"))
//
//    println(s"[INFO] Billing for month = $targetMonthStr")
//
//    println(s"[INFO] Target billing month = $targetMonthStr")
//
//    val spark = SparkSession.builder()
//      .appName(s"MonthlyBillingJob-$targetMonthStr")
//      .master("local[*]") // change in prod
//      .config("spark.sql.shuffle.partitions", config.getString("spark.shufflePartitions"))
//      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
//      .config("spark.hadoop.fs.s3a.access.key", config.getString("s3.access_key"))
//      .config("spark.hadoop.fs.s3a.secret.key", config.getString("s3.secret_key"))
//      .config("spark.hadoop.fs.s3a.endpoint", config.getString("s3.endpoint"))
//      .getOrCreate()
//
//    import spark.implicits._
//
//    val basePath = s"s3a://${config.getString("s3.bucket")}/${config.getString("s3.basePath")}"
//
//    // MySQL
//    val jdbcUrl = config.getString("mysql.url")
//    val user    = config.getString("mysql.user")
//    val pass    = config.getString("mysql.password")
//
//
//
//    // parse year-month
//    val ym = YearMonth.parse(targetMonthStr, DateTimeFormatter.ofPattern("yyyy-MM"))
//    val monthStart = ym.atDay(1)
//    val monthEnd = ym.atEndOfMonth()
//
//    // --- completeness check: require at least N days of data present (configurable) ---
//    val requiredDays = config.getInt("billing.required_days_for_month") // e.g. 28
//    val parquetMonthPath = s"$basePath/meter_readings/event_day=${ym.toString}" // assume event_day partition yyyy-MM
//
//    // If your partitioning is different (household_id=...), adapt basePath usage below.
//    println(s"[INFO] Reading parquet for month from basePath=$basePath, ym=$ym")
//
//    // Read parquet for the month (use wildcard for day partitions)
//    val monthParquetGlob = s"$basePath/meter_readings/*${ym.getYear}-${f"${ym.getMonthValue}%02d"}*"
//    // safer: use basePath and mergeSchema true
//    val rawDf = try {
//      spark.read
//        .option("mergeSchema", "true")
//        .parquet(monthParquetGlob)
//    } catch {
//      case e: Exception =>
//        println(s"[ERROR] Failed to read month parquet: ${e.getMessage}")
//        spark.stop()
//        throw e
//    }
//
//    // Count distinct event_day (if you have event_day column)
//    val daysPresent = rawDf.select(date_format(from_unixtime(col("timestamp")/1000), "yyyy-MM-dd").alias("event_day"))
//      .distinct()
//      .count()
//
//    println(s"[INFO] Days present in month data = $daysPresent")
//
//    if (daysPresent < requiredDays) {
//      println(s"[WARN] Data completeness check failed: only $daysPresent days (< $requiredDays). Aborting monthly billing.")
//      spark.stop()
//      System.exit(2)
//    }
//
//    // --- Aggregate consumption per household for the month ---
//    val aggregated = rawDf
//      .withColumn("billing_month", lit(targetMonthStr))
//      .groupBy("household_id", "billing_month")
//      .agg(
//        sum(col("consumption_kwh")).alias("total_kwh")
//      )
//      .withColumnRenamed("household_id", "hh_id")
//
//    // --- Read dimension tables from MySQL (household, customer, billing_plan) ---
//    def jdbcTable(table: String) = spark.read
//      .format("jdbc")
//      .option("url", jdbcUrl)
//      .option("dbtable", table)
//      .option("user", user)
//      .option("password", pass)
//      .load()
//
//    val householdDf = jdbcTable("household").select(
//      col("household_id").alias("hh_id"),
//      col("customer_id"),
//      col("billing_plan_id")
//    )
//
//    val customerDf = jdbcTable("customer").select(
//      col("customer_id"),
//      col("name"),
//      col("email")
//    )
//
//    val planDf = jdbcTable("billing_plan").select(
//      col("plan_id"),
//      col("plan_name"),
//      col("rate_per_kwh"),
//      col("fixed_charge"),
//      col("tax_pct")
//    )
//
//    // --- Join dims and calculate billed amount ---
//    val joined = aggregated
//      .join(householdDf, Seq("hh_id"), "left")
//      .join(planDf, aggregated("hh_id") === householdDf("hh_id") && planDf("plan_id") === householdDf("billing_plan_id"), "left")
//      // ensure we have numeric defaults if plan missing
//      .withColumn("rate_per_kwh", coalesce(col("rate_per_kwh"), lit(0.12)))
//      .withColumn("fixed_charge", coalesce(col("fixed_charge"), lit(0.0)))
//      .withColumn("tax_pct", coalesce(col("tax_pct"), lit(0.0)))
//      .withColumn("total_amount",
//        (col("total_kwh") * col("rate_per_kwh")) + col("fixed_charge")
//      )
//      .withColumn("tax_amount", col("total_amount") * col("tax_pct") / 100.0)
//      .withColumn("grand_total", col("total_amount") + col("tax_amount"))
//      .select(
//        col("hh_id").cast("long").alias("household_id"),
//        col("billing_month"),
//        col("total_kwh").alias("total_consumption_kwh"),
//        col("grand_total").alias("total_amount"),
//        current_timestamp().alias("generated_at")
//      )
//
//    // --- Write into billing_history (idempotent, on duplicate key update) ---
//    MysqlFastWriter.writeFastUpsert(
//      joined, "billing_history", jdbcUrl, user, pass
//    )
//
//    println("[INFO] Monthly billing completed successfully.")
//    spark.stop()
//  }
//}
//package com.energy
//
//import com.typesafe.config.ConfigFactory
//import org.apache.spark.sql.{SparkSession}
//import org.apache.spark.sql.functions._
//import java.time.{LocalDate, YearMonth}
//import java.time.format.DateTimeFormatter
//
//object MonthlyBillingJob {
//
//  def main(args: Array[String]): Unit = {
//
//    val config = ConfigFactory.load()
//
//    // Use this month dynamically if no argument passed
//    val targetMonthStr = if (args.nonEmpty) args(0) else {
//      val now = LocalDate.now()
//      YearMonth.from(now).format(DateTimeFormatter.ofPattern("yyyy-MM"))
//    }
//
//    println(s"[INFO] Billing for month = $targetMonthStr")
//
////    val spark = SparkSession.builder()
////      .appName(s"MonthlyBillingJob-$targetMonthStr")
////      .master("local[*]")
////      .config("spark.sql.shuffle.partitions", config.getString("spark.shufflePartitions"))
////      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
////      .config("spark.hadoop.fs.s3a.access.key", config.getString("s3.access_key"))
////      .config("spark.hadoop.fs.s3a.secret.key", config.getString("s3.secret_key"))
////      .config("spark.hadoop.fs.s3a.endpoint", config.getString("s3.endpoint"))
////      .getOrCreate()
//
//    val spark = SparkSession.builder()
//      .appName(s"MonthlyBillingJob-$targetMonthStr")
//      .master("local[*]")
//      .config("spark.sql.shuffle.partitions", config.getString("spark.shufflePartitions"))
//      .config("spark.sql.parquet.enableVectorizedReader", "true")
//            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
//            .config("spark.hadoop.fs.s3a.access.key", config.getString("s3.access_key"))
//            .config("spark.hadoop.fs.s3a.secret.key", config.getString("s3.secret_key"))
//            .config("spark.hadoop.fs.s3a.endpoint", config.getString("s3.endpoint"))
//      .config("spark.sql.parquet.filterPushdown", "true")
//      .config("spark.hadoop.fs.s3a.connection.maximum", "200")
//      .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
//      .getOrCreate()
//
//    import spark.implicits._
//
//    val basePath = s"s3a://${config.getString("s3.bucket")}/${config.getString("s3.basePath")}"
//    val jdbcUrl  = config.getString("mysql.url")
//    val user     = config.getString("mysql.user")
//    val pass     = config.getString("mysql.password")
//
//    val ym = YearMonth.parse(targetMonthStr, DateTimeFormatter.ofPattern("yyyy-MM"))
//    // Meter readings table root
//    val meterRoot = s"$basePath/meter_readings"
//
//    // Month folder
//    val monthPath = s"$meterRoot/event_month=${ym.toString}"
//
//    println(s"[INFO] Reading parquet from → $monthPath/event_day=*")
//
//    val rawDf = spark.read
//      .option("mergeSchema", "false")
//      .option("basePath", meterRoot)
//      .parquet(s"$monthPath/event_day=*")
//      .select("timestamp", "household_id", "consumption_kwh")
//
//    val daysPresent = rawDf
//      .select(date_format(from_unixtime(col("timestamp") / 1000), "yyyy-MM-dd").alias("day"))
//      .distinct()
//      .count()
//
//    println(s"[INFO] Days present = $daysPresent")
//
//    val requiredDays = config.getInt("billing.required_days_for_month")
//    if (daysPresent < requiredDays) {
//      println(s"[WARN] Only $daysPresent days (< $requiredDays). Skipping billing.")
//      spark.stop()
//      return
//    }
//
//    // Aggregate total consumption
//    val aggregated = rawDf
//      .withColumn("billing_month", lit(targetMonthStr))
//      .groupBy("household_id", "billing_month")
//      .agg(sum("consumption_kwh").alias("total_kwh"))
//
//    // Since no billing_plan table exists, use default rate = 0.12
//    val finalBill = aggregated
//      .withColumn("rate", lit(0.12))
//      .withColumn("total_amount", col("total_kwh") * col("rate"))
//      .withColumn("generated_at", current_timestamp())
//      .select(
//        col("household_id"),
//        col("billing_month"),
//        col("total_kwh").alias("total_consumption_kwh"),
//        col("total_amount"),
//        col("generated_at")
//      )
//
//    // Write into MySQL billing_history
//    MysqlFastWriter.writeFastUpsert(
//      finalBill,
//      "billing_history",
//      jdbcUrl,
//      user,
//      pass
//    )
//
//    println("[INFO] Monthly billing completed successfully.")
//    spark.stop()
//  }
//}
//package com.energy
//
//import org.apache.spark.sql.SparkSession
//import com.typesafe.config.ConfigFactory
//import org.apache.spark.sql.functions._
//import java.time.{LocalDate, YearMonth}
//import java.time.format.DateTimeFormatter
//import scala.util.{Try, Success, Failure}
//
//object MonthlyBillingJob {
//
//  def main(args: Array[String]): Unit = {
//    val config = ConfigFactory.load()
//
//    // Use this month dynamically if no argument passed
//    val targetMonthStr = if (args.nonEmpty) args(0) else {
//      val now = LocalDate.now()
//      YearMonth.from(now).format(DateTimeFormatter.ofPattern("yyyy-MM"))
//    }
//
//    println(s"[INFO] Billing for month = $targetMonthStr")
//
//    var spark: SparkSession = null
//
//    try {
//      // -------------------------------------------------------
//      // OPTIMIZED SPARK CONFIG FOR S3A
//      // -------------------------------------------------------
//      spark = SparkSession.builder()
//        .appName(s"MonthlyBillingJob-$targetMonthStr")
//        .master("local[*]")
//
//        // ⚡ CORE SPARK SETTINGS
//        .config("spark.sql.shuffle.partitions", config.getString("spark.shufflePartitions"))
//        .config("spark.default.parallelism", "32")
//
//        // ⚡ PARQUET OPTIMIZATION
//        .config("spark.sql.parquet.enableVectorizedReader", "true")
//        .config("spark.sql.parquet.filterPushdown", "true")
//        .config("spark.sql.parquet.compression.codec", "snappy")
//        .config("spark.sql.files.maxPartitionBytes", "134217728") // 128MB
//
//        // ⚡ S3A CONFIGURATION
//        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
//        .config("spark.hadoop.fs.s3a.access.key", config.getString("s3.access_key"))
//        .config("spark.hadoop.fs.s3a.secret.key", config.getString("s3.secret_key"))
//        .config("spark.hadoop.fs.s3a.endpoint", config.getString("s3.endpoint"))
//        .config("spark.hadoop.fs.s3a.region", config.getString("s3.region"))
//        .config("spark.hadoop.fs.s3a.path.style.access", "true")
//        .config("spark.hadoop.fs.s3a.ssl.enabled", "true")
//
//        // ⚡ S3A CONNECTION POOLING
//        .config("spark.hadoop.fs.s3a.connection.maximum", "200")
//        .config("spark.hadoop.fs.s3a.threads.max", "32")
//        .config("spark.hadoop.fs.s3a.threads.core", "16")
//        .config("spark.hadoop.fs.s3a.threads.keepalive", "120")
//
//        // ⚡ S3A SOCKET OPTIMIZATION
//        .config("spark.hadoop.fs.s3a.socket.send.buffer", "131072")  // 128KB
//        .config("spark.hadoop.fs.s3a.socket.recv.buffer", "131072")  // 128KB
//
//        // ⚡ S3A REQUEST OPTIMIZATION
//        .config("spark.hadoop.fs.s3a.connection.timeout", "10000")   // 10s
//        .config("spark.hadoop.fs.s3a.request.timeout", "15000")      // 15s
//        .config("spark.hadoop.fs.s3a.tcp.keepalive", "true")
//        .config("spark.hadoop.fs.s3a.list.threads.num", "32")
//        .config("spark.hadoop.fs.s3a.readahead.range", "256k")
//
//        // ⚡ MAPREDUCE SETTINGS
//        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
//        .config("spark.hadoop.mapreduce.fileoutputcommitter.cleanup.skipped", "true")
//
//        // ⚡ MEMORY & PERFORMANCE
//        .config("spark.driver.memory", "4g")
//        .config("spark.executor.memory", "4g")
//        .config("spark.driver.maxResultSize", "2g")
//        .config("spark.network.timeout", "600s")
//        .config("spark.sql.broadcastTimeout", "300")
//
//        .getOrCreate()
//
//      spark.sparkContext.setLogLevel("WARN")
//
//      import spark.implicits._
//
//      val basePath = s"s3a://${config.getString("s3.bucket")}/${config.getString("s3.basePath")}"
//      val jdbcUrl  = config.getString("mysql.url")
//      val user     = config.getString("mysql.user")
//      val pass     = config.getString("mysql.password")
//
//      val ym = YearMonth.parse(targetMonthStr, DateTimeFormatter.ofPattern("yyyy-MM"))
//      val meterRoot = s"$basePath/meter_readings"
//      val monthPath = s"$meterRoot/event_month=${ym.toString}"
//
//      println(s"[INFO] Reading parquet from → $monthPath/event_day=*")
//      println(s"[INFO] Base path: $basePath")
//
//      // -------------------------------------------------------
//      // READ WITH TIMEOUT HANDLING
//      // -------------------------------------------------------
//      val readStart = System.currentTimeMillis()
//
//      val rawDf = Try {
//        spark.read
//          .option("mergeSchema", "false")
//          .option("basePath", meterRoot)
//          .option("pathGlobFilter", "*.parquet")
//          .parquet(s"$monthPath/event_day=*")
//          .select("timestamp", "household_id", "consumption_kwh")
//      } match {
//        case Success(df) =>
//          println(s"[INFO] ✅ Parquet read successful in ${System.currentTimeMillis() - readStart}ms")
//          df
//        case Failure(e) =>
//          println(s"[ERROR] ❌ Failed to read parquet: ${e.getMessage}")
//          e.printStackTrace()
//          throw e
//      }
//
//      // -------------------------------------------------------
//      // VALIDATE DATA AVAILABILITY
//      // -------------------------------------------------------
//      println("[INFO] Counting records...")
//      val recordCount = rawDf.count()
//      println(s"[INFO] Total records: $recordCount")
//
//      if (recordCount == 0) {
//        println("[WARN] No records found in parquet files. Exiting.")
//        spark.stop()
//        return
//      }
//
//      // -------------------------------------------------------
//      // CHECK DAYS PRESENT
//      // -------------------------------------------------------
//      val daysPresent = rawDf
//        .select(date_format(from_unixtime(col("timestamp") / 1000), "yyyy-MM-dd").alias("day"))
//        .distinct()
//        .count()
//
//      println(s"[INFO] Days present = $daysPresent")
//
//      val requiredDays = config.getInt("billing.required_days_for_month")
//      if (daysPresent < requiredDays) {
//        println(s"[WARN] Only $daysPresent days (< $requiredDays). Skipping billing.")
//        spark.stop()
//        return
//      }
//
//      // -------------------------------------------------------
//      // AGGREGATE & CALCULATE BILLS
//      // -------------------------------------------------------
//      println("[INFO] Aggregating consumption...")
//      val aggregated = rawDf
//        .withColumn("billing_month", lit(targetMonthStr))
//        .groupBy("household_id", "billing_month")
//        .agg(sum("consumption_kwh").alias("total_kwh"))
//        .cache()
//
//      val billedHouseholds = aggregated.count()
//      println(s"[INFO] Billed households: $billedHouseholds")
//
//      // -------------------------------------------------------
//      // APPLY RATE & FINAL CALCULATION
//      // -------------------------------------------------------
//      println("[INFO] Calculating final bills...")
//      val finalBill = aggregated
//        .withColumn("rate", lit(0.12))
//        .withColumn("total_amount", col("total_kwh") * col("rate"))
//        .withColumn("generated_at", current_timestamp())
//        .select(
//          col("household_id"),
//          col("billing_month"),
//          col("total_kwh").alias("total_consumption_kwh"),
//          col("total_amount"),
//          col("generated_at")
//        )
//
//      // -------------------------------------------------------
//      // WRITE TO MYSQL
//      // -------------------------------------------------------
//      println("[INFO] Writing to MySQL...")
//      val writeStart = System.currentTimeMillis()
//
//      MysqlFastWriter.writeFastUpsert(
//        finalBill,
//        "billing_history",
//        jdbcUrl,
//        user,
//        pass
//      )
//
//      println(s"[INFO] ✅ MySQL write completed in ${System.currentTimeMillis() - writeStart}ms")
//      println("[INFO] ✅ Monthly billing completed successfully.")
//
//    } catch {
//      case e: Exception =>
//        println(s"[ERROR] Job failed: ${e.getMessage}")
//        e.printStackTrace()
//    } finally {
//      if (spark != null) {
//        println("[INFO] Stopping Spark session...")
//        spark.stop()
//        println("[INFO] Spark stopped.")
//      }
//    }
//  }
//}


//package com.energy
//
//import com.smartgrid.billing.BillingService.{config, logger, s3AccessKey, s3Endpoint, s3SecretKey}
//import org.apache.spark.sql.{DataFrame, SparkSession}
//import org.apache.spark.sql.functions._
//import com.typesafe.config.ConfigFactory
//
//import java.time.{LocalDate, YearMonth}
//import java.time.format.DateTimeFormatter
//import scala.util.{Failure, Success, Try}
//
//// ============================================================
//// SHARED CONFIG & UTILITIES
//// ============================================================
//object BillingConfig {
//  private val config = ConfigFactory.load()
//  private val logger = org.apache.log4j.LogManager.getLogger(this.getClass)
//
//  // MySQL Configuration
//  private val mysqlDriver = config.getString("mysql.driver")
//  private val mysqlUrl = config.getString("mysql.url")
//  private val mysqlUser = config.getString("mysql.user")
//  private val mysqlPassword = config.getString("mysql.password")
//
//  // Table names
//  private val tableBillingHistory = config.getString("mysql.table.billing_history")
//  private val tableHousehold = config.getString("mysql.table.household")
//  private val tableCustomer = config.getString("mysql.table.customer")
//  private val tableBillingPlan = config.getString("mysql.table.billing_plan")
//
//  // S3 Configuration
//  private val s3Bucket = config.getString("s3.bucket")
//  private val s3BasePath = config.getString("s3.basePath")
//  private val s3Region = config.getString("s3.region")
//  private val s3AccessKey = config.getString("s3.access_key")
//  private val s3SecretKey = config.getString("s3.secret_key")
//  private val s3Endpoint = config.getString("s3.endpoint")
//
//  // Parquet path
//  private val parquetPath = config.getString("app.parquetPath")
//
//  // Billing configuration
//  private val billingMonth = config.getString("app.billingMonth")
//
//  def getConfig() = ConfigFactory.load()
//
//  def createSparkSession(appName: String = "billing-service"): SparkSession = {
//    logger.error("inside create spark session")
//    SparkSession.builder()
//      .appName(appName)
//      .master(config.getString("spark.master"))
//      .config("spark.sql.shuffle.partitions", config.getInt("spark.shufflePartitions"))
//      .config("spark.sql.adaptive.enabled", "true")
//
//      // ----- S3A FIX -----
//      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
//      .config("spark.hadoop.fs.s3a.aws.credentials.provider",
//        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
//      .config("spark.hadoop.fs.s3a.access.key", s3AccessKey)
//      .config("spark.hadoop.fs.s3a.secret.key", s3SecretKey)
//      .config("spark.hadoop.fs.s3a.endpoint", s3Endpoint)
//      .config("spark.hadoop.fs.s3a.path.style.access", "true")
//      .config("spark.hadoop.fs.s3a.connection.timeout", "5000")
//      .config("spark.hadoop.fs.s3a.attempts.maximum", "3")
//      .config("spark.hadoop.fs.s3a.retry.limit", "3")
//      .config("spark.hadoop.fs.s3a.paging.maximum", "1000")
//      // Recommended
//      .config("spark.hadoop.fs.s3a.list.version", "2")
//      .config("spark.hadoop.fs.s3a.directory.marker.policy", "keep")
//      .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
//      .config("spark.hadoop.fs.s3a.fast.upload", "true")
//
//      .getOrCreate()
//  }
//}
//
//// ============================================================
//// DAILY BILLING JOB
//// ============================================================
//object DailyBillingJob {
//
//  def main(args: Array[String]): Unit = {
//    val config = ConfigFactory.load()
//    val today = LocalDate.now().toString
//
//    println(s"[INFO] Running Daily Billing Job for Date = $today")
//
//    var spark: SparkSession = null
//
//    try {
//      spark = BillingConfig.createSparkSession(s"DailyBillingJob-$today")
//      spark.sparkContext.setLogLevel("WARN")
//
//      // -------------------------------------------------------
//      // CONFIG
//      // -------------------------------------------------------
//      val basePath = s"s3a://${config.getString("s3.bucket")}/${config.getString("s3.basePath")}"
//      val jdbcUrl  = config.getString("mysql.url")
//      val user     = config.getString("mysql.user")
//      val pass     = config.getString("mysql.password")
//
//      val meterRoot = s"$basePath/meter_readings"
//
//      println(s"[INFO] Reading from meter_readings for today...")
//
//      // -------------------------------------------------------
//      // READ PARQUET (TODAY'S DATA ONLY)
//      // -------------------------------------------------------
//      println("[INFO] Loading parquet files...")
//      val readStart = System.currentTimeMillis()
//
//      val rawDf = spark.read
//        .option("mergeSchema", "false")
//        .option("basePath", meterRoot)
//        .parquet(s"$meterRoot/event_month=*/event_day=$today")
//        .select("timestamp", "household_id", "consumption_kwh")
//
//      println("[INFO] Counting parquet records (with timeout)...")
//
//      // -------------------------------------------------------
//      // READ DIMENSION TABLES
//      // -------------------------------------------------------
//      println("[INFO] Loading household table...")
//      val householdDf = spark.read
//        .format("jdbc")
//        .option("url", jdbcUrl)
//        .option("dbtable", "household")
//        .option("user", user)
//        .option("password", pass)
//        .option("numPartitions", "4")
//        .option("fetchsize", "10000")
//        .load()
//
//      println("[INFO] Loading billing_plan table...")
//      val planDf = spark.read
//        .format("jdbc")
//        .option("url", jdbcUrl)
//        .option("dbtable", "billing_plan")
//        .option("user", user)
//        .option("password", pass)
//        .option("numPartitions", "4")
//        .option("fetchsize", "10000")
//        .load()
//
//      // -------------------------------------------------------
//      // DAILY AGGREGATION & BILLING
//      // -------------------------------------------------------
//      println("[INFO] Aggregating daily consumption...")
//      val aggStart = System.currentTimeMillis()
//
//      val dailyAgg = rawDf
//        .withColumn("bill_date", lit(today))
//        .groupBy("household_id", "bill_date")
//        .agg(sum("consumption_kwh").alias("daily_kwh"))
//        .repartition(32)
//
//      val dailyJoined = dailyAgg
//        .join(householdDf, "household_id")
//        .join(planDf, col("plan_id") === lit(1))
//        .withColumn("daily_amount", col("daily_kwh") * col("rate_per_kwh") + col("fixed_charge"))
//        .withColumn("generated_at", current_timestamp())
//        .select(
//          col("household_id"),
//          col("bill_date"),
//          col("daily_kwh"),
//          col("daily_amount"),
//          col("generated_at")
//        )
//
//      println("[INFO] Writing daily billing records...")
//      val writeStart = System.currentTimeMillis()
//
//      Try {
//        MysqlFastWriter.writeFast(dailyJoined, "daily_billing_history", jdbcUrl, user, pass)
//        val writeElapsed = System.currentTimeMillis() - writeStart
//        println(s"[INFO] ✅ Daily billing written (${writeElapsed}ms)")
//      } match {
//        case Success(_) =>
//        case Failure(e) =>
//          println(s"[ERROR] Daily billing failed: ${e.getMessage}")
//          e.printStackTrace()
//          throw e
//      }
//
//      println("[INFO] ✅✅✅ Daily Billing Completed Successfully. ✅✅✅")
//
//    } catch {
//      case e: Exception =>
//        println(s"[ERROR] Job failed: ${e.getMessage}")
//        e.printStackTrace()
//    } finally {
//      if (spark != null) {
//        println("[INFO] Stopping Spark...")
//        spark.stop()
//        println("[INFO] Done.")
//      }
//    }
//  }
//}
//
//// ============================================================
//// MONTHLY BILLING JOB
//// ============================================================
//object MonthlyBillingJob {
//
//  def main(args: Array[String]): Unit = {
//    val config = ConfigFactory.load()
//
//    val targetMonthStr = if (args.nonEmpty) args(0) else {
//      YearMonth.now().format(DateTimeFormatter.ofPattern("yyyy-MM"))
//    }
//
//    println(s"[INFO] Running Monthly Billing Job for Month = $targetMonthStr")
//
//    var spark: SparkSession = null
//
//    try {
//      spark = BillingConfig.createSparkSession(s"MonthlyBillingJob-$targetMonthStr")
//      spark.sparkContext.setLogLevel("WARN")
//
//      // -------------------------------------------------------
//      // CONFIG
//      // -------------------------------------------------------
//      val basePath = s"s3a://${config.getString("s3.bucket")}/${config.getString("s3.basePath")}"
//      val jdbcUrl  = config.getString("mysql.url")
//      val user     = config.getString("mysql.user")
//      val pass     = config.getString("mysql.password")
//
//      val ym = YearMonth.parse(targetMonthStr, DateTimeFormatter.ofPattern("yyyy-MM"))
//      val meterRoot = s"$basePath/meter_readings"
//      val monthPath = s"$meterRoot/event_month=${ym.toString}"
//
//      println(s"[INFO] Reading from → $monthPath/event_day=*")
//
//      // -------------------------------------------------------
//      // READ PARQUET (FULL MONTH)
//      // -------------------------------------------------------
//      println("[INFO] Loading parquet files (may take a few minutes)...")
//      val readStart = System.currentTimeMillis()
//
//      val rawDf = spark.read
//        .option("mergeSchema", "false")
//        .option("basePath", meterRoot)
//        .parquet(s"$monthPath/event_day=*")
//        .select("timestamp", "household_id", "consumption_kwh")
//
//      println("[INFO] Counting parquet records (with timeout)...")
//
//      // -------------------------------------------------------
//      // READ DIMENSION TABLES
//      // -------------------------------------------------------
//      println("[INFO] Loading household table...")
//      val householdDf = spark.read
//        .format("jdbc")
//        .option("url", jdbcUrl)
//        .option("dbtable", "household")
//        .option("user", user)
//        .option("password", pass)
//        .option("numPartitions", "4")
//        .option("fetchsize", "10000")
//        .load()
//
//      println("[INFO] Loading billing_plan table...")
//      val planDf = spark.read
//        .format("jdbc")
//        .option("url", jdbcUrl)
//        .option("dbtable", "billing_plan")
//        .option("user", user)
//        .option("password", pass)
//        .option("numPartitions", "4")
//        .option("fetchsize", "10000")
//        .load()
//
//      // -------------------------------------------------------
//      // AGGREGATE — FULL MONTH TOTAL
//      // -------------------------------------------------------
//      println("[INFO] Aggregating monthly consumption...")
//      val aggStart = System.currentTimeMillis()
//
//      val monthlyAgg = rawDf
//        .withColumn("billing_month", lit(targetMonthStr))
//        .groupBy("household_id", "billing_month")
//        .agg(sum("consumption_kwh").alias("full_kwh"))
//        .repartition(32)
//
//      println("[INFO] ✅ Monthly aggregation complete")
//
//      // -------------------------------------------------------
//      // LOAD ALREADY BILLED RECORDS
//      // -------------------------------------------------------
//      println("[INFO] Loading already billed records...")
//
//      val alreadyBilled = Try {
//        spark.read
//          .format("jdbc")
//          .option("url", jdbcUrl)
//          .option("dbtable", "monthly_billing_history")
//          .option("user", user)
//          .option("password", pass)
//          .option("numPartitions", "4")
//          .option("fetchsize", "10000")
//          .load()
//          .filter(col("billing_month") === targetMonthStr)
//          .select("household_id", "total_consumption_kwh", "total_amount")
//      } match {
//        case Success(df) =>
//          println("[INFO] Found existing bills")
//          df
//        case Failure(e) =>
//          println(s"[WARN] No existing bills: ${e.getMessage}")
//          spark.createDataFrame(Seq[(Long, Double, Double)]()).toDF("household_id", "total_consumption_kwh", "total_amount")
//      }
//
//      // -------------------------------------------------------
//      // CALCULATE MONTHLY DELTA (INCREMENTAL)
//      // -------------------------------------------------------
//      println("[INFO] Calculating monthly delta...")
//
//      val monthlyFull = monthlyAgg
//        .join(householdDf, "household_id")
//        .join(planDf, col("plan_id") === lit(1))
//
//      val monthlyDelta = monthlyFull
//        .join(alreadyBilled, Seq("household_id"), "left")
//        .na.fill(0, Seq("total_consumption_kwh", "total_amount"))
//        .withColumn("delta_kwh", col("full_kwh") - col("total_consumption_kwh"))
//        .withColumn("subtotal", col("delta_kwh") * col("rate_per_kwh"))
//        .withColumn("tax", col("subtotal") * col("tax_pct") / 100)
//        .withColumn("delta_amount", col("subtotal") + col("fixed_charge") + col("tax"))
//        .filter(col("delta_kwh") > 0)
//        .withColumn("generated_at", current_timestamp())
//        .select(
//          col("household_id"),
//          col("billing_month"),
//          col("delta_kwh").alias("total_consumption_kwh"),
//          col("delta_amount").alias("total_amount"),
//          col("generated_at")
//        )
//        .coalesce(8)
//
//      println("[INFO] Writing monthly incremental bills...")
//      val writeStart = System.currentTimeMillis()
//
//      Try {
//        MysqlFastWriter.writeFastUpsert_Incremental(monthlyDelta, "monthly_billing_history", jdbcUrl, user, pass)
//        val writeElapsed = System.currentTimeMillis() - writeStart
//        println(s"[INFO] ✅ Monthly bills written (${writeElapsed}ms)")
//      } match {
//        case Success(_) =>
//        case Failure(e) =>
//          println(s"[ERROR] Monthly billing failed: ${e.getMessage}")
//          e.printStackTrace()
//          throw e
//      }
//
//      println("[INFO] ✅✅✅ Monthly Billing Completed Successfully. ✅✅✅")
//
//    } catch {
//      case e: Exception =>
//        println(s"[ERROR] Job failed: ${e.getMessage}")
//        e.printStackTrace()
//    } finally {
//      if (spark != null) {
//        println("[INFO] Stopping Spark...")
//        spark.stop()
//        println("[INFO] Done.")
//      }
//    }
//  }
//}



package com.energy
import com.energy.MysqlFastWriter
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import com.typesafe.config.ConfigFactory

import java.time.{LocalDate, YearMonth}
import java.time.format.DateTimeFormatter
import scala.util.{Failure, Success, Try}

// ============================================================
// DAILY BILLING JOB (Creates new rows for each day)
// ============================================================

object DailyBillingJob {

  def main(args: Array[String]): Unit = {

    val config = ConfigFactory.load()
    val today = LocalDate.now().toString

    println(s"[INFO] Running Daily Billing Job for Date = $today")

    var spark: SparkSession = null

    try {
      spark = BillingConfig.createSparkSession(s"DailyBillingJob-$today")
      spark.sparkContext.setLogLevel("WARN")

      val basePath = s"s3a://${config.getString("s3.bucket")}/${config.getString("s3.basePath")}"
      val jdbcUrl  = config.getString("mysql.url")
      val user     = config.getString("mysql.user")
      val pass     = config.getString("mysql.password")

      val meterRoot = s"$basePath/meter_readings"

      println("[INFO] Loading parquet files...")

      // ---------- LOAD PARQUET ----------
      // ---------- LOAD PARQUET (NEW LAYOUT) ----------
      val rawDf = spark.read
        .option("mergeSchema", "false")
        .option("basePath", meterRoot)
        .option("ignoreCorruptFiles", "true")
        .parquet(s"$meterRoot/date=$today/hour=*")
        .select("timestamp", "household_id", "consumption_kwh")

      println("[DEBUG] Raw parquet read completed.")

      // Check if empty
      if (rawDf.rdd.isEmpty()) {
        println(s"[WARN] No meter readings found for $today. Skipping billing job.")
        return
      }

      println(s"[INFO] Raw DF partition count = ${rawDf.rdd.getNumPartitions}")

      // ---------- LOAD MySQL TABLES ----------
      println("[INFO] Loading household and billing_plan tables...")

      val householdDf = spark.read.format("jdbc")
        .option("url", jdbcUrl)
        .option("dbtable", "household")
        .option("user", user)
        .option("password", pass)
        .load()

      val planDf = spark.read.format("jdbc")
        .option("url", jdbcUrl)
        .option("dbtable", "billing_plan")
        .option("user", user)
        .option("password", pass)
        .load()


      // ---------- AGGREGATE DAILY ----------
      println("[INFO] Aggregating daily consumption...")

//      val rawDfSmall = rawDf.filter(col("household_id") === 10)

      val rawDfSmall = rawDf


      val dailyAgg = rawDfSmall
        .withColumn("bill_date", lit(today))
        .groupBy("household_id", "bill_date")
        .agg(sum("consumption_kwh").alias("daily_kwh"))
        .repartition(2)


      println("[INFO] Aggregation completed.")




      // ---------- JOIN ----------
      val dailyJoined = dailyAgg
        .join(
          householdDf.select("household_id", "billing_plan_id"),
          "household_id"
        )
        .join(
          broadcast(planDf),
          col("billing_plan_id") === planDf("plan_id")
        )
        .withColumn(
          "amount",
          col("daily_kwh") * col("rate_per_kwh") + col("fixed_charge")
        )
        .withColumn("generated_at", current_timestamp())
        .select(
          col("household_id"),
          col("bill_date"),
          col("daily_kwh").alias("consumption_kwh"),
          col("amount"),
          col("generated_at")
        )



      println("[INFO] Join + compute completed.")
      println("[INFO] Join + compute completed.")

      // reduce parallelism for local write/checks (safe short-term)
      spark.conf.set("spark.sql.shuffle.partitions", "8")

      // Try a very small probe — limit(1) then collect is the cheapest reliable check
      val probe = dailyJoined
        .select("household_id")    // select a narrow column to reduce data movement
        .limit(1)
        .collect()

      if (probe.isEmpty) {
        println("[WARN] No daily billing rows generated. Skipping MySQL write.")
        return
      }

      println("[INFO] Probe succeeded, there is at least one row.")

      // Show tiny sample using take (safer than show() for large shuffles)
      val sampleRows = dailyJoined.take(5)
      println("[INFO] Sample rows (up to 5):")
      sampleRows.foreach(row => println(row))

      // Optional: reduce partitions before write to control concurrency for local runs
      val dfToWrite = dailyJoined.repartition(4)


      // ---------- WRITE TO MYSQL ----------
      println("[INFO] Writing to MySQL...")

      // Prevent infinite hang on JDBC connect
      java.sql.DriverManager.setLoginTimeout(5)

      Try {
        MysqlFastWriter.writeFast(dailyJoined, "daily_billing_history", jdbcUrl, user, pass)
      } match {
        case Success(_) =>
          println("[INFO] ✅ Daily billing written successfully")

        case Failure(e) =>
          println(s"[ERROR] Daily billing failed: ${e.getMessage}")
          throw e
      }

      println("[INFO] ✅ Daily Billing Job Completed Successfully")

    } catch {
      case e: Exception =>
        println(s"[ERROR] Job failed: ${e.getMessage}")
        e.printStackTrace()

    } finally {
      Thread.sleep(10 * 60 * 1000)
      if (spark != null) spark.stop()
    }
  }
}
// ============================================================
// MONTHLY BILLING JOB (Updates existing rows for same households)
// ============================================================
object MonthlyBillingJob {

  def main(args: Array[String]): Unit = {
    val config = ConfigFactory.load()

    val targetMonthStr = if (args.nonEmpty) args(0) else {
      YearMonth.now().format(DateTimeFormatter.ofPattern("yyyy-MM"))
    }

    println(s"[INFO] Running Monthly Billing Job for Month = $targetMonthStr")

    var spark: SparkSession = null

    try {
      spark = BillingConfig.createSparkSession(s"MonthlyBillingJob-$targetMonthStr")
      spark.sparkContext.setLogLevel("WARN")

      spark.conf.set("spark.sql.broadcastTimeout", "600")
      spark.conf.set("spark.network.timeout", "600s")
      spark.conf.set("spark.executor.heartbeatInterval", "60s")

      val basePath = s"s3a://${config.getString("s3.bucket")}/${config.getString("s3.basePath")}"
      val jdbcUrl = config.getString("mysql.url")
      val user = config.getString("mysql.user")
      val pass = config.getString("mysql.password")

      val ym = YearMonth.parse(targetMonthStr, DateTimeFormatter.ofPattern("yyyy-MM"))
      val meterRoot = s"$basePath/meter_readings"
      val monthPath = s"$meterRoot/event_month=${ym.toString}"

      println(s"[INFO] Reading from → $monthPath/event_day=*")

      // ---------- LOAD PARQUET (NEW LAYOUT) ----------
      val rawDf = spark.read
        .option("mergeSchema", "false")
        .option("basePath", meterRoot)
        .option("ignoreCorruptFiles", "true")
        .parquet(s"$meterRoot/date=*/hour=*")
        .filter(
          date_format(
            to_date(from_unixtime(col("timestamp") / 1000)),
            "yyyy-MM"
          ) === targetMonthStr
        )
        .select("timestamp", "household_id", "consumption_kwh")

      println("[INFO] Parquet schema loaded. Proceeding with transformation...")

      val householdDf = spark.read
        .format("jdbc")
        .option("url", jdbcUrl)
        .option("dbtable", "household")
        .option("user", user)
        .option("password", pass)
        .option("numPartitions", "4")
        .option("fetchsize", "10000")
        .load()
        .cache()

      val planDf = spark.read
        .format("jdbc")
        .option("url", jdbcUrl)
        .option("dbtable", "billing_plan")
        .option("user", user)
        .option("password", pass)
        .option("numPartitions", "4")
        .option("fetchsize", "10000")
        .load()
        .cache()

      println("[INFO] Aggregating monthly consumption...")

      val monthlyAgg = rawDf
        .withColumn("billing_month", lit(targetMonthStr))
        .groupBy("household_id", "billing_month")
        .agg(sum("consumption_kwh").alias("full_kwh"))
        .repartition(16)

      println("[INFO] Monthly aggregation complete")

      // Load existing billed records for this month
      println("[INFO] Loading already billed records...")

      val alreadyBilled = Try {
        spark.read
          .format("jdbc")
          .option("url", jdbcUrl)
          .option("dbtable", "monthly_billing_history")
          .option("user", user)
          .option("password", pass)
          .option("numPartitions", "4")
          .option("fetchsize", "10000")
          .load()
          .filter(col("billing_month") === targetMonthStr)
          .select("household_id", "total_consumption_kwh", "total_amount")
      } match {
        case Success(df) =>
          println("[INFO] Found existing bills, will update...")
          df
        case Failure(e) =>
          println(s"[WARN] No existing bills found, creating new...")
          spark.createDataFrame(Seq[(Long, Double, Double)]()).toDF("household_id", "total_consumption_kwh", "total_amount")
      }

      println("[INFO] Calculating incremental consumption and amount...")

      val monthlyFull = monthlyAgg
        .join(
          householdDf.select("household_id", "billing_plan_id"),
          "household_id"
        )
        .join(
          broadcast(planDf),
          col("billing_plan_id") === planDf("plan_id")
        )

      val monthlyDelta = monthlyFull
        .join(alreadyBilled, Seq("household_id"), "left")
        .na.fill(0, Seq("total_consumption_kwh", "total_amount"))
        .withColumn("delta_kwh", col("full_kwh") - col("total_consumption_kwh"))
        .withColumn("subtotal", col("delta_kwh") * col("rate_per_kwh"))
        .withColumn("tax", col("subtotal") * col("tax_pct") / 100)
        .withColumn("delta_amount", col("subtotal") + col("fixed_charge") + col("tax"))
        .filter(col("delta_kwh") > 0)
        .withColumn("generated_at", current_timestamp())
        .select(
          col("household_id"),
          col("billing_month"),
          col("full_kwh").alias("total_consumption_kwh"),
          (col("total_amount") + col("delta_amount")).alias("total_amount"),
          col("generated_at")
        )
        .coalesce(8)

      println("[INFO] Writing monthly bills (INSERT or UPDATE for same household)...")

      Try {
        MysqlFastWriter.writeFastUpsert_Incremental(monthlyDelta, "monthly_billing_history", jdbcUrl, user, pass)
        println("[INFO] ✅ Monthly bills written with upsert logic")
      } match {
        case Success(_) =>
        case Failure(e) =>
          println(s"[ERROR] Monthly billing failed: ${e.getMessage}")
          throw e
      }

      println("[INFO] ✅✅✅ Monthly Billing Completed Successfully ✅✅✅")

    } catch {
      case e: Exception =>
        println(s"[ERROR] Job failed: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      if (spark != null) {
        Thread.sleep(10 * 60 * 1000)
        spark.stop()
      }
    }
  }
}

object BillingConfig {
  private val config = ConfigFactory.load()
  private val logger = org.apache.log4j.LogManager.getLogger(this.getClass)

  // MySQL Configuration
  private val mysqlDriver = config.getString("mysql.driver")
  private val mysqlUrl = config.getString("mysql.url")
  private val mysqlUser = config.getString("mysql.user")
  private val mysqlPassword = config.getString("mysql.password")

  // Table names
  private val tableBillingHistory = config.getString("mysql.table.billing_history")
  private val tableHousehold = config.getString("mysql.table.household")
  private val tableCustomer = config.getString("mysql.table.customer")
  private val tableBillingPlan = config.getString("mysql.table.billing_plan")

  // S3 Configuration
  private val s3Bucket = config.getString("s3.bucket")
  private val s3BasePath = config.getString("s3.basePath")
  private val s3Region = config.getString("s3.region")
  private val s3AccessKey = config.getString("s3.access_key")
  private val s3SecretKey = config.getString("s3.secret_key")
  private val s3Endpoint = config.getString("s3.endpoint")

  // Parquet path
  private val parquetPath = config.getString("app.parquetPath")

  // Billing configuration
  private val billingMonth = config.getString("app.billingMonth")

  def getConfig() = ConfigFactory.load()

  def createSparkSession(appName: String = "billing-service"): SparkSession = {
    logger.error("inside create spark session")
    SparkSession.builder()
      .appName(appName)
      .master(config.getString("spark.master"))
      .config("spark.sql.shuffle.partitions", config.getInt("spark.shufflePartitions"))
      .config("spark.sql.adaptive.enabled", "true")

      // ----- S3A FIX -----
      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .config("spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
      .config("spark.hadoop.fs.s3a.access.key", s3AccessKey)
      .config("spark.hadoop.fs.s3a.secret.key", s3SecretKey)
      .config("spark.hadoop.fs.s3a.endpoint", s3Endpoint)
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.connection.timeout", "5000")
      .config("spark.hadoop.fs.s3a.attempts.maximum", "3")
      .config("spark.hadoop.fs.s3a.retry.limit", "3")
      .config("spark.hadoop.fs.s3a.paging.maximum", "1000")
      // Recommended
      .config("spark.hadoop.fs.s3a.list.version", "2")
      .config("spark.hadoop.fs.s3a.directory.marker.policy", "keep")
      .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
      .config("spark.hadoop.fs.s3a.fast.upload", "true")

      .config("spark.ui.enabled", "true")
      .config("spark.ui.port", "4050")

      .getOrCreate()
  }
}