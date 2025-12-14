//package com.energy
//
//import org.apache.spark.sql.DataFrame
//import java.sql.{DriverManager, Connection, PreparedStatement}
//import scala.util.{Try, Success, Failure}
//
//object MysqlFastWriter {
//
//  // ============================================================
//  // FAST INSERT (Simple append-only)
//  // ============================================================
//  def writeFast(df: DataFrame, table: String, jdbcUrl: String, user: String, pass: String): Unit = {
//    println(s"[WRITER] Starting fast insert to $table...")
//    val startTime = System.currentTimeMillis()
//
//    df.rdd.foreachPartition { partition =>
//      if (partition.nonEmpty) {
//        val conn = DriverManager.getConnection(jdbcUrl, user, pass)
//        conn.setAutoCommit(false)
//
//        val columnNames = df.columns.mkString(", ")
//        val placeholders = df.columns.map(_ => "?").mkString(", ")
//        val sql = s"INSERT INTO $table ($columnNames) VALUES ($placeholders)"
//
//        val stmt = conn.prepareStatement(sql)
//        var count = 0
//
//        partition.foreach { row =>
//          df.columns.zipWithIndex.foreach { case (col, idx) =>
//            val value = row.getAs(col)
//            stmt.setObject(idx + 1, value)
//          }
//
//          stmt.addBatch()
//          count += 1
//
//          if (count % 500 == 0) {
//            stmt.executeBatch()
//            conn.commit()
//            println(s"[WRITER] Batch committed: $count rows")
//          }
//        }
//
//        stmt.executeBatch()
//        conn.commit()
//        stmt.close()
//        conn.close()
//        println(s"[WRITER] Partition completed: $count rows")
//      }
//    }
//
//    val elapsed = System.currentTimeMillis() - startTime
//    println(s"[WRITER] ✅ Insert completed in ${elapsed}ms")
//  }
//
//  // ============================================================
//  // FAST UPSERT WITH INCREMENTAL AGGREGATION
//  // ============================================================
//  def writeFastUpsert_Incremental(
//                                   df: DataFrame,
//                                   table: String,
//                                   jdbcUrl: String,
//                                   user: String,
//                                   pass: String
//                                 ): Unit = {
//    println(s"[WRITER] Starting incremental upsert to $table...")
//    val startTime = System.currentTimeMillis()
//
//    val sql =
//      s"""
//         |INSERT INTO $table
//         |(household_id, billing_month, total_consumption_kwh, total_amount, generated_at)
//         |VALUES (?, ?, ?, ?, ?)
//         |ON DUPLICATE KEY UPDATE
//         | total_consumption_kwh = $table.total_consumption_kwh + VALUES(total_consumption_kwh),
//         | total_amount = $table.total_amount + VALUES(total_amount),
//         | generated_at = VALUES(generated_at)
//       """.stripMargin
//
//    df.rdd.foreachPartition { partition =>
//      if (partition.nonEmpty) {
//        val conn = DriverManager.getConnection(jdbcUrl, user, pass)
//        conn.setAutoCommit(false)
//        val stmt = conn.prepareStatement(sql)
//
//        var count = 0
//        partition.foreach { row =>
//          stmt.setLong(1, row.getAs[Long]("household_id"))
//          stmt.setString(2, row.getAs[String]("billing_month"))
//          stmt.setDouble(3, row.getAs[Double]("total_consumption_kwh"))
//          stmt.setDouble(4, row.getAs[Double]("total_amount"))
//          stmt.setTimestamp(5, row.getAs[java.sql.Timestamp]("generated_at"))
//
//          stmt.addBatch()
//          count += 1
//
//          if (count % 500 == 0) {
//            stmt.executeBatch()
//            conn.commit()
//            println(s"[WRITER] Incremental batch committed: $count rows")
//          }
//        }
//
//        stmt.executeBatch()
//        conn.commit()
//        stmt.close()
//        conn.close()
//        println(s"[WRITER] Partition completed: $count rows")
//      }
//    }
//
//    val elapsed = System.currentTimeMillis() - startTime
//    println(s"[WRITER] ✅ Incremental upsert completed in ${elapsed}ms")
//  }
//
//  // ============================================================
//  // FAST UPSERT (Replace strategy)
//  // ============================================================
//  def writeFastUpsert(
//                       df: DataFrame,
//                       table: String,
//                       jdbcUrl: String,
//                       user: String,
//                       pass: String
//                     ): Unit = {
//    println(s"[WRITER] Starting upsert to $table...")
//    val startTime = System.currentTimeMillis()
//
//    df.rdd.foreachPartition { partition =>
//      if (partition.nonEmpty) {
//        val conn = DriverManager.getConnection(jdbcUrl, user, pass)
//        conn.setAutoCommit(false)
//
//        val columnNames = df.columns.mkString(", ")
//        val placeholders = df.columns.map(_ => "?").mkString(", ")
//        val sql = s"REPLACE INTO $table ($columnNames) VALUES ($placeholders)"
//
//        val stmt = conn.prepareStatement(sql)
//        var count = 0
//
//        partition.foreach { row =>
//          df.columns.zipWithIndex.foreach { case (col, idx) =>
//            val value = row.getAs(col)
//            stmt.setObject(idx + 1, value)
//          }
//
//          stmt.addBatch()
//          count += 1
//
//          if (count % 500 == 0) {
//            stmt.executeBatch()
//            conn.commit()
//            println(s"[WRITER] Batch committed: $count rows")
//          }
//        }
//
//        stmt.executeBatch()
//        conn.commit()
//        stmt.close()
//        conn.close()
//        println(s"[WRITER] Partition completed: $count rows")
//      }
//    }
//
//    val elapsed = System.currentTimeMillis() - startTime
//    println(s"[WRITER] ✅ Upsert completed in ${elapsed}ms")
//  }
//}

package com.energy

import org.apache.spark.TaskContext
import org.apache.spark.sql.{DataFrame, SaveMode}

import java.sql.{Connection, DriverManager, PreparedStatement}
import scala.util.{Failure, Success, Try}

object MysqlFastWriter {

  def writeFast(
                 df: DataFrame,
                 table: String,
                 jdbcUrl: String,
                 user: String,
                 pass: String
               ): Unit = {

    println(s"[WRITER] → Starting batched insert into table: $table")
    //println(s"[WRITER] → DF has ${df.rdd.getNumPartitions} partitions")

    val columns = df.columns
    println(s"[WRITER] → Starting batched insert into table 1: $table")
    val placeholders = columns.map(_ => "?").mkString(", ")
    println(s"[WRITER] → Starting batched insert into table 2: $table")
  //  val sql = s"INSERT INTO $table (${columns.mkString(", ")}) VALUES ($placeholders)"
  val sql =
    s"""
     INSERT INTO $table (${columns.mkString(", ")})
     VALUES ($placeholders)
     ON DUPLICATE KEY UPDATE
       consumption_kwh = consumption_kwh + VALUES(consumption_kwh),
       amount = amount + VALUES(amount),
       generated_at = VALUES(generated_at);
   """

    println(s"[WRITER] → Starting batched insert into table 3: $table")

    df.rdd.foreachPartition { partition =>
      println(s"[WRITER] → Starting batched insert into table 4: $table")
      val partitionId = TaskContext.getPartitionId()
      println("[WRITER][Partition→ Starting")

      if (partition.isEmpty) {
        println("[WRITER][Partition] → Empty partition, skipping.")
      } else {
        var conn: Connection = null
        var stmt: PreparedStatement = null
        var count = 0

        try {
        //  println(s"[WRITER][Partition $partitionId] → Opening MySQL connection...")
          conn = DriverManager.getConnection(jdbcUrl, user, pass)
          conn.setAutoCommit(false)

          stmt = conn.prepareStatement(sql)
          println("[WRITER][Partition ] → Connection opened.")

          partition.foreach { row =>
            columns.zipWithIndex.foreach { case (col, idx) =>
              stmt.setObject(idx + 1, row.getAs[Any](col))
            }

            stmt.addBatch()
            count += 1

            if (count % 500 == 0) {
              println("[WRITER][Partition $partitionId] → Executing batch at row count: count")
              stmt.executeBatch()
              conn.commit()
            }
          }

          println("[WRITER][Partition $partitionId] → Executing final batch:  rows")
          stmt.executeBatch()
          conn.commit()

          println("[WRITER][Partition] ✔ Completed. Total rows written = ")

        } catch {
          case e: Exception =>
            println("[WRITER ERROR] ❌ MySQL insert failed!")
            println("Message: " + e.getMessage)
            e.printStackTrace()
        } finally {
          try {
            if (stmt != null) stmt.close()
            if (conn != null) conn.close()
          } catch {
            case e: Exception =>
              println("[WRITER][Partition ❌ Error closing connection")
          }
        }
      }
    }

    println(s"[WRITER] ✔ Batched insert completed for table = $table")
  }


  //  def writeFast(df: DataFrame, table: String, jdbcUrl: String, user: String, pass: String): Unit = {
//
////    if (df.take(1).isEmpty) {
////      println(s"[WRITER] No rows to write into $table")
////      return
////    }
//    println(" into write fast ")
//    df.write
//      .format("jdbc")
//      .option("url", jdbcUrl)
//      .option("dbtable", table)
//      .option("user", user)
//      .option("password", pass)
//      .option("driver", "com.mysql.cj.jdbc.Driver")
//      .option("batchsize", "5000")
//      .option("isolationLevel", "READ_COMMITTED")
//      .mode(SaveMode.Append)
//      .save()
//  }



  // ============================================================
  // FAST UPSERT WITH INCREMENTAL AGGREGATION - Parallel
  // ============================================================
  def writeFastUpsert_Incremental(
                                   df: DataFrame,
                                   table: String,
                                   jdbcUrl: String,
                                   user: String,
                                   pass: String
                                 ): Unit = {
    println(s"[WRITER] Starting incremental upsert to $table...")
    val startTime = System.currentTimeMillis()

    val numPartitions = df.rdd.getNumPartitions
    println(s"[WRITER] Processing ${numPartitions} partitions in parallel...")

    val sql =
      s"""
         |INSERT INTO $table
         |(household_id, billing_month, total_consumption_kwh, total_amount, generated_at)
         |VALUES (?, ?, ?, ?, ?)
         |ON DUPLICATE KEY UPDATE
         | total_consumption_kwh = $table.total_consumption_kwh + VALUES(total_consumption_kwh),
         | total_amount = $table.total_amount + VALUES(total_amount),
         | generated_at = VALUES(generated_at)
       """.stripMargin

    try {
      df.rdd.foreachPartition { partition =>
        if (partition.nonEmpty) {
          val conn = DriverManager.getConnection(jdbcUrl, user, pass)
          conn.setAutoCommit(false)
          val stmt = conn.prepareStatement(sql)

          var count = 0
          partition.foreach { row =>
            try {
              stmt.setLong(1, row.getAs[Long]("household_id"))
              stmt.setString(2, row.getAs[String]("billing_month"))
              stmt.setDouble(3, row.getAs[Double]("total_consumption_kwh"))
              stmt.setDouble(4, row.getAs[Double]("total_amount"))
              stmt.setTimestamp(5, row.getAs[java.sql.Timestamp]("generated_at"))

              stmt.addBatch()
              count += 1

              if (count % 500 == 0) {
                stmt.executeBatch()
                conn.commit()
              }
            } catch {
              case e: Exception =>
                println(s"[WRITER] Error processing row: ${e.getMessage}")
            }
          }

          stmt.executeBatch()
          conn.commit()
          stmt.close()
          conn.close()

          println(s"[WRITER] Partition completed: $count rows")
        }
      }

      val elapsed = System.currentTimeMillis() - startTime
      println(s"[WRITER] ✅ Incremental upsert completed in ${elapsed}ms")
    } catch {
      case e: Exception =>
        val elapsed = System.currentTimeMillis() - startTime
        println(s"[WRITER] ❌ Upsert failed after ${elapsed}ms: ${e.getMessage}")
        e.printStackTrace()
        throw e
    }
  }

  // ============================================================
  // FAST UPSERT (Replace strategy) - Parallel
  // ============================================================
  def writeFastUpsert(
                       df: DataFrame,
                       table: String,
                       jdbcUrl: String,
                       user: String,
                       pass: String
                     ): Unit = {
    println(s"[WRITER] Starting upsert to $table...")
    val startTime = System.currentTimeMillis()

    val numPartitions = df.rdd.getNumPartitions
    println(s"[WRITER] Processing ${numPartitions} partitions in parallel...")

    val columnNames = df.columns.mkString(", ")
    val placeholders = df.columns.map(_ => "?").mkString(", ")
    val sql = s"REPLACE INTO $table ($columnNames) VALUES ($placeholders)"

    try {
      df.rdd.foreachPartition { partition =>
        if (partition.nonEmpty) {
          val conn = DriverManager.getConnection(jdbcUrl, user, pass)
          conn.setAutoCommit(false)
          val stmt = conn.prepareStatement(sql)

          var count = 0
          partition.foreach { row =>
            df.columns.zipWithIndex.foreach { case (col, idx) =>
              val value = row.getAs(col)
              stmt.setObject(idx + 1, value)
            }

            stmt.addBatch()
            count += 1

            if (count % 500 == 0) {
              stmt.executeBatch()
              conn.commit()
            }
          }

          stmt.executeBatch()
          conn.commit()
          stmt.close()
          conn.close()

          println(s"[WRITER] Partition completed: $count rows")
        }
      }

      val elapsed = System.currentTimeMillis() - startTime
      println(s"[WRITER] ✅ Upsert completed in ${elapsed}ms")
    } catch {
      case e: Exception =>
        val elapsed = System.currentTimeMillis() - startTime
        println(s"[WRITER] ❌ Upsert failed after ${elapsed}ms: ${e.getMessage}")
        e.printStackTrace()
        throw e
    }
  }
}