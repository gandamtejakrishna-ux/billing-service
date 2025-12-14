name := "billing-service"

version := "0.1.0"

scalaVersion := "2.12.17"

// Spark & Hadoop versions
val sparkVersion = "3.2.1"
val hadoopVersion = "3.3.1"

libraryDependencies ++= Seq(
  // --- Spark Core & SQL ---
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql"  % sparkVersion,

  // --- Hadoop AWS (S3 Support) ---
  "org.apache.hadoop" % "hadoop-aws" % hadoopVersion,
  "com.amazonaws"     % "aws-java-sdk-bundle" % "1.11.901",


  // --- Quartz Scheduler ---
  "org.quartz-scheduler" % "quartz" % "2.3.2",
  "org.quartz-scheduler" % "quartz-jobs" % "2.3.2",

  // --- MySQL JDBC Driver ---
  "mysql" % "mysql-connector-java" % "8.0.33",

  // --- Typesafe Config ---
  "com.typesafe" % "config" % "1.4.2"
)
