
import org.apache.spark.sql.SparkSession

val spark = SparkSession.
  builder.
  master("local").
  appName("Spark Structured Streaming Demo").
  getOrCreate

spark.sparkContext.setLogLevel("ERROR")

val orders = spark.
  readStream.
  schema("order_id INT, order_date STRING, order_customer_id INT, order_status STRING").
  csv("/mnt/c/data/retail_db/orders")

val query = orders.
  writeStream.
  queryName("orders").
  format("memory").
  start

spark.sql("select * from orders").show

==============================================================================
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

val spark = SparkSession.
  builder.
  master("local").
  appName("Get Department Traffic").
  getOrCreate

import spark.implicits._
spark.sparkContext.setLogLevel("ERROR")

val lines = spark.readStream.
  format("socket").
  option("host", "localhost").
  option("port", "9999").
  load

val departmentTraffic = lines.
  where(split(split($"value", " ")(6), "/")(1) === "department").
  select(split(split($"value", " ")(6), "/")(2).alias("department_name")).
  groupBy($"department_name").
  agg(count($"department_name").alias("department_count"))

val query = departmentTraffic.
  writeStream.
  queryName("department_count").
  outputMode("complete").
  format("memory").
  start

spark.sql("select * from department_count").show

=============================================================================
import com.typesafe.config._

val conf = ConfigFactory.load.getConfig("dev")

import org.apache.spark.sql.SparkSession

val spark = SparkSession.
  builder.
  appName("Get Streaming Department Traffic").
  master(conf.getString("execution.mode")).
  getOrCreate

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "2")

import spark.implicits._

val lines = spark.
  readStream.
  format("kafka").
  option("kafka.bootstrap.servers", conf.getString("bootstrap.servers")).
  option("subscribe", "retail").
  load.
  select($"value".cast("string").alias("value"))

import org.apache.spark.sql.functions.{split, to_timestamp, ltrim}

val departmentLines = lines.
  where(split(split($"value", " ")(6), "/")(1) === "department").
  withColumn("department_name", split(split($"value", " ")(6), "/")(2)).  
  withColumn("visit_time", to_timestamp(ltrim(split($"value", " ")(3), "["), "dd/MMM/yyyy:HH:mm")).
  drop($"value")

import org.apache.spark.sql.functions.count

val departmentTraffic = departmentLines.
  groupBy("visit_time", "department_name").
  agg(count("department_name").alias("department_count"))

import org.apache.spark.sql.streaming.Trigger

val query = departmentTraffic.
  writeStream.
  format("console").
  option("truncate", "false").
  outputMode("update").
  trigger(Trigger.ProcessingTime("20 seconds")).
  start

query.awaitTermination
=============================================================================
import com.typesafe.config._

val conf = ConfigFactory.load.getConfig("dev")

import org.apache.spark.sql.SparkSession

val spark = SparkSession.
  builder.
  appName("Get Streaming Department Traffic").
  master(conf.getString("execution.mode")).
  getOrCreate

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "2")

import spark.implicits._

val lines = spark.
  readStream.
  format("kafka").
  option("kafka.bootstrap.servers", conf.getString("bootstrap.servers")).
  option("subscribe", "retail").
  load.
  select($"value".cast("string").alias("value"))

import org.apache.spark.sql.functions.{split, to_timestamp, ltrim}

val departmentLines = lines.
  where(split(split($"value", " ")(6), "/")(1) === "department").
  withColumn("department_name", split(split($"value", " ")(6), "/")(2)).  
  withColumn("visit_time", to_timestamp(ltrim(split($"value", " ")(3), "["), "dd/MMM/yyyy:HH:mm")).
  drop($"value")

import org.apache.spark.sql.functions.count

val departmentTraffic = departmentLines.
  groupBy("visit_time", "department_name").
  agg(count("department_name").alias("department_count"))
 
=============================================================================
import com.typesafe.config._

val conf = ConfigFactory.load.getConfig("dev")

import org.apache.spark.sql.SparkSession

val spark = SparkSession.
  builder.
  appName("Get Streaming Department Traffic").
  master(conf.getString("execution.mode")).
  getOrCreate

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "2")

import spark.implicits._

val lines = spark.read.text("/opt/gen_logs/logs/access.log")

import org.apache.spark.sql.functions.{split, to_timestamp, ltrim}

val departmentLines = lines.
  where(split(split($"value", " ")(6), "/")(1) === "department").
  withColumn("department_name", split(split($"value", " ")(6), "/")(2)).  
  withColumn("visit_time", to_timestamp(ltrim(split($"value", " ")(3), "["), "dd/MMM/yyyy:HH:mm")).
  drop($"value")

import org.apache.spark.sql.functions.count

val departmentTraffic = departmentLines.
  groupBy("visit_time", "department_name").
  agg(count("department_name").alias("department_count"))

departmentTraffic.show
=============================================================================
import com.typesafe.config._

val conf = ConfigFactory.load.getConfig("dev")

import org.apache.spark.sql.SparkSession

val spark = SparkSession.
  builder.
  appName("Get Streaming Department Traffic").
  master(conf.getString("execution.mode")).
  getOrCreate
  
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "2")

import spark.implicits._

val lines = spark.
  readStream.
  format("kafka").
  option("kafka.bootstrap.servers", conf.getString("bootstrap.servers")).
  option("subscribe", "retail").
  load().
  selectExpr("CAST(value AS STRING)").
  as[(String)]

import org.apache.spark.sql.streaming.Trigger

val query = lines.
  writeStream.
  format("console").
  outputMode("append").
  trigger(Trigger.ProcessingTime("10 seconds")).
  start
=============================================================================
import com.typesafe.config._

val conf = ConfigFactory.load.getConfig("dev")

import org.apache.spark.sql.SparkSession

val spark = SparkSession.
  builder.
  appName("Get Streaming Department Traffic").
  master(conf.getString("execution.mode")).
  getOrCreate
  
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "2")

import spark.implicits._
==============================================================================
import org.apache.spark.sql.SparkSession

val spark = SparkSession.
  builder.
  master("local").
  appName("Get Department Traffic").
  getOrCreate

spark.sparkContext.setLogLevel("ERROR")
import spark.implicits._

spark.conf.set("spark.sql.shuffle.partitions", "2")

val lines = spark.readStream.
  format("socket").
  option("host", "localhost").
  option("port", "9999").
  load

import org.apache.spark.sql.functions._

val departmentLines = lines.
  where(split(split($"value", " ")(6), "/")(1) === "department").
  withColumn("department_name", split(split($"value", " ")(6), "/")(2)).
  withColumn("visit_time", to_timestamp(ltrim(split($"value", " ")(3), "["), "dd/MMM/yyyy:HH:mm:ss")).
  drop($"value")

val departmentTraffic = departmentLines.
  groupBy(window($"visit_time", "60 seconds", "20 seconds"), $"department_name").
  agg(count("department_name").alias("department_count"))

import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "2")

val query = departmentTraffic.
  writeStream.
  queryName("department_traffic").
  format("memory").
  outputMode("update").
  trigger(Trigger.ProcessingTime("20 seconds")).
  start

spark.sql("SELECT * FROM department_traffic").show(false)

====================================================================
import org.apache.spark.sql.SparkSession

val spark = SparkSession.
  builder.
  master("local").
  appName("Get Department Traffic").
  getOrCreate

spark.sparkContext.setLogLevel("ERROR")
import spark.implicits._

spark.conf.set("spark.sql.shuffle.partitions", "2")

val lines = spark.readStream.
  format("socket").
  option("host", "localhost").
  option("port", "9999").
  load

lines.createTempView("lines")

val departmentTraffic = spark.sql(s"""
  SELECT
    to_timestamp(split(value, ' ')[3], '[dd/MMM/yyyy:HH:mm') visit_time,
    split(split(value, ' ')[6], '/')[2] department_name, count(1) department_count
  FROM lines
  WHERE split(split(value, ' ')[6], '/')[1] = 'department'
  GROUP BY 
    to_timestamp(split(value, ' ')[3], '[dd/MMM/yyyy:HH:mm'),
    department_name""")

import org.apache.spark.sql.streaming.Trigger

val query = departmentTraffic.
  writeStream.
  queryName("department_traffic").
  format("memory").
  outputMode("update").
  trigger(Trigger.ProcessingTime("20 seconds")).
  start

spark.sql("SELECT * FROM department_traffic").show(false)

================================================================================
