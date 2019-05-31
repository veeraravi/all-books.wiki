https://bitbucket.org/email2dgk/demo_cca175/src/master/

===================
import com.typesafe.config.ConfigFactory

import org.apache.spark.SparkConf
import org.apache.spark.SparkContext

import org.apache.hadoop.fs._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._

object exampleDataFrames {
case class Orders(order_id:Int, order_date: String, order_customer_id: Int, order_status: String)

def log(msg: String): Unit = {
println(msg);
}

case class OrderItems(order_item_id:Int, order_item_order_id: Int,order_item_product_id: Int,order_item_quantity: Int,
order_item_subtotal: Float,order_item_price: Float)

def main(args:Array[String]){
val appConf = ConfigFactory.load()
val conf = new SparkConf().setAppName("Arun Exercise 18").setMaster(appConf.getConfig(args(2)).getString("deployment"))
val sc = new SparkContext(conf)

//create SQl context
val sqlContext = new SQLContext(sc)
sqlContext.setConf("spark.sql.shuffle.partitions", "2")
import sqlContext.implicits._

val inputPath = args(0)
val outputPath = args(1)

val fs = FileSystem.get(sc.hadoopConfiguration)
val inputPathExists = fs.exists(new Path(inputPath))
val outputPathExists = fs.exists(new Path(outputPath))

if (!inputPathExists) {
  log("input path doesnot exists")
  sys.exit(1)
}
if (outputPathExists) {
  fs.delete(new Path(outputPath), true)
  log("creating new outputpath as it exists")
}

val ordersDF = sc.textFile(inputPath +"/orders").map(rec=>{
val a=rec.split(",")
  Orders(a(0).toInt,a(1).toString(), a(2).toInt, a(3).toString())
}).toDF()

 val orderItemsDF = sc.textFile(inputPath +"/order_items").map(rec=>{
   val a= rec.split(",")
   OrderItems(a(0).toInt,a(1).toInt,a(2).toInt,a(3).toInt,a(4).toFloat,a(5).toFloat)
 }).toDF()


 val ordersFiltered = ordersDF.filter(ordersDF("order_status")==="COMPLETE")
 val ordersJoin = ordersFiltered.join(orderItemsDF,ordersFiltered("order_id")=== orderItemsDF("order_item_order_id"))

 ordersJoin.groupBy("order_date").agg(sum("order_item_subtotal"))
  .sort("order_date")
  .rdd.saveAsTextFile(outputPath)
}
}

=======================================================================================
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.sql._
import org.apache.spark.sql.functions._

object SparkDF {
def main(args: Array[String]) {
// Saprk Context
val conf = new SparkConf().setAppName(“RevPerDayDF”)
val sc = new SparkContext(conf)
//Sql Context
val sqlCont = new org.apache.spark.sql.SQLContext(sc)

 sqlCont.setConf("spark.sql.shuffle.partitions", "2")
 import sqlCont.implicits._
 
 val inputpath = "/user/saswat232/retail_db"
 val outputpath = "/user/saswat232/retail_db"
 val ordRDD = sc.textFile(inputpath+"/orders") // val ordRDD = sc.textFile("/user/saswat232/retail_db/orders")
 val OrdDF = ordRDD.map(rec => {val ele = rec.split(",")
    orders(ele(0).toInt, ele(1).toString(), ele(2).toInt, ele(3).toString)}).toDF()
    
 val ordItRDD = sc.textFile(inputpath+"/order_items")
 val ordItDF = ordItRDD.map(rec => {val ele = rec.split(",") 
    order_items(ele(0).toInt, ele(1).toInt, ele(2).toInt, ele(3).toInt, ele(4).toFloat, ele(5).toFloat)}).toDF()
    
 
  val OrdDFFilter = OrdDF.filter(OrdDF("order_status") === "COMPLETE")
  
  val OrdOrItJoin = OrdDFFilter.join(ordItDF,  OrdDFFilter("order_id") === ordItDF("order_item_order_id"))
    
 
  val JoinSelect = OrdOrItJoin.select(OrdDFFilter("order_date"), ordItDF("order_item_subtotal"))
  val GrpDay = JoinSelect.groupBy("order_date").agg(sum("order_item_subtotal")).rdd.saveAsTextFile(outputpath+"/DFOrdBy")  
}
}

OutPut :

[2013-07-25 00:00:00.0,20030.320388793945]
[2013-07-27 00:00:00.0,33156.210554122925]
[2013-07-29 00:00:00.0,45898.65076828003]
[2013-07-30 00:00:00.0,40590.21075248718]
[2013-08-02 00:00:00.0,36633.44071006775]
[2013-08-04 00:00:00.0,26161.970418930054]
[2013-08-06 00:00:00.0,41413.79079246521]
[2013-08-08 00:00:00.0,27359.07057762146]
[2013-08-11 00:00:00.0,21302.69044494629]
[2013-08-13 00:00:00.0,12468.530212402344]
[2013-08-15 00:00:00.0,37473.12078857422]

Saprk SQL ::

package com.scala.avgrvn
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
object DFJoinSQl {

def main(args: Array[String]) {
// Saprk Context
val conf = new SparkConf().setAppName(“RevPerDayDF”)
val sc = new SparkContext(conf)
//Sql Context
val sqlCont = new org.apache.spark.sql.SQLContext(sc)

 sqlCont.setConf("spark.sql.shuffle.partitions", "2")
 import sqlCont.implicits._
 
 val inputpath = "/user/saswat232/retail_db"
 val outputpath = "/user/saswat232/retail_db"
 val ordRDD = sc.textFile(inputpath+"/orders") // val ordRDD = sc.textFile("/user/saswat232/retail_db/orders")
 val OrdDF = ordRDD.map(rec => {val ele = rec.split(",")
    orders(ele(0).toInt, ele(1).toString(), ele(2).toInt, ele(3).toString)}).toDF()
    
 val ordItRDD = sc.textFile(inputpath+"/order_items")
 val ordItDF = ordItRDD.map(rec => {val ele = rec.split(",") 
    order_items(ele(0).toInt, ele(1).toInt, ele(2).toInt, ele(3).toInt, ele(4).toFloat, ele(5).toFloat)}).toDF()
    
    
    OrdDF.registerTempTable("orders")

    ordItDF.registerTempTable("order_items")
 

  val JoinSelect = sqlCont.sql("Select order_date, sum(order_item_subtotal) from orders join order_items on order_id = order_item_order_id where order_status = 'COMPLETE' group by order_date").rdd.saveAsTextFile("/user/saswat232/retail_db/DFSQLJoin")
}
}

OutPut ::

[2013-07-25 00:00:00.0,20030.320388793945]
[2013-07-27 00:00:00.0,33156.210554122925]
[2013-07-29 00:00:00.0,45898.65076828003]
[2013-07-30 00:00:00.0,40590.21075248718]
[2013-08-02 00:00:00.0,36633.44071006775]
[2013-08-04 00:00:00.0,26161.970418930054]
[2013-08-06 00:00:00.0,41413.79079246521]
[2013-08-08 00:00:00.0,27359.07057762146]
[2013-08-11 00:00:00.0,21302.69044494629]
[2013-08-13 00:00:00.0,12468.530212402344]


