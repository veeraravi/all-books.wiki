import org.apache.spark.sql.SparkSession

val spark = SparkSession.builder.getOrCreate

import spark.implicits._
import org.apache.spark.sql.SparkSession
spark: org.apache.spark.sql.SparkSession = org.apache.spark.sql.SparkSession@471e24c0
import spark.implicits._
val df = Seq(
    ("one", 2.0),
    ("two", 1.5),
    ("three", 8.0)
  ).toDF("id", "val")
df: org.apache.spark.sql.DataFrame = [id: string, val: double]
df.show()
+-----+---+
|   id|val|
+-----+---+
|  one|2.0|
|  two|1.5|
|three|8.0|
+-----+---+

// Simple scala way of mapping
df.select("id").collect().map(_(0)).toList
res15: List[Any] = List(one, two, three)
//RDD way of mapping
df.select("id").rdd.map(_(0)).collect.toList 
res16: List[Any] = List(one, two, three)
// Pure Dataframe way of map
df.select("id").map(_.getString(0)).collect.toList 
res17: List[String] = List(one, two, three)
case class Rec(id: String, value: Double)

val df = Seq(
    Rec("first", 2.0),
    Rec("test", 1.5),
    Rec("choose", 8.0)
  ).toDF()

df.select("id").map(_.getString(0)).collect()
defined class Rec
df: org.apache.spark.sql.DataFrame = [id: string, value: double]
res18: Array[String] = Array(first, test, choose)
df.select("id").map(_(0)).collect()
<console>:54: error: Unable to find encoder for type stored in a Dataset.  Primitive types (Int, String, etc) and Product types (case classes) are supported by importing spark.implicits._  Support for serializing other types will be added in future releases.
       df.select("id").map(_(0)).collect()

	   
val names = sourceTypeDF.filter(sourceTypeDF("sourceid").equalTo("5")).select("sourceColumnName").collectAsList() // returns a List[Row]


val name = names.getString(0)


val cols = sourceSchema.select("sourceColumnName").rdd.map(x =>x.getString(0)+" "+x.getString(1)+"("+x.getString(2)+","+x.getString(3)+")").collect


//sourceTypeDF.filter($"sourceid" === 5).select($"sourceColumnName",$"SourceDataType",$"SourcePrecision",$"SourceScale").na.fill(0,Seq("SourcePrecision","SourceScale"))


//.agg(collect_list("sourceColumnName").as("columns"))
//sourceSchema.select("sourceColumnName").rdd.map(_(0)).collect.toList
//val cols =sourceSchema.first.getList(0)


//listOfColsForSrc.foreach{ ele =>  rddSchema.add(ele.split(" ")(0),typeMapping(ele.split(" ")(1)),true,Metadata.empty)}
val listOfColsForSrc = sourceTypeDF.filter($"sourceid" === 5 ).select($"sourceColumnName",$"SourceDataType").rdd.map(x => {
	rddSchema = rddSchema.add(x.getString(0),typeMapping(x.getString(1)),true)	
}).collect

	 
def
add(name: String, dataType: String, nullable: Boolean): StructType
Creates a new StructType by adding a new field with no metadata where the dataType is specified as a String.

val struct = (new StructType)
.add("a", "int", true)
.add("b", "long", false)
.add("c", "string", true)


StructType(Seq(StructField("id",IntegerType),
                            StructField("val",StringType)))

listOfColsForSrc.foreach { c =>
  rddSchema += StructField(c.name, typeMapping(c._type), c.nullable, Metadata.empty)
}


====================================================================


import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.{StructType,StructField,StringType};

def getSchema(headerRdd:Array[String]): StructType = {

val schema = new StructType(Array(
StructField("UpdtUserNm", StringType, nullable = true),
StructField("CreatTs", StringType, nullable = true),
StructField("UpdtTs", StringType, nullable = true),
StructField("CaseUseCd", StringType, nullable = true),
StructField("UpdtTypCd", StringType, nullable = true),
StructField("BusnNm", StringType, nullable = true),
StructField("EinNbr", StringType, nullable = true),
StructField("BusnAddrLine1Txt", StringType, nullable = true),
StructField("BusnAddrLine2Txt", StringType, nullable = true),
StructField("BusnCityNm", StringType, nullable = true),
StructField("BusnStCd", StringType, nullable = true),
StructField("BusnPstlCd", StringType, nullable = true),
StructField("BusnPstlFourCd", StringType, nullable = true),
StructField("BusnPhnNbr", StringType, nullable = true),
StructField("BusnPhnAreaNbr", StringType, nullable = true),
StructField("BusnPhnPrfxNbr", StringType, nullable = true),
StructField("FirstNm", StringType, nullable = true),
StructField("SuffxTxt", StringType, nullable = true),
StructField("MiddleNm", StringType, nullable = true),
StructField("AliasNm", StringType, nullable = true),
StructField("LastNm", StringType, nullable = true),
StructField("CurAddrLine1Txt", StringType, nullable = true),
StructField("CurAddrLine2Txt", StringType, nullable = true),
StructField("CurCityNm", StringType, nullable = true),
StructField("CurStCd", StringType, nullable = true),
StructField("CurPstlCd", StringType, nullable = true),
StructField("CurPstlFourCd", StringType, nullable = true),
StructField("CurCityStFraudCd2", StringType, nullable = true),
StructField("CurCityStFraudCd", StringType, nullable = true),
StructField("ForgnCityNm", StringType, nullable = true),
StructField("ForgnCntryNm", StringType, nullable = true),
StructField("RsdCntryNm", StringType, nullable = true),
StructField("PrvAddrLine1Txt", StringType, nullable = true),
StructField("PrvAddrLine2Txt", StringType, nullable = true),
StructField("PrvCityNm", StringType, nullable = true),
StructField("PrevStCd", StringType, nullable = true),
StructField("PrvPstlCd", StringType, nullable = true),
StructField("PrvPstlFourCd", StringType, nullable = true),
StructField("PrevCntryNm", StringType, nullable = true),
StructField("PrvAddrMoQty", StringType, nullable = true),
StructField("PrvAddrYrQty", StringType, nullable = true),
StructField("GovtNbr", StringType, nullable = true),
StructField("DlNbr", StringType, nullable = true),
StructField("BrthDt", StringType, nullable = true),
StructField("HomePhnAreaNbr", StringType, nullable = true),
StructField("HomePhnPrfxNbr", StringType, nullable = true),
StructField("HomePhnNbr", StringType, nullable = true),
StructField("IdTypCd", StringType, nullable = true),
StructField("WorkPhnAreaNbr", StringType, nullable = true),
StructField("WorkPhnPrfxNbr", StringType, nullable = true),
StructField("WorkPhnNbr", StringType, nullable = true),
StructField("WorkExtPhnNbr", StringType, nullable = true),
StructField("IdNbr", StringType, nullable = true),
StructField("EmailAddrTxt", StringType, nullable = true),
StructField("OcptnNm", StringType, nullable = true),
StructField("EmplrNm", StringType, nullable = true),
StructField("RtngTrnstNbr", StringType, nullable = true),
StructField("AcctNbr", StringType, nullable = true),
StructField("FiCdNoteTxt", StringType, nullable = true),
StructField("DepstAmt", StringType, nullable = true),
StructField("CtgyCd", StringType, nullable = true),
StructField("RingCd", StringType, nullable = true),
StructField("FraudCmntTxt", StringType, nullable = true)
))
schema
}


val textFileRdd = sc.textFile("/dev/veera/BLKLST.CSV",4)
val headerRdd = textFileRdd.take(1)
val dataRdd =  textFileRdd.mapPartitionsWithIndex {
  (idx, iter) => if (idx == 0) iter.drop(1) else iter 
}
def row(line: List[String]): Row = Row(line(0), line(1),line(2),line(3),line(4),line(5),line(6),line(7),line(8),line(9),line(10),line(11),line(12),line(13),line(14),line(15),line(16),line(17),line(18),line(19),line(20),line(21),line(22),line(23),line(24),line(25),line(26),line(27),line(28),line(29),line(30),line(31),line(32),line(33),line(34),line(35),line(36),line(37),line(38),line(39),line(40),line(41),line(42),line(43),line(44),line(45),line(46),line(47),line(48),line(49),line(50),line(51),line(52),line(53),line(54),line(55),line(56),line(57),line(58),line(59),line(60),line(61),line(62))
val data = dataRdd.map(_.split(",").to[List]).map(row)
val dataFrame = sqlContext.createDataFrame(data, getSchema(headerRdd))


