val sourceDF = Seq(("   pa blo  ", "  Paraguay  ", 100 ),("  Ney mar  ", " Brasil ",200 )).toDF("name", "country","income")
val actualDF = Seq("name","country").foldLeft(sourceDF) { (memoDF, colName) =>
  memoDF.withColumn(
    colName,
    regexp_replace(col(colName), """(?m)\s+$""", "")
  )
}

input.replaceAll("""(?m)\s+$""", "")

actualDF.show()
val actualDF = sourceDF.columns.foldLeft(sourceDF) { (memoDF, colName) =>
    memoDF.withColumn(
      colName,
      removeAllWhitespace(col(colName))
    )
  }
  
  /^\s*\w+!\s*$
  
  ^\\s+|\\s+$
  ^\s*?[\w]+?\s$
  
  val actualDF = sourceDF.columns.foldLeft(sourceDF) { (memoDF, colName) =>
  memoDF.withColumn(
    colName,
    regexp_replace(col(colName), "^\\s+|\\s+$", "")
  )
}

val actualDF = sourceDF.columns.foldLeft(sourceDF) { (memoDF, colName) =>
  memoDF.withColumn(
    colName,
	col(colName).trim.replaceAll(" +", " ")    
  )
}




import org.apache.spark.sql.types.{StructType,StructField,StringType};
val sourceDF = sqlContext.read.format("com.databricks.spark.csv").option("header", "true").option("inferSchema", "true").load("/dev/veera/BLKLST.CSV")


val actualDF = sourceDF.columns.foldLeft(sourceDF) { (DF, colName) =>
  DF.withColumn(
    colName,
    regexp_replace(col(colName), "^\\s+|\\s+$", "")
  )
}
val schema = sourceDF.schema.simpleString
val isValidSchema =  schema.contains("struct<EinNbr:int,FirstNm:string,CurCityStFraudCd:string,CurPstlCd:string,PrevStCd:string>")

//get the schema split as string with comma-separated field-datatype pairs
val columnNames = actualDF.schema.fields
var fieldStr = "";
for (f:org.apache.spark.sql.types.StructField <- columnNames) {
fieldStr += f.name() + " " + f.dataType().typeName() + ",";
}

//drop the table if already created
spark.sql("drop table if exists poc.poc_test");
//create the table using the dataframe schema
spark.sql("create table poc.poc_test(" + fieldStr.subString(0,fieldStr.length()-1)+
") row format delimited fields terminated by '|' location '/my/hdfs/location'");
    //write the dataframe data to the hdfs location for the created Hive table