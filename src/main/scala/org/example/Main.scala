package org.example

import org.apache.spark.sql.SparkSession

object Main {
  def main(args: Array[String]): Unit = {

    val accessKey = args(0)
    val secretKey = args(1)
    // ✅ Create SparkSession
    val spark = SparkSession.builder()
      .appName("Employee CSV Reader")
      .master("local[*]")   // run in local mode with all cores
      .config("spark.hadoop.fs.s3a.access.key", accessKey)
      .config("spark.hadoop.fs.s3a.secret.key", secretKey)
      .config("spark.hadoop.fs.s3a.endpoint", "s3.amazonaws.com")
      .getOrCreate()

    spark.sparkContext.hadoopConfiguration.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    spark.sparkContext.hadoopConfiguration.set("fs.s3a.endpoint", "s3.amazonaws.com")

    // ✅ Read CSV file (with header, infer schema)
    var empDF = spark.read
      .option("header", "true")        // first row has column names
      .option("inferSchema", "true")   // infer column data types
      .csv("src/main/resources/Employee.csv")


    // ✅ Read CSV file (with header, infer schema)
    var deptDF = spark.read
      .option("header", "true")        // first row has column names
      .option("inferSchema", "true")   // infer column data types
      .csv("src/main/resources/Department.csv")

    empDF = empDF.na.drop("all")
    // ✅ Show data
    empDF.show(10)
    deptDF.show(10)

    //empDF.write.mode("overwrite").csv("s3a://ashishsahus3bucket/raw/employee/")
    //deptDF.write.mode("overwrite").csv("s3a://ashishsahus3bucket/raw/dept/")
    // ✅ Print schema
    empDF.printSchema()
    deptDF.printSchema()

    // Write DataFrame to S3 in Parquet format
    /*empDF.write
      .mode("overwrite") // or "append"
      .parquet("s3a://ashishsahus3bucket/enriched/employee/")

    deptDF.write
      .mode("overwrite") // or "append"
      .parquet("s3a://ashishsahus3bucket/enriched/dept/")*/

    println("Data is stored in S3")
    // Stop Spark
    spark.stop()
  }
}
