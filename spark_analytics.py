import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, col, to_date, month, avg

FILE_PATH = "hdfs://localhost:9000/data/ecommerce_transactions_500k.csv"

def get_dashboard_data():
    spark = SparkSession.builder \
        .appName("EcommerceDashboard") \
        .master("local[*]") \
        .config("spark.driver.host", "127.0.0.1") \
        .getOrCreate()

    # ===============================
    # 1️⃣ READ DATA FROM HDFS
    # ===============================
    df = spark.read.option("header","true").option("inferSchema","true").csv(FILE_PATH)

    # ===============================
    # 2️⃣ CLEANING
    # ===============================
    df = df.dropna(subset=["price","quantity","total_amount","product_category","order_date"])
    df = df.filter(col("total_amount") > 0)

    # ===============================
    # 3️⃣ TRANSFORMATION
    # ===============================
    df = df.withColumn("price", col("price").cast("double")) \
           .withColumn("quantity", col("quantity").cast("int")) \
           .withColumn("total_amount", col("total_amount").cast("double")) \
           .withColumn("order_date", to_date("order_date")) \
           .withColumn("month", month("order_date"))

    # ===============================
    # 4️⃣ FILTERING (contoh transaksi valid)
    # ===============================
    df = df.filter(col("quantity") > 0)

    # ===============================
    # 5️⃣ DESCRIPTIVE STATISTICS
    # ===============================
    stats = df.select("price","quantity","total_amount").describe().toPandas()

    # ===============================
    # 6️⃣ AGGREGATION
    # ===============================
    total_revenue = df.select(sum("total_amount")).collect()[0][0]
    total_orders = df.count()

    top_categories = (
        df.groupBy("product_category")
        .sum("total_amount")
        .orderBy(col("sum(total_amount)").desc())
        .limit(5)
        .toPandas()
    )

    # ===============================
    # 7️⃣ TREND ANALYSIS (Monthly Revenue)
    # ===============================
    monthly_trend = (
        df.groupBy("month")
        .sum("total_amount")
        .orderBy("month")
        .toPandas()
    )

    spark.stop()

    return {
        "revenue": round(total_revenue,2),
        "orders": total_orders,
        "top_categories": top_categories.to_dict(orient="records"),
        "monthly_trend": monthly_trend.to_dict(orient="records"),
        "stats": stats.to_dict(orient="records")
    }
