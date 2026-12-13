#用于从hive数据仓库中导出上传的表到本地结果文件夹中，供后端使用
from pyspark.sql import SparkSession
import os

# 初始化 Spark，必须开启 Hive 支持才能读到刚才的表
spark = (SparkSession.builder
         .appName("ExportData")
         .master("local[*]")
         .config("spark.driver.memory", "2g")
         .config("spark.sql.shuffle.partitions", "2")
         .enableHiveSupport()
         .getOrCreate())

# 定义要导出的表名和对应的文件名
tables = {
    "log_hourly": "hourly.csv",
    "log_top_ip": "top_ip.csv",
    "log_status": "status.csv",
    "log_top_url": "top_url.csv",
    "movie_recs": "recs.csv" 
}

# 确保 result 文件夹存在
os.makedirs("result", exist_ok=True)

for table_name, file_name in tables.items():
    try:
        print(f"正在导出 {table_name} 到 {file_name} ...")
        # 用 Spark 读取 Hive 表
        df = spark.sql(f"SELECT * FROM {table_name}")
        
        # 转换为 Pandas DataFrame，去掉表头（header=False），然后保存为 CSV
        # 这里用 toPandas 是因为数据量不大（都是聚合后的几十行数据），完全没压力
        pandas_df = df.toPandas()
        pandas_df.to_csv(f"result/{file_name}", header=False, index=False)
        print(f"{file_name} 导出成功！")
    except Exception as e:
        print(f"导出 {table_name} 失败（可能表不存在，请确认是否跑完了前一步）：{e}")

print("全部导出任务结束!")
spark.stop()
