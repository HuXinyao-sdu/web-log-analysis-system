#log_analysis:日志分析，计算PV/UV、IP TopN、24小时分布、状态码、浏览器统计

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
	regexp_extract, col, hour, to_timestamp, count, countDistinct
)

#创建sparkSession构建器
spark=(SparkSession.builder 
	  .appName("WebLogAnalysis") 
	  .master("local[*]") 
	  .config("spark.driver.memory","2g")
	  .config("spark.sql.shuffle.partitions","2")
	  .enableHiveSupport() 
	  .getOrCreate())
	
#定义Combined 日志正则表达式
'''用()划分各捕获组
(\S+):客户端IP
\S+ \S+:跳过ident和auth两个字段，通常为- - 
\[([^\]]+)\]:时间戳
"(\S+) (\S+) \S+":请求方法，URL，协议版本
(\d{3}):HTTP状态码
(\S+):返回字节数
"([^"]*)":Referer
"([^"]*)":User-Agent
'''
LOG_PATTERN=(
	r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) \S+" (\d{3}) (\S+)'
)

#读取HDFS上日志文件为单列DataFrame
df=spark.read.text("hdfs:///data/logs/access.log") \
	.select(
		#使用正则表达式分别提取IP/time_str/url/status/user_agent信息
		regexp_extract('value',LOG_PATTERN,1).alias('ip'),
		regexp_extract('value',LOG_PATTERN,2).alias('time_str'),
		regexp_extract('value',LOG_PATTERN,4).alias('url'),
		regexp_extract('value',LOG_PATTERN,5).alias('status'),
	) \
	.filter(col('ip') != '') #过滤解析失败的行
	
#时间解析：将时间字符串按格式转为timestamp类型并重命名列名为ts
df=(df.withColumn('ts',to_timestamp('time_str','dd/MMM/yyyy:HH:mm:ss Z')) \
	.withColumn('hour',hour('ts')))
	
# PV：统计页面浏览量，即总日志行数
pv=df.count()
# UV：统计独立访客数，即对用户IP进行去重统计
uv=df.select('ip').distinct().count()
#打印
print(f"PV={pv},UV={uv}")

#各维度结果写入Hive表
#1. Top 20 IP
df.groupBy('ip').count() \
	.orderBy('count',ascending=False) \
	.limit(20) \
	.write.mode('overwrite').saveAsTable('log_top_ip')

#2. 24小时分布
df.groupBy('hour').count().orderBy('hour') \
	.write.mode('overwrite').saveAsTable('log_hourly')

#3.状态码分布
df.groupBy('status').count() \
	.write.mode('overwrite').saveAsTable('log_status')

#4.Top 20 URL
df.groupBy('url').count() \
	.orderBy('count',ascending=False) \
	.limit(20) \
	.write.mode('overwrite').saveAsTable('log_top_url')

print("日志分析完成，结果已写入Hive表")
spark.stop()
