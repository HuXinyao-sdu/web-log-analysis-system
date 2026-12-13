#ALS电影推荐(协同过滤推荐：交叉验证调参+生成Top10推荐)
from pyspark.sql import SparkSession 
from pyspark.sql.functions import col,explode
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.tuning import ParamGridBuilder,CrossValidator

#创建sparksession构建器
spark=(SparkSession.builder 
	  .appName("MovieALSRecommend") 
	  .master("local[*]")
	  .config("spark.driver.memory","2g")
	  .config("spark.sql.shuffle.partitions","2")
	  .enableHiveSupport() 
	  .getOrCreate())
	
#读取HDFS上的评分数据并进行类型转换
ratings=spark.read.csv("hdfs:///data/movielens/ratings.csv",header=True,inferSchema=True) \
	.select( 
		col('userId').cast('int'),
		col('movieId').cast('int'),
		col('rating').cast('float'),
	)

#根据评分数据划分训练集和测试集
train,test=ratings.randomSplit([0.8,0.2],seed=42)

"""初始化ALS模型
userCol:指定用户列
itemCol:指定电影列
ratingCol:指定评分列
coldStartStrategy:预测时丢弃冷启动产生的NaN，避免RMSE变为NaN
nonnegative:强制隐向量非负，提升可解释性
seed:设置随机种子，保证结果可复现
"""
als=ALS(
	userCol='userId',
	itemCol='movieId',
	ratingCol='rating',
	coldStartStrategy='drop',
	nonnegative=True,
	seed=42,
)

"""构建参数网格
als.rank:隐向量维度
als.regParam:正则强度
als.maxIter:迭代次数
"""
param_grid=ParamGridBuilder() \
	.addGrid(als.rank,[10,20,50]) \
	.addGrid(als.regParam,[0.01,0.1]) \
	.addGrid(als.maxIter,[10,15]) \
	.build()

"""构建评估器
metricName='rmse':评估指标设为RMSE
labelCol='rating':指定真实值列
predictionCol='prediction':指定预测值列
"""
evaluator = RegressionEvaluator(
	metricName='rmse',
	labelCol='rating',
	predictionCol='prediction',
)

"""构建交叉验证器cv
estimator=als:待调参的模型
estimatorParamMaps=param_grid:设置参数网格
evaluator:设置评估器
numFolds=3:3折交叉验证
"""
cv=CrossValidator(
	estimator=als,
	estimatorParamMaps=param_grid,
	evaluator=evaluator,
	numFolds=3,
)

#在训练集上进行交叉验证，返回最优模型
cv_model=cv.fit(train)
#用最优模型进行预测，返回prediction列
pred=cv_model.transform(test)
#计算模型损失值并打印
rmse=evaluator.evaluate(pred)
print(f"最佳模型 RMSE={rmse:.4f}")

#为所有用户生成Top10推荐
recs=cv_model.bestModel.recommendForAllUsers(10)

#展开推荐结果便于查看：userId,movieId,rating
recs_flat=recs.select(
	'userId',
	explode('recommendations').alias('rec')
).select(
	'userId',
	col('rec.movieId').alias('movieId'),
	col('rec.rating').alias('score')
)

recs_flat.write.mode('overwrite').saveAsTable('movie_recs')
print("推荐结果已写入movie_recs表")
#停止sparksession并释放进程
spark.stop()
