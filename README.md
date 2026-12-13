# 网站日志分析与电影推荐系统
基于Hadoop+Spark实现的大数据分析系统，包含NASA网站日志分析与MovieLens电影推荐，并使用Flask+ECharts进行可视化展示。

## 系统展示
<img width="1280" height="572" alt="屏幕截图 2026-12-13 173727" src="https://github.com/user-attachments/assets/34715f90-f368-4d8e-81ef-1f5226baf360" />

## 环境依赖
- Hadoop 3.3.6
- Spark 3.2.1
- Python 3.8.0
- Flask
- Pandas
- ECharts

## 快速运行
1. **上传数据到HDFS**
```bash
hdfs dfs -mkdir -p /data/logs /data/movielens
hdfs dfs -put access.log /data/logs/
hdfs dfs -put ratings.csv movies.csv /data/movielens/
```
2. **运行Spark分析任务**
```bash
python3 spark_jobs/log_analysis.py
python3 spark_jobs/als_recommend.py
python3 spark_jobs/export_data.py
```
3. **启动可视化网页**
```bash
pip3 install flask pandas
python3 webapp/app.py
```
4. **在浏览器中访问:http://localhost:5000**

## 项目结构
- spark_jobs/: Spark数据清洗与模型训练代码
- webapp/: Flask后端接口与ECharts前端页面
- result/: 计算生成的CSV结果文件
