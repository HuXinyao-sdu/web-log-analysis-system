#编写Flask可视化后端
#Flask：web轻量级应用框架
from flask import Flask,render_template,jsonify #导入应用类flask，render_template渲染HTML模板，jsonify把python对象转为JSON响应
import pandas as pd #用于读取CSV结果文件
import os #用于拼接文件路径，判断文件是否存在

#创建flask应用实例
#__name__：当前模块名
app=Flask(__name__)

#获取当前app文件所在绝对路径
BASE_DIR=os.path.dirname(os.path.abspath(__file__))
#创建CSV导出路径
RESULT_DIR=os.path.join(BASE_DIR,'..','result')

#定义CSV安全读取函数
def read_csv_safe(filename):
	#获取CSV所在地址
	path=os.path.join(RESULT_DIR,filename)
	#若地址存在，读取并返回文件内容
	if os.path.exists(path):
		return pd.read_csv(path,header=None)
	#地址不存在则返回空表，避免发生异常
	return pd.DataFrame()
	
#路由：访问网站根路径时触发
@app.route('/')
def index():
	#渲染templates/index.html模板并返回给浏览器
	return render_template('index.html')

#路由：前端请求获取24小时访问分布数据
@app.route('/api/hourly')
def api_hourly():
	#读取24小时访问分布数据csv文件
	df=read_csv_safe('hourly.csv')
	if df.empty:
		return jsonify({'hours':[],'counts':[]})
	#给数据列命名
	df.columns=['hour','count']
	#按小时数对数据进行排序
	df=df.sort_values('hour')
	
	#将数据转为list列表，并使用jsonify打包为json返回给前端
	#JSON：前端后端存储和交换文本信息的语法/数据格式
	return jsonify({
		'hours':df['hour'].astype(int).tolist(),
		'counts':df['count'].astype(int).tolist()
	})

#路由：TopIP数据
@app.route('/api/top_ip')
def api_top_ip():
	#读取csv数据
	df=read_csv_safe('top_ip.csv')
	if df.empty:#若为空则返回空列表
		return jsonify([])
	#命名列
	df.columns=['ip','count']
	#转为字典列表并转换为jsonify格式返回给前端
	#优化：限制只返回前20条数据，避免网站因数据量过大而崩溃
	return jsonify(df.head(20).to_dict(orient='records'))

#路由：status数据-状态码分布
@app.route('/api/status')
def api_status():
	df=read_csv_safe('status.csv')
	if df.empty:
		return jsonify([])
	df.columns=['status','count']
	return jsonify(df.to_dict(orient='records'))

#路由：Top URL
@app.route('/api/top_url')
def api_top_url():
	df=read_csv_safe('top_url.csv')
	if df.empty:
		return jsonify([])
	df.columns=['url','count']
	#优化：限制只返回前20条数据，避免网站因数据量过大而崩溃
	return jsonify(df.head(20).to_dict(orient='records'))

#路由：电影推荐结果
@app.route('/api/recs')
def api_recs():
	df=read_csv_safe('recs.csv')
	if df.empty:
		return jsonify([])
	df.columns=['userId','movieId','score']
	#优化：限制只返回前50条数据，避免网站因数据量过大而崩溃
	return jsonify(df.head(50).to_dict(orient='records'))

#定义主程序入口
if __name__=='__main__':
	#host='0.0.0.0'：允许局域网访问；设置端口为5000
	#debug：开启调试模式，代码改动自动重载，报错显示详细堆栈
	app.run(host='0.0.0.0',port=5000,debug=True)
