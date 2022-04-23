## Environment（创建执行环境）

```scala
getExecutionEnvironment 会根据查询运行的方式决定返回什么样的运行环境，是最常用的一种创建执行环境的方式
创建批处理执行环境
val env: ExecutionEnvironment = ExecutionEnvironment.getExecutionEnvironmen
创建流处理执行环境
val env = StreamExecutionEnvironment.getExecutionEnvironment
```

---

## Source（数据源模块）

### 从集合数据源读取数据

```scala
从元素集合中创建DataStream数据集
val dataStream = List(("a",1),("b",6),("b",2),("a",4))
val stream = senv.fromCollection(dataStream)
从列表中创建DataStream数据集
val dataStream = List(1,2,3,4)
val stream = senv.fromElements(dataStream)
```

### 从文件数据源读取数据

```scala
val inputpath = "文件路径"
val stream = env.readTextFile(inputpath)
```

### 从Socket数据源读取数据

```scala
val textDstream = env.socketTextStream(IP地址,端口号)
（在入门案例有详细的过程）
```

### 从Kafka数据源读取数据

```scala
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer

import java.util.Properties

object KafkaWordCount {
  def main(args: Array[String]): Unit = {
    // 创建执行环境
    val senv = StreamExecutionEnvironment.getExecutionEnvironment
    // 从kafka中读取数据
    val properties = new Properties()//创建Properties对象
    properties.setProperty("bootstrap.servers","master:9092")//"master:9092"：要接受数据的主机和端口号
    properties.setProperty("group.id","consumer-group")//所在的消费组，可以不做设置
		//"sensor":topic名称，new SimpleStringSchema():序列化反序列化器，properties:加载配置文件
    val stream = senv.addSource(new FlinkKafkaConsumer[String]("sensor",new SimpleStringSchema(),properties))
		//输出结果
    stream.print()
		//触发程序执行
    senv.execute("KafkaWordCount")
  }
}
```

```bash
启动flink集群
cd /export/servers/flink
./bin/start-cluster.sh
启动zookeeper
cd /export/servers/kafka
nohup bin/zookeeper-server-start.sh config/zookeeper.properties >log/zookeeper/zookeeper.log 2>1 &
启动kafka
cd /export/servers/kafka
nohup bin/kafka-server-start.sh config/server.properties >log/kafka/kafka.log 2>1 &
先在一个终端创建一个生产者
cd /export/servers/kafka
./bin/kafka-console-producer.sh --broker-list master:9092 --topic sensor
然后把打包好的程序提交到集群中
cd /export/servers/flink
./bin/flink run --class KafkaWordCount /export/servers/flink/myproject/dome/Flink.jar

还要把三个包放到lib目录下(三台机器都要)
flink-connector-kafka_2.11-1.10.2.jar
flink-connector-kafka-base_2.11-1.10.2.jar
kafka-clients-2.2.0.jar
```

### 自定义Source

```scala
val stream = senv.addSource(new MySensorSource())
创建一个类继承SourceFunction,然后重写cancel方法和run方法
```

案例：

```scala
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.functions.source.SourceFunction
import scala.util.Random

case class SensorReading(id: String, timestamp: Long, temperature: Double)
object KafkaWordCount {
  def main(args: Array[String]): Unit = {
    // 创建执行环境
    val senv = StreamExecutionEnvironment.getExecutionEnvironment
    val stream = senv.addSource(new MySensorReading())
    stream.print()
    senv.execute("MySourceFunction")
  }
}
//自定义SourceFunction
class MySensorReading() extends SourceFunction[SensorReading]{
  var running: Boolean = true
  override def cancel() : Unit = running = false
  //定义一个随机数发生器
  val rand = new Random()

  override def run(sourceContext: SourceFunction.SourceContext[SensorReading]): Unit = {

    //随机生成一组（10个）传感器的初始温度：(id,temp)
    var curTemp = 1.to(10).map(i => ("sensor_" + i, rand.nextDouble() * 100))
    //定义无线循环，不停地产生数据，除非被cancel
    while (running) {
      //在上次数据基础上微调，更新温度值
      curTemp = curTemp.map(
        data => (data._1,data._2+rand.nextGaussian())
      )
      //获取当前时间戳，加入到数据中,调用sourceContext的collect方法把数据发送出去
      val curTime = System.currentTimeMillis()
      curTemp.foreach(data => sourceContext.collect(SensorReading(data._1,curTime,data._2)))
      //间隔100ms
      Thread.sleep(10000)
    }
  }
}
```

[MySourceFunction.scala](https://github.com/muxue96/BigData-Flink/blob/281812cce97ec62c7ca32341e230abf3d6eeadb5/%E4%BB%A3%E7%A0%81/MySourceFunction.scala)

---

## Transform（数据转换模块）

map：

```scala
val streamMap = stream.map { x => x * 2 }
```

flatMap：

```scala
val streamFlatMap = stream.flatMap{x => x.split(" ")}
```

filter：

```scala
val streamFilter = stream.filter{x => x == 1}
```

KeyBy：

```scala
DataStream → KeyedStream：
逻辑地将一个流拆分成不相交的分区，每个分区包含具有相同 key 的元素，在内部以 hash 的形式实现的
```

滚动聚合算子（Rolling Aggregation）

```scala
sum(),min(),max(),minBy(),maxBy()
这些算子可以针对KeyedStream 的每一个支流做聚合
```

reduce：

```scala
KeyedStream → DataStream：
一个分组数据流的聚合操作，合并当前的元素和上次聚合的结果，产生一个新的值，
返回的流中包含每一次聚合的结果，而不是只返回最后一次聚合的最终结果
数据：
sensor_1,1638784923173,0.7322802101236954
sensor_2,1638784923173,89.53655981694897
sensor_3,1638784923173,38.92954846237266
sensor_4,1638784923173,22.837549776964245
sensor_1,1638784923175,0.7522802101236954
sensor_1,1638784923179,0.7228021012369542
案例：
import org.apache.flink.streaming.api.scala._
//定义一个样例类，温度传感器
case class SensorReading(id:String,timestamp:Long,temperature:Double)
object SourceTest {
  def main(args: Array[String]): Unit = {
    //创建执行环境
    val senv = StreamExecutionEnvironment.getExecutionEnvironment
    senv.setParallelism(1)
    //读取数据
    val stream = senv.readTextFile("E:\\Flink\\src\\main\\java\\data").map(_.split(","))
    val stream1 = stream.map(x => {
        SensorReading(x(0),x(1).toLong,x(2).toDouble)
      })
    val stream2 = stream1
      .keyBy("id")
      .reduce((x,y) => SensorReading(x.id,y.timestamp,x.temperature.min(y.temperature)))
    //打印输出
    stream2.print()
    //执行
    senv.execute("SourceTest")
  }
}
```

split 和 select：

```scala
Split：
DataStream → SplitStream：根据某些特征把一个 DataStream 拆分成两个或者多个 DataStream
select：
SplitStream→DataStream：从一个 SplitStream 中获取一个或者多个DataStream
案例：
import org.apache.flink.streaming.api.scala._
//定义一个样例类，温度传感器
case class SensorReading(id:String,timestamp:Long,temperature:Double)
object split_select {
  def main(args: Array[String]): Unit = {
    //创建执行环境
    val senv = StreamExecutionEnvironment.getExecutionEnvironment
    senv.setParallelism(1)
    //读取数据
    val stream = senv.readTextFile("E:\\Flink\\src\\main\\java\\data").map(_.split(","))
    val stream1 = stream.map(x => {
        SensorReading(x(0),x(1).toLong,x(2).toDouble)
      })
    val splitstream = stream1.split(data => {if (data.temperature > 30.0) Seq("high") else Seq("low")})
    val highStream = splitstream.select("high")
    val lowStream = splitstream.select("low")
    val allStream = splitstream.select("high","low")
    //打印输出
    highStream.print("high")
    lowStream.print("low")
    allStream.print("all")

    //执行
    senv.execute("split_select")
  }
}
```

![Untitled](https://user-images.githubusercontent.com/90905777/164888447-264f0d4c-410e-47fa-b340-9e5a8f1fc728.png)

![Untitled 1](https://user-images.githubusercontent.com/90905777/164888461-d4d4d502-3b57-4b3a-9538-1740779de36c.png)


connect和CoMap：

```scala
Connect：
DataStream,DataStream → ConnectedStreams：连接两个保持他们类型的数据流，两个数据流被 Connect 之后，只是被放在了一个同一个流中，
内部依然保持各自的数据和形式不发生任何变化，两个流相互独立
CoMap：
ConnectedStreams → DataStream：作用于 ConnectedStreams 上，功能与 map和 flatMap 一样，
对 ConnectedStreams 中的每一个 Stream 分别进行 map 和 flatMap处理
案例：
import org.apache.flink.streaming.api.scala._
//定义一个样例类，温度传感器
case class SensorReading(id:String,timestamp:Long,temperature:Double)
object split_select {
  def main(args: Array[String]): Unit = {
    //创建执行环境
    val senv = StreamExecutionEnvironment.getExecutionEnvironment
    senv.setParallelism(1)
    //读取数据
    val stream = senv.readTextFile("E:\\Flink\\src\\main\\java\\data").map(_.split(","))
    val stream1 = stream.map(x => {
        SensorReading(x(0),x(1).toLong,x(2).toDouble)
      })
    val splitstream = stream1.split(data => {if (data.temperature > 30.0) Seq("high") else Seq("low")})
    val highStream = splitstream.select("high")
    val lowStream = splitstream.select("low")
    //合流
    val warningStream = highStream.map(data => (data.id,data.temperature))
    val connectedStreams = warningStream.connect(lowStream)

    //用coMap对数据进行分别处理
    val coMapresultStream = connectedStreams
      .map(
        warningStream => (warningStream._1,warningStream._2,"warning"),
        lowStream => (lowStream.id,"healthy")
      )
    coMapresultStream.print()
    //执行
    senv.execute("split_select")
  }
}
```
![28a8854b0ccb12a5e3170f6cec756fa](https://user-images.githubusercontent.com/90905777/164888347-181a70be-5654-4746-9881-d37215f63037.png)

![28a8854b0ccb12a5e3170f6cec756fa 1](https://user-images.githubusercontent.com/90905777/164888350-012e30e2-6407-492e-b216-d278710f3875.png)

union：

```scala
DataStream → DataStream：
对两个或者两个以上的DataStream进行union操作，产生一个包含所有 DataStream 元素的新 DataStream

val unitionStream = lowStream.union(highStream)

Connect 与 Union 区别：
1. Union 之前两个流的类型必须是一样，Connect 可以不一样，在之后的 coMap中再去调整成为一样的。
2. Connect 只能操作两个流，Union 可以操作多个。
```

![Untitled 2](https://user-images.githubusercontent.com/90905777/164888493-05563b94-c941-4d3a-8bb8-d637f3959bcd.png)

---

## Sink（数据输出模块）

```scala
Flink 没有类似于 spark 中 foreach 方法，让用户进行迭代的操作。虽有对外的
输出操作都要利用 Sink 完成。最后通过类似如下方式完成整个任务最终输出操作。
stream.addSink(new MySink(xxxx))
官方提供了一部分的框架的 sink，除此以外，需要用户自定义实现 sink
```

### Sink-kafka

```scala
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer
case class SensorReading(id:String,timestamp:Long,temperature:Double)
object kafkasink {
  def main(args: Array[String]): Unit = {
    //创建执行环境
    val senv = StreamExecutionEnvironment.getExecutionEnvironment
    senv.setParallelism(1)
    //读取数据
    val inputStream = senv.readTextFile("/root/data").map(_.split(","))
    val outputStream = inputStream.map(x => {
      SensorReading(x(0),x(1).toLong,x(2).toDouble).toString
    })

    outputStream.addSink(new FlinkKafkaProducer[String]("master:9092","sinktest",new SimpleStringSchema()))

    senv.execute("kafka sink test")
  }
}
```

```bash
启动flink集群
cd /export/servers/flink
./bin/start-cluster.sh
启动zookeeper
cd /export/servers/kafka
nohup bin/zookeeper-server-start.sh config/zookeeper.properties >log/zookeeper/zookeeper.log 2>1
启动kafka
cd /export/servers/kafka
nohup bin/kafka-server-start.sh config/server.properties >log/kafka/kafka.log 2>1 &
先在一个终端创建一个消费者
cd /export/servers/kafka
./bin/kafka-console-consumer.sh --bootstrap-server master:9092   --topic sinktest
然后把打包好的程序提交到集群中
cd /export/servers/flink
./bin/flink run --class kafkasink /root/Flink.jar
```

### Sink-redis

```scala
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}

case class SensorReading(id:String,timestamp:Long,temperature:Double)
//定义一个RedisMapper
class MyRedisMapper extends RedisMapper[SensorReading]{
	//重写三个方法，快捷键：ctrl+i
  //定义保存的数据写入redis的命令，HSET 表明 可以 key value
  override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.HSET,"sensor_rtemp")
  //将温度值指定为value
  override def getKeyFromData(t: SensorReading): String = t.temperature.toString
  //将id指定为key
  override def getValueFromData(t: SensorReading): String = t.id
}
object ReditsSink {
  def main(args: Array[String]): Unit = {
      //创建执行环境
      val senv = StreamExecutionEnvironment.getExecutionEnvironment
      senv.setParallelism(1)

      //读取数据
      val inputStream = senv.readTextFile("/root/data").map(_.split(","))
      val outputStream = inputStream.map(x => {
        SensorReading(x(0),x(1).toLong,x(2).toDouble)
      })
    //定义一个FlinkJedisCpfigBase
    val conf = new FlinkJedisPoolConfig.Builder()
      .setHost("localhost")
      .setPort(6379)
      .build()

    outputStream.addSink(new RedisSink[SensorReading](conf,new MyRedisMapper))

    senv.execute("redis sink test")

  }
}
```

### Sink-ElasticSearch

### Sink-MySQL