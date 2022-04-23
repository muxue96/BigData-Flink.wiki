### 批处理 wordcount

```scala
import org.apache.flink.api.scala.ExecutionEnvironment
import org.apache.flink.api.scala._
object BatchWordCount {
  def main(args: Array[String]): Unit = {
    import org.apache.flink.api.scala._
    // 创建批处理执行环境
    val benv = ExecutionEnvironment.getExecutionEnvironment
    // 从文件中读取数据
    val inputPath = "file:///export/servers/flink/myproject/test1.txt"
    val inputDS = benv.readTextFile(inputPath)
    // 分词之后，对单词进行 groupby 分组，然后用 sum 进行聚合
    val wordCountDS = inputDS
      .flatMap(_.split(" "))
      .map((_, 1))
      .groupBy(0)
      .sum(1)
    // 打印输出
    wordCountDS.print()
  }
}
```

### 流处理 wordcount

```scala
import org.apache.flink.api.java.utils.ParameterTool
import org.apache.flink.streaming.api.scala._
object StreamWordCount {
  def main(args: Array[String]): Unit = {
    // 从外部命令中获取参数.作为主机名和端口号
    val params: ParameterTool = ParameterTool.fromArgs(args)
    val host: String = params.get("host")
    val port: Int = params.getInt("port")
    // 创建流处理环境
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    // 接收 socket 文本流
    val textDstream = env.socketTextStream(host,port)
    // flatMap 和 map 需要引用的隐式转换
    val dataStream = textDstream
      .flatMap(_.split(" "))
      .filter(_.nonEmpty)
      .map((_,1))
      .keyBy(0)
      .sum(1)
    dataStream.print().setParallelism(1)//setParallelism设置并行度
    // 启动 executor，执行任务
    env.execute("Socket stream word count")
  }
}
```

这个程序要打包成jar包，然后执行下面操作

```jsx
先在一个终端启动一个服务
nc -lk 7777(端口号)
cd /export/servers/flink/bin
./flink run --class StreamWordCount /export/servers/flink/myproject/Flink.jar --host master --port 7777

#StreamWordCount 主函数所在的类
#/export/servers/flink/myproject/Flink.jar jar包地址
#host main方法参数名
#port main方法参数名
#master 运行程序的主机名
#7777 端口号

tail -F flink-root-taskexecutor-0-master.out 监控日志文件
#flink-root-taskexecutor-0-master.out 日志文件
```