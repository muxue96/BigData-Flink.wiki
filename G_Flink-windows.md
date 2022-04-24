# Window 概述

```jsx
streaming 流式计算是一种被设计用于处理无限数据集的数据处理引擎，而无限
数据集是指一种不断增长的本质上无限的数据集，而 window 是一种切割无限数据
为有限块进行处理的手段。
Window 是无限数据流处理的核心，Window 将一个无限的 stream 拆分成有限大
小的”buckets”桶，我们可以在这些桶上做计算操作。
```

# Window 类型

```jsx
Window 可以分成两类：
时间窗口(TimeWindow)：按照时间生成 Window。
计数窗口(CountWindow)：按照指定的数据条数生成一个 Window，与时间无关。
对于 时间窗口，可以根据窗口分配器分成三类：
滚动窗口（Tumbling Window）、滑动窗口（Sliding Window）和会话窗口（Session Window）
对于 计数窗口，可以根据窗口分配器分成两类：
滚动窗口（Tumbling Window）、滑动窗口（Sliding Window）

1.滚动窗口（Tumbling Windows）
将数据依据固定的窗口长度对数据进行切片。
特点：时间对齐，窗口长度固定，没有重叠。
滚动窗口分配器将每个元素分配到一个指定窗口大小的窗口中，滚动窗口有一个固定的大小，并且不会出现重叠。
适用场景：适合做 BI 统计等（做每个时间段的聚合计算）。
2. 滑动窗口（Sliding Windows）
滑动窗口是固定窗口的更广义的一种形式，滑动窗口由固定的窗口长度和滑动间隔组成。
特点：时间对齐，窗口长度固定，可以有重叠。
滑动窗口分配器将元素分配到固定长度的窗口中，与滚动窗口类似，窗口的大小由窗口大小参数来配置，
另一个窗口滑动参数控制滑动窗口开始的频率。因此，滑动窗口如果滑动参数小于窗口大小的话，窗口是可以重叠的，
在这种情况下元素会被分配到多个窗口中。
适用场景：对最近一个时间段内的统计（求某接口最近 5min 的失败率来决定是否要报警）。
3. 会话窗口（Session Windows）
由一系列事件组合一个指定时间长度的 timeout 间隙组成，类似于 web 应用的session，也就是
一段时间没有接收到新数据就会生成新的窗口。
特点：时间无对齐。
session 窗口分配器通过 session 活动来对元素进行分组，session 窗口跟滚动窗口和滑动窗口相比，
不会有重叠和固定的开始时间和结束时间的情况，相反，当它在一个固定的时间周期内不再收到元素，
即非活动间隔产生，那个这个窗口就会关闭。一个 session 窗口通过一个 session 间隔来配置，
这个 session 间隔定义了非活跃周期的长度，当这个非活跃周期产生，那么当前的 session 将关闭
并且后续的元素将被分配到新的 session 窗口中去。

其实flink进行窗口计算时，分为两种情况：分组窗口和非分组窗口。因此，在进行窗口计算之前，必须指定好
数据流是分组的还是不分组的。对于分组数据流，需要先使用keyBy（）函数把无线数据流拆分成逻辑分组的数
据流，然后再调用window函数执行窗口计算，对于非分组的数据流，则直接调用windowAll函数执行窗口计算。
使用windowAll的话Flink底层会把所有的数据都直接发送到同一个分区里，相当于并行度变为1，性能变低。
```

---

# 时间语义

Event Time：是事件创建的时间。它通常由事件中的时间戳描述，例如采集的日志数据中，每一条日志都会记录自己的生成时间，Flink 通过时间戳分配器访问事件时间戳。

```scala
val senv = StreamExecutionEnvironment.getExecutionEnvironmen
senv.setStreamTimeCharacteristic(TimeCharacteristic.EventTime)
```

Ingestion Time：是数据进入 Flink 的时间。

```scala
val senv = StreamExecutionEnvironment.getExecutionEnvironmen
senv.setStreamTimeCharacteristic(TimeCharacteristic.IngestionTime)
```

Processing Time：是每一个执行基于时间操作的算子的本地系统时间，与机器相关，默认的时间属性就是Processing Time

```scala
val senv = StreamExecutionEnvironment.getExecutionEnvironmen
senv.setStreamTimeCharacteristic(TimeCharacteristic.ProcessingTime)
```

---

# 窗口分配器

## 时间窗口

### 滚动时间窗口

```scala
//基于事件时间的滚动窗口
val datastream = stream.keyBy(0).window(TumblingEventTimeWindows.of(Time.seconds(15)))//可以设置第二个参数设定偏移量
//基于处理时间的滚动窗口
val datastream = stream.keyBy(0).window(TumblingProcessingTimeWindows.of(Time.seconds(15)))//可以设置第二个参数设定偏移量

快捷方法：timewindow()只输入一个参数,调用的是滚动窗口（常用）
val datastream = stream.keyBy(0).timeWindow(Time.seconds(15))
//参数是窗口大小(时间间隔)
时间间隔(窗口大小)可以通过Time.milliseconds(x)，Time.seconds(x)，Time.minutes(x)等其中的一个来指定。
```

### 滑动时间窗口

```scala
//基于事件时间的滑动窗口
val datastream = stream.keyBy(0).window(SlidingEventTimeWindows.of(Time.seconds(15),Time.seconds(5)))//可以设置第三个参数设定偏移量
//基于处理时间的滑动窗口
val datastream = stream.keyBy(0).window(SlidingProcessingTimeWindows.of(Time.seconds(15),Time.seconds(5)))//可以设置第三个参数设定偏移量

快捷方法：timewindow()输入两个参数,调用的是滑动窗口（常用）
val datastream = stream.keyBy(0).timeWindow(Time.seconds(15),Time.seconds(5)))
//第一个参数是窗口大小(时间间隔)，第二个参数是滑动步长
时间间隔(窗口大小)和滑动步长可以通过Time.milliseconds(x)，Time.seconds(x)，Time.minutes(x)等其中的一个来指定。
```

### 会话窗口

```scala
//基于事件时间的会话窗口
val datastream = stream.keyBy(0).window(EventTimeSessionWindows.withGap(Time.seconds(15)))
//基于处理时间的会话窗口
val datastream = stream.keyBy(0).window(ProcessingTimeSessionWindows.withGap(Time.seconds(15)))
超时时间可以通过Time.milliseconds(x)，Time.seconds(x)，Time.minutes(x)等其中的一个来指定。
```

注意：

```scala
用timeWindow()定义窗口时，窗口时间类型会根据程序中设置的的TimeCharacteristic的值来决定。当在
程序中设置了env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime)时，Flink会创建
TumblingEventTimeWindows；设置了env.setStreamTimeCharacteristic(TimeCharacteristic.ProcessingTime)时，
Flink会创建TumblingProcessingTimeWindows。
注：如果想使用偏移量，不能使用timeWindow()，只能使用window()
```

## 计数窗口

### 滚动计数窗口

```scala
//输入一个参数，参数是窗口大小(数量大小)
val datastream = stream.keyBy(0).countWindow(15)
```

### 滑动计数窗口

```scala
//输入两个参数，第一个参数是窗口大小(数量大小)，第二个参数是滑动步长
val datastream = stream.keyBy(0).countWindow(15，5)
```

---

# 窗口函数

窗口函数(window function)定义了要对窗口中收集的数据做的计算操作

```scala
窗口函数可以分为两类：
增量聚合函数（incremental aggregation functions）：
每条数据到来就进行计算，保持一个简单的状态
ReduceFunction, AggregateFunction

全窗口函数（full window functions）：
先把窗口所有数据收集起来，等到计算的时候会遍历所有数据
ProcessWindowFunction
```

# 其他可选API

trigger()：触发器，定义 window 什么时候关闭，触发计算并输出结果

evitor()：移除器，定义移除某些数据的逻辑

allowedLateness()：允许处理迟到的数据

sideOutputLateData()：将迟到的数据放入侧输出流

getSideOutput()：获取侧输出流

---

# 水位线（Watermark）

### Watermark的概念

```scala
1)Watermark是一种衡量EventTime进展的机制
2)Watermark是用于处理乱序事件的，而正确的处理乱序事件，通常用Watermark机制结合window来实
3)数据流中的Watermark用于表示timestamp小于Watermark的数据，都已经到达了，因此，window的执行也是由Watermark触发的
4)Watermark可以理解成一个延迟触发机制，我们可以设置Watermark的延时时长 t，每次系统会校验已经到达的数据中最大的maxEventTime，
	然后认定eventTime小于maxEventTime - t 的所有数据都已经到达，如果有窗口的停止时间等于maxEventTime – t，那么这个窗口被触发执行。### 设置watermark
```

### 生成Watermark

assignAscendingTimestamps()：参数有两种
AssignerWithPeriodicWatermarks 周期性生成watermark（常用），适用于数据密集的时候
AssignerWithPunctuatedWatermarks 来一个数据生成一个watermark，适用于数据稀疏的时候

```scala
有序数据
.assignAscendingTimestamps(_.timestamp * 1000L)//提取时间戳
乱序数据
.assignTimestampsAndWatermarks(
			new BoundedOutOfOrdernessTimestampExtractor[SensorReading](Time.seconds(3)) {
      override def extractTimestamp(t: SensorReading): Long = t.timestamp * 1000L//转成毫秒数
})//提取时间戳
```

```scala
固定周期时间生成watermark
senv.setStreamTimeCharacteristic(TimeCharacteristic.EventTime)//设置时间语义
//如果是TimeCharacteristic.EventTime默认是200ms；如果是TimeCharacteristic.ProcessingTime默认是0（不生成watermark）
senv.getConfig.setAutoWatermarkInterval(500)
//参数单位是毫秒，生成watermark的时间间隔，默认是200ms
```

案例：

[watermark.scala](https://github.com/muxue96/BigData-Flink/blob/281812cce97ec62c7ca32341e230abf3d6eeadb5/%E4%BB%A3%E7%A0%81/watermark.scala)

### 自定义Watermark

状态管理