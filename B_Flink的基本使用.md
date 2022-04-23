### **运行程序**

```bash
cd /export/servers/flink/bin
./flink run --class BatchWordCount /export/servers/flink/myproject/Flink.jar

#BatchWordCount 主函数所在的类
#/export/servers/flink/myproject/Flink.jar jar包地址
```

### 结束程序

```bash
cd /export/servers/flink/bin
./flink cancel jobID(程序运行的id)
```

### 查看运行的job

```bash
cd /export/servers/flink/bin
./flink list #查看正在运行的任务
./flink list -a #查看所有任务(包括历史任务和正在运行的任务)
```