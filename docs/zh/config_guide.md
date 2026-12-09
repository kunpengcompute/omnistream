# 配置指南

本文介绍OmniStream各功能模块的配置项，包括配置名称、默认值、功能说明和适用范围，各配置项均自V1.5.0版本开始支持。
除非特别说明，配置项均写入Flink安装目录下的`conf/flink-conf.yaml`（本文档以`$FLINK_HOME/conf/flink-conf.yaml`指代该文件，`FLINK_HOME`为Flink安装目录），修改集群级配置后需要重启相关Flink进程才能生效。

## 配置项

本文所说的native化指由OmniStream的C++实现执行受支持的Flink算子。

| 配置名称                                     | 默认值    | 功能说明                                                                                       | 适用范围                                                                         |
|------------------------------------------|--------|--------------------------------------------------------------------------------------------|------------------------------------------------------------------------------|
| `omni.task-fallback.source-sink.enabled` | `false` | 该配置项适用于SQL作业场景，默认关闭。默认状态下，任意算子不支持native化时，整个作业回退。开启该配置项后，不支持native化的Source或Sink所在Task会单独回退 | SQL作业中的中间算子均支持native化，但Source或者Sink不支持native化时，可打开该配置项，以获取中间算子native化带来的性能收益 |
| `omni.segment.size` | `3000` | native Shuffle缓冲段大小，单位为字节。用于设置网络内存缓冲池和Netty缓冲池的普通缓冲段大小，并参与对象缓冲池的内存预算计算 | TaskManager级配置，适用于native Shuffle；可根据数据大小和内存预算调整 |
| `omni.total.segments` | `32768` | 每个TaskManager的native Shuffle各全局缓冲池的段数容量，包括网络内存缓冲池、对象缓冲池和Netty缓冲池。Netty缓冲池创建本地池时，各本地池最低缓冲需求之和不能超过此值 | TaskManager级配置，适用于native Shuffle；可根据并行度、通道数和内存预算调整 |
| `omni.kafka.consumer.max.poll.records` | `1000` | native Kafka消费者单次poll最多获取的记录数，单位为条，取正整数。有效配置会覆盖消费者的`max.poll.records`，且可超过`1000`；未设置或配置无效时，沿用消费者配置并将批量上限限制为`1000`，消费者未配置时使用`1000` | TaskManager级配置，仅适用于native Kafka Source；可根据吞吐需求和单批处理的内存开销调整 |

以启用Source或Sink所在Task单独回退为例，在配置文件中添加以下配置。

```yaml
omni.task-fallback.source-sink.enabled: true
```

重启相关Flink进程后，可提交含不支持native化的Source或Sink的SQL作业进行确认：仅该Source或Sink所在的Task回退为Flink原生执行，其余Task仍以native化方式执行，表示该配置项已生效。

## 修订记录

| 文档版本 | 发布日期       | 修改说明     |
|------|------------|----------|
| 01   | 2026-12-30 | 第一次正式发布。 |
