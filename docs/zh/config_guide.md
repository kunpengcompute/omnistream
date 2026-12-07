# 配置指南

本文介绍OmniStream各功能模块的配置项，包括配置名称、默认值、功能说明和适用范围，各配置项均自V1.5.0版本开始支持。
除非特别说明，配置项均写入Flink安装目录下的`conf/flink-conf.yaml`（本文档以`$FLINK_HOME/conf/flink-conf.yaml`指代该文件，`FLINK_HOME`为Flink安装目录），修改集群级配置后需要重启相关Flink进程才能生效。

## 配置项

本文所说的native化指由OmniStream的C++实现执行受支持的Flink算子。

| 配置名称                                     | 默认值     | 功能说明                                                                                       | 适用范围                                                                         |
|------------------------------------------|---------|--------------------------------------------------------------------------------------------|------------------------------------------------------------------------------|
| `omni.task-fallback.source-sink.enabled` | `false` | 该配置项适用于SQL作业场景，默认关闭。默认状态下，任意算子不支持native化时，整个作业回退。开启该配置项后，不支持native化的Source或Sink所在Task会单独回退 | SQL作业中的中间算子均支持native化，但Source或者Sink不支持native化时，可打开该配置项，以获取中间算子native化带来的性能收益 |

以启用Source或Sink所在Task单独回退为例，在配置文件中添加以下配置。

```yaml
omni.task-fallback.source-sink.enabled: true
```

重启相关Flink进程后，可提交含不支持native化的Source或Sink的SQL作业进行确认：仅该Source或Sink所在的Task回退为Flink原生执行，其余Task仍以native化方式执行，表示该配置项已生效。

## 修订记录

| 文档版本 | 发布日期       | 修改说明     |
|------|------------|----------|
| 01   | 2026-12-30 | 第一次正式发布。 |
