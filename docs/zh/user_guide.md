# 用户指南<a name="ZH-CN_TOPIC_0000002549640817"></a>

本文介绍如何使用OmniStream Flink Native化特性。Flink Native化指由OmniStream的C++实现执行受支持的Flink算子。本文涵盖SQL算子和表达式支持情况、DataStream算子和UDF支持情况、SQL与DataStream场景启用OmniStream、创建和恢复Checkpoint/Savepoint以及升级与卸载等维护特性，适用于需要启用OmniStream Flink Native化特性的用户。

## 前提条件

请参见[安装指南](./installation_guide.md)完成相应软件的安装。

## 使用特性<a name="ZH-CN_TOPIC_0000002549520803"></a>

### SQL算子和表达式支持情况<a name="ZH-CN_TOPIC_0000002549640813"></a>

本节介绍在Flink 1.16.3引擎下，OmniStream Flink Native化特性对SQL算子及表达式（含数据类型）的支持范围、限制条件与使用规则。

OmniStream Flink Native化特性支持的算子、表达式、函数如[**表 2** 支持的算子列表](#支持的算子列表)和[**表 3** 支持的表达式列表](#支持的表达式列表)所示，表格中使用符号表示算子和表达式是否支持，符号的含义请参见[**表 1** 算子和表达式支持表格中符号的含义](#算子和表达式支持表格中符号的含义)。

本文档以开源基准测试套件Nexmark的Q0查询作为示例。Nexmark通过《[安装指南](./installation_guide.md#ZH-CN_TOPIC_0000002549064707)》的「安装Nexmark」章节安装，安装在`/usr/local/nexmark`目录。

>![](public_sys-resources/icon-notice.gif) **须知：** 
>
>- [**表 2** 支持的算子列表](#支持的算子列表)和[**表 3** 支持的表达式列表](#支持的表达式列表)中仅描述了OmniStream Flink Native化特性支持或涉及的数据类型，未展示的数据类型是OmniStream Flink Native化特性不支持的。
>- 如果使用OmniStream Flink Native化特性不支持的算子和表达式，会导致执行计划回退为原生执行，对性能会有影响。
>- 使用sql-client交互式界面执行SQL时，推荐将SQL的结果输出到connector为blackhole的数据表中，具体可参考[执行Nexmark Q0](#run-nexmark-q0)。
>- 由于内存限制，默认情况下只支持Calc和LookupJoin算子，其他支持的算子需要通过`export FLINK_PERFORMANCE=false`设置环境变量启用。

**表 1** 算子和表达式支持表格中符号的含义<a id="算子和表达式支持表格中符号的含义"></a>

|符号| 含义                                                                |
|--|-------------------------------------------------------------------|
|S| 表示支持该算子或表达式。                                                      |
|PS| 表示部分支持该算子或表达式，但存在一些限定条件（如仅支持特定的数据类型、参数形式或窗口类型）。具体的限定条件请参见[约束与限制](../../README.md#约束与限制)。 |
|NS| 表示不支持该算子或表达式。                                                     |
|NA| 表示不涉及该算子或表达式。开源版本Flink也没有此输入场景。                                   |
|空白单元格| 表示不适用或需要确认。                                                       |

**表 2** 支持的算子列表<a id="支持的算子列表"></a>

| 支持算子名称                    | BIGINT | VARCHAR | TIMESTAMP(3) |
|---------------------------|--------|---------|--------------|
| Calc                      | S      | S       | S            |
| Sink                      | S      | S       | S            |
| Csv Source                | S      | S       | S            |
| Csv Sink                  | S      | S       | S            |
| Kafka Source              | S      | S       | S            |
| Kafka Sink                | S      | S       | S            |
| Join                      | PS     | PS      | PS           |
| LookupJoin                | PS     | PS      | PS           |
| GroupAggregate            | PS     | PS      | PS           |
| LocalGroupAggregate       | PS     | PS      | PS           |
| GlobalGroupAggregate      | PS     | PS      | PS           |
| IncrementalGroupAggregate | PS     | PS      | PS           |
| LocalWindowAggregate      | PS     | PS      | PS           |
| GlobalWindowAggregate     | PS     | PS      | PS           |
| GroupWindowAggregate      | PS     | PS      | PS           |
| WindowAggregate           | PS     | PS      | PS           |
| WindowJoin                | PS     | PS      | PS           |
| Deduplicate               | PS     | PS      | PS           |
| Expand                    | PS     | PS      | PS           |
| Rank                      | PS     | PS      | PS           |
| Correlate                 | PS     | PS      | PS           |

**表 3** 支持的表达式列表<a id="支持的表达式列表"></a>

| 表达式                  | 函数类型             | BIGINT | VARCHAR | NULL | TIMESTAMP(3) | BOOLEAN |
|----------------------|------------------|--------|---------|------|--------------|---------|
| *                    | Scalar Functions | S      | NS      | S    | NA           | NA     |
| +                    | Scalar Functions | S      | NS      | S    | NA           | NA     |
| -                    | Scalar Functions | S      | NS      | S    | NA           | NA     |
| /                    | Scalar Functions | S      | NS      | S    | NA           | NA     |
| LOWER                | Scalar Functions | NA     | S       | NA   | NA           | NA     |
| SPLIT_INDEX          | Scalar Functions | S      | S       | NA   | NA           | NA     |
| DATE_FORMAT          | Scalar Functions | NA     | NA      | NA   | NA           | NA     |
| COUNT_CHAR           | Scalar Functions | NA     | S       | NA   | NA           | NA     |
| HOUR                 | Scalar Functions | S      | NA      | NS   | NA           | NA     |
| REGEX_EXTRACT        | Scalar Functions | NA     | S       | NS   | NA           | NA     |
| JSON_VALUE           | Scalar Functions | NA     | S       | S    | NA           | NA     |
| JSON_QUERY           | Scalar Functions | NA     | S       | S    | NA           | NA     |
| COALESCE             | Scalar Functions | S      | S       | S    | S            | S      |
| PROCTIME_MATERIALIZE | Scalar Functions | NA     | NA      | NA   | S            | NA     |
| CHAR_LENGTH          | Scalar Functions | NA     | S       | NA   | NA           | NA     |
| TO_TIMESTAMP_LTZ     | Scalar Functions | S      | NA      | S    | NA           | NA     |
| IS TRUE              | Scalar Functions | S      | NA      | S    | NA           | S      |
| IS NOT TRUE          | Scalar Functions | S      | NA      | S    | NA           | S      |
| IS FALSE             | Scalar Functions | S      | NA      | S    | NA           | S      |
| IS NOT FALSE         | Scalar Functions | S      | NA      | S    | NA           | S      |
| IS NULL              | Scalar Functions | S      | NA      | S    | NA           | S      |
| IS NOT NULL          | Scalar Functions | S      | NA      | S    | NA           | S      |

### 作业切换支持

SQL场景下，OmniStream支持通过Flink标准格式的Savepoint（SP），实现OmniStream作业与Flink原生作业之间的相互切换。当前支持作业切换的算子类型如[**表 4** 支持作业切换的算子类型](#支持作业切换的算子类型)所示。

**表 4** 支持作业切换的算子类型<a id="支持作业切换的算子类型"></a>

| 算子类型                 | 说明                           |
|----------------------|------------------------------|
| Join                 | 支持Join算子相互切换                 |
| Deduplicate          | 支持Deduplicate算子相互切换          |
| Rank                 | 支持Rank算子相互切换                 |
| WindowJoin           | 支持WindowJoin算子相互切换           |
| WindowAggregate      | 支持WindowAggregate算子相互切换      |
| GroupWindowAggregate | 支持GroupWindowAggregate算子相互切换 |
| GroupAggregate       | 支持GroupAggregate算子相互切换       |

### DataStream算子和UDF支持情况<a name="ZH-CN_TOPIC_0000002517961054"></a>

介绍在Flink 1.16.3引擎下，OmniStream Flink Native化特性对DataStream算子及用户自定义函数（UDF）的支持范围、限制条件与性能影响。

>![](public_sys-resources/icon-notice.gif) **须知：** 
>如果使用OmniStream Flink Native化特性不支持的DataStream算子和UDF，会导致执行计划回退为原生执行，对性能会有影响。

- OmniStream Flink Native化特性支持的DataStream算子包括Kafka Source、Kafka Sink、Map、Reduce、FlatMap和Filter。
- 从数据传输对象、Function类型、UDF依赖类及接口、Java类型翻译和Java语句翻译多个维度给出支持的UDF白名单，请参见[支持的UDF白名单](#section92601228172312)。

#### 支持的UDF白名单<a name="section92601228172312"></a>

UDF翻译工具用于将DataStream作业中的Java UDF翻译为C++实现（即UDF自动Native化）。该工具翻译的UDF需满足以下白名单要求，支持的数据传输对象包括Long、String和Tuple2<String, Long\>。

支持的依赖类及接口如[**表 5** 支持的依赖类及接口列表](#支持的依赖类及接口列表)所示，其余约束请参见[UDF翻译工具用户指南](https://gitcode.com/openeuler/docs/blob/stable-24.03_LTS_SP2/docs/zh/server/development/unt/unt_guide.md)。环境配置不同可能会导致支持的表达式略有变化，如有差异，可在[OmniStream Issues](https://atomgit.com/openeuler/OmniStream/issues)提交问题。

**表 5** 支持的依赖类及接口列表<a id="支持的依赖类及接口列表"></a>

|Java类|Java类接口|
|--|--|
|Arrays|static \<T> List\<T> asList(Array);|
|HashMap（存取的元素均需要实现hashCode和equals方法）|Object get(Object key);<br> Object put(Object key, Object value);<br> void putAll(HashMap m);<br> boolean containsKey(Object key);<br> int size();<br> boolean remove(Object key)（与Java接口不同，当前不支持使用变量承接返回值。）;<br> Set<Map.Entry<Object,Object>> entrySet();<br> Set\<Object> keySet();<br> HashMap clone();|
|Iterator|boolean hasNext();<br> Object next();|
|ArrayList|Object get(int index);<br> void clear();<br> void add(Object e);<br> Iterator iterator();<br> boolean contains(Object o);<br> int size();<br> boolean isEmpty()|
|LinkedList|Object getFirst();<br> Object getLast();<br> void addLast(Object e);<br> void addFirst(Object e);<br> |
|Map.Entry（Map.Entry中的元素需实现hashCode和equals方法）|Object getKey();<br> Object getValue();<br> void setValue(Object value);（与Java接口不同，当前不支持使用变量承接返回值。）|
|HashSet（存取的元素需要实现hashCode和equals方法）|boolean addAll(ArrayList list);<br> boolean add(Object e);<br> boolean remove(Object o);<br> boolean contains(Object o);<br> int size();<br> void clear();<br> Iterator iterator();<br> |
|StringBuilder|StringBuilder append(String str);<br> String toString();<br> |
|数组（当前只支持对象类型一维数组，不支持基本类型数组及多维数组。）|大小;<br> 取元素;<br> 存元素（只支持顺序存元素）;|
|Integer|String toString();<br> bool equals(Integer *obj);<br> overrideint intValue();<br> static Integer valueOf(String s);<br> static Integer valueOf(int i);|
|Boolean|static Boolean valueOf;<br> (boolean b)boolean booleanValue()|
|Long|int hashCode();<br> boolean equals(Long obj);<br> String toString();<br> Long clone();<br> long longValue();<br> static Long valueOf(String s);<br> static Long valueOf(long l);<br> |
|Object|int hashCode();<br> bool equals(Object *obj);<br> String toString();<br> Object clone();<br> |
|String|int hashCode();<br> boolean equals(String anObject);<br> String toString();<br> Object clone();<br> String replace(String target, String replacement);<br>  String[] split(String regex);（暂时只支持字符串的split，不支持正则表达式。）<br> String replaceAll(String regex, String replacement);<br> int lastIndexOf(String str);<br> int length();<br> String substring(int beginIndex);<br> String substring(int beginIndex, int endIndex);<br> boolean contains(String s);<br> boolean endsWith(String suffix);<br> boolean startsWith(String prefix);<br> |
|Gson|String toJson(HashMap<String,String> map);<br> Map fromJson(String json, Type typeOf);（只支持将String类型转为Map）|
|JsonObject|JsonObject getAsJsonObject(String memberName);（只支持String常量）|
|JsonParser|static JsonObject parseString(String json);|
|JsonPrimitive|boolean getAsBoolean();|
|JsonElement|JsonObject getAsJsonObject();<br> double getAsDouble();<br> float getAsFloat();<br> int getAsInt();<br> long getAsLong();<br> short getAsShort();<br> boolean getAsBoolean();<br> String getAsString();<br> boolean isJsonNull();<br> String toString();<br> String toString();<br> |
|JsonArray|Iterator\<JsonElement> iterator();<br> |

### （SQL场景）启用OmniStream<a name="ZH-CN_TOPIC_0000002549640821"></a>

以下步骤介绍如何启动Flink集群并启用OmniStream。在宿主机执行容器命令前，请确认当前账号有权访问Docker服务，可用`docker ps`检查。

1. 以root用户（或属于docker用户组的用户）登录物理机，进入flink\_jm\_8c32g容器，启动Flink集群。

    ```bash
    docker exec -it flink_jm_8c32g /bin/bash
    source /etc/profile
    cd /usr/local/flink-1.16.3/bin
    ./start-cluster.sh
    ```

    >![](public_sys-resources/icon-notice.gif) **须知：** 
    >每次退出并重新进入容器后，需要执行**source /etc/profile**命令重新注入环境变量，避免运行任务找不到依赖组件。

2. 查看Job Manager和Task Manager是否启动成功。
    1. 在flink\_jm\_8c32g容器中查看是否存在**StandaloneSessionClusterEntrypoint**进程。

        ```bash
        source /etc/profile
        jps
        ```

        存在**StandaloneSessionClusterEntrypoint**进程，表示Job Manager启动成功。

        ![jps回显含StandaloneSessionClusterEntrypoint进程，表示Job Manager启动成功](figures/zh-cn_image_0000002517961062.png)

    2. 分别进入flink\_tm1\_8c32g、flink\_tm2\_8c32g容器查看是否存在**TaskManagerRunner**进程。下述命令以flink\_tm1\_8c32g容器为例：

        ```bash
        docker exec -it flink_tm1_8c32g /bin/bash
        source /etc/profile
        jps
        ```

        存在**TaskManagerRunner**进程，表示Task Manager启动成功。

        ![在flink_tm1_8c32g容器执行jps命令的回显，可见TaskManagerRunner进程，表示Task Manager启动成功](figures/zh-cn_image_0000002517961060.png)

3. 在flink\_jm\_8c32g容器中启动Nexmark。

    ```bash
    docker exec -it flink_jm_8c32g /bin/bash
    source /etc/profile
    cd /usr/local/nexmark/bin
    ./setup_cluster.sh
    ```

4. 分别进入flink\_tm1\_8c32g、flink\_tm2\_8c32g容器查看Nexmark是否启动成功。下述命令以flink\_tm1\_8c32g容器为例：

    ```bash
    docker exec -it flink_tm1_8c32g /bin/bash
    source /etc/profile
    jps
    exit
    ```

    存在**CpuMetricSender**进程，表示Nexmark启动成功。

    ![在flink_tm1_8c32g容器执行jps命令的回显，可见CpuMetricSender进程，表示Nexmark启动成功](figures/zh-cn_image_0000002549640829.png)

5. <a id="run-nexmark-q0"></a>在flink\_jm\_8c32g容器执行Nexmark Q0用例。Nexmark是一组流处理基准查询，请先按[安装指南](./installation_guide.md)安装。

    ```bash
    docker exec -it flink_jm_8c32g /bin/bash
    source /etc/profile
    cd /usr/local/nexmark/bin
    sh run_query.sh q0
    exit
    ```

    观察执行结果输出，预期结果：用例运行完成且无报错。

    ![执行sh run_query.sh q0后的终端回显，Nexmark Q0用例运行完成且无报错信息](figures/zh-cn_image_0000002549640827.png)

6. 在Task Manager所在容器上查看Flink最新.out日志文件。

    ```bash
    docker exec -it flink_tm1_8c32g /bin/bash
    cd /usr/local/flink-1.16.3/log
    ls -lt *.out
    tail -n 100 "$(ls -t *.out | head -n 1)"
    ```

    `ls -lt *.out`按修改时间列出.out日志文件，`tail`命令查看最新.out日志文件的末尾100行。

    - 日志中提示`Shared Memory Metric Manager Loading Succeed!`，表示Native so库已经正常加载。
    - 日志中提示`welcome to native`，表示已经成功启用OmniStream。

    ![Flink .out日志回显，含Shared Memory Metric Manager Loading Succeed与welcome to native提示，表示OmniStream已启用](figures/zh-cn_image_0000002517961058.png)

#### 创建和恢复Checkpoint/Savepoint

在SQL场景下，按如下步骤创建和恢复Checkpoint（CP）或Savepoint（SP）。

1. 创建CP。在提交SQL作业前，通过sql-client配置CP的创建周期、存储目录和作业取消后的保留策略，然后提交SQL作业。Flink会按照配置的时间间隔自动创建CP。

    ```sql
    SET 'execution.checkpointing.interval' = '60000';
    SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
    SET 'execution.checkpointing.storage' = 'filesystem';
    SET 'state.checkpoints.dir' = 'file:///path/to/checkpoints';
    SET 'state.savepoints.dir' = 'file:///home/data/savepoint';
    ```

    配置项说明如下：

    - `execution.checkpointing.interval`：用于配置CP的创建周期。
    - `execution.checkpointing.mode`：用于配置CP的一致性模式，取值为`EXACTLY_ONCE`时表示精确一次。
    - `execution.checkpointing.storage`：用于配置CP的存储实现，取值为`filesystem`时表示将CP持久化到文件系统。
    - `state.checkpoints.dir`：用于配置CP的存储目录，将`file:///path/to/checkpoints`替换为实际的CP存储路径。
    - `state.savepoints.dir`：用于配置SP的默认存储目录。

    可以在Flink Web UI的作业详情页面查看已完成CP的存储路径。

2. 创建SP。在Flink的`bin`目录下查询作业ID，并为运行中的作业创建SP。

    ```bash
    ./flink list
    ./flink savepoint --type <native|canonical|compatible> <jobId> file:///path/to/savepoints
    ```

    `--type`用于指定SP的格式，支持`native`、`canonical`、`compatible`三种取值。`native`表示保存OmniStream原生格式的SP，`canonical`表示保存标准格式的SP，`compatible`表示保存兼容Flink标准格式的SP。将`<jobId>`和`file:///path/to/savepoints`分别替换为实际的作业ID和SP存储目录。命令执行成功后，记录返回的SP路径。

    注意：OmniStream保存的SP中仅`compatible`格式的SP支持在Flink中恢复，当前仅Join、Deduplicate、Rank、WindowJoin、WindowAggregate、GroupWindowAggregate、GroupAggregate算子支持通过Flink标准格式的SP实现作业切换。

3. 恢复CP或SP。重新提交SQL作业前，在sql-client中将待恢复CP或SP的路径配置为`execution.savepoint.path`，然后重新执行建表语句和作业提交语句。

    ```sql
    SET 'execution.savepoint.path' = 'file:///path/to/checkpoint-or-savepoint';
    ```

    将`file:///path/to/checkpoint-or-savepoint`替换为步骤1中已完成CP的路径或步骤2中返回的SP路径。

    注意：OmniStream恢复Flink保存的标准格式的SP时，需要在SQL作业中增加如下参数：

    ```sql
    SET 'omni.recovery.savepoint.format' = 'compatible';
    ```

    `omni.recovery.savepoint.format`用于指定待恢复SP的格式，取值为`compatible`时表示恢复Flink标准格式的SP。

### （DataStream场景）启用OmniStream<a name="ZH-CN_TOPIC_0000002518120974"></a>

在DataStream场景下，详细描述从启动Flink集群到启用OmniStream的操作步骤。

1. 如果是在多Task Manager场景下运行DataStream任务，需要在Job Manager和所有Task Manager的flink-conf.yaml文件中添加配置omni.batch: true（取值为`true`或`false`），以提升该场景下的shuffle效率。该配置修改后需重启Flink集群才能生效。
    1. 进入容器flink_jm_8c32g在flink-conf.yaml文件中添加配置omni.batch: true。

        ```bash
        docker exec -it flink_jm_8c32g /bin/bash
        ```

    2. 打开`/usr/local/flink/conf/flink-conf.yaml`文件。

         ```bash
        vi /usr/local/flink/conf/flink-conf.yaml
         ```

    3. 按`i`进入编辑模式，增加如下配置。

         ```yaml
        omni.batch: true
         ```

    4. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。
    5. 依次进入容器flink_tm1_8c32g和flink_tm2_8c32g，参照上述步骤2～4在flink-conf.yaml文件中添加配置omni.batch: true。

         ```bash
        docker exec -it flink_tm1_8c32g /bin/bash
        vi /usr/local/flink/conf/flink-conf.yaml
        exit
        docker exec -it flink_tm2_8c32g /bin/bash
        vi /usr/local/flink/conf/flink-conf.yaml
         ```

2. 进入flink\_jm\_8c32g容器，启动Flink集群。

    ```bash
    docker exec -it flink_jm_8c32g /bin/bash
    source /etc/profile
    cd /usr/local/flink-1.16.3/bin
    ./start-cluster.sh
    ```

    >![](public_sys-resources/icon-notice.gif) **须知：** 
    > 每次退出并重新进入容器后，需要执行**source /etc/profile**命令重新注入环境变量，避免运行任务找不到依赖组件。

3. 查看Job Manager和Task Manager是否启动成功。
    1. 在flink\_jm\_8c32g容器中查看是否存在**StandaloneSessionClusterEntrypoint**进程。

        ```bash
        source /etc/profile
        jps
        ```

        存在**StandaloneSessionClusterEntrypoint**进程，表示Job Manager启动成功。

        ![DataStream场景在flink_jm_8c32g容器执行jps的回显，可见StandaloneSessionClusterEntrypoint进程，Job Manager启动成功](figures/zh-cn_image_0000002549520817.png)

    2. 分别进入flink\_tm1\_8c32g、flink\_tm2\_8c32g容器查看是否存在**TaskManagerRunner**进程。下述命令以flink\_tm1\_8c32g容器为例。

        ```bash
        docker exec -it flink_tm1_8c32g /bin/bash
        source /etc/profile
        jps
        ```

        存在**TaskManagerRunner**进程，表示Task Manager启动成功。

        ![DataStream场景在flink_tm1_8c32g容器执行jps的回显，可见TaskManagerRunner进程，Task Manager启动成功](figures/zh-cn_image_0000002518120982.png)

4. 创建并配置Kafka消费者和生产者配置文件。
    1. 进入flink_tm1_8c32g容器。

        ```bash
        docker exec -it flink_tm1_8c32g /bin/bash
        ```

    2. 创建`/opt/conf`目录。 <a id="4.2"></a>

        ```bash
        mkdir /opt/conf
        cd /opt/conf
        ```

    3. 新增Kafka消费者配置文件kafka\_consumer.conf。

        ```properties
        fetch.queue.backoff.ms=20
        group.id=omni
        max.poll.records=10000
        ```

    4. 新增Kafka生产者配置文件kafka_producer.conf。<a id="4.4"></a>

        ```properties
        queue.buffering.max.messages=2000000
        queue.buffering.max.kbytes=20971520
        queue.buffering.max.ms=5
        linger.ms=5
        batch.num.messages=200000
        batch.size=3145728
        max.push.records=10000
        ```

    5. 进入flink_tm2_8c32g，执行步骤[2](#4.2)～[4](#4.4)。

        ```bash
        docker exec -it flink_tm2_8c32g /bin/bash
        ```

5. 在物理机上启动ZooKeeper和Kafka，详情请参见《[Kafka 部署指南](https://www.hikunpeng.com/document/detail/zh/kunpengbds/ecosystemEnable/Kafka/kunpengkafka_04_0011.html)》。

6. 使用Kafka创建Topic并生成数据。

    >![](public_sys-resources/icon-note.gif) **说明：** 
    >实际操作过程中，请将命令或脚本中所有物理机IP地址替换为实际的Kafka服务端的IP地址。

    1. 创建Source和Sink的Topic。

        ```bash
        cd /usr/local/kafka
        bin/kafka-topics.sh --create --bootstrap-server Kafka服务端的物理机IP地址:9092 --replication-factor 1 --partitions 1 --topic source_abcd
        bin/kafka-topics.sh --create --bootstrap-server Kafka服务端的物理机IP地址:9092 --replication-factor 1 --partitions 1 --topic result
        ```

    2. 将下面的内容保存为脚本文件producer.sh。

        ```bash
        #!/bin/bash
        
        # Kafka安装目录（请根据实际路径修改）
        KAFKA_HOME="/usr/local/kafka"
        TOPIC_NAME="source_abcd"  # Kafka Topic名称
        BROKER="Kafka服务端的物理机IP地址:9092"  # Kafka服务端的IP地址和端口，请替换为实际值
        MESSAGE_COUNT=10             # 发送消息条数
        
        # 检查Kafka console-producer.sh是否存在
        if [ ! -f "$KAFKA_HOME/bin/kafka-console-producer.sh" ]; then
            echo "错误: 未找到 kafka-console-producer.sh, 请检查 KAFKA_HOME 路径"
            exit 1
        fi
        
        # 生成随机字符串并发送到Kafka
        for ((i=1; i<=$MESSAGE_COUNT; i++)); do
            # 生成4个随机字母（大小写混合） + 空格 + 1
            RAND_STR=$(cat /dev/urandom | tr -dc 'A-Za-z' | fold -w 4 | head -n 1)
            MESSAGE="${RAND_STR} 1" # 格式: 4字母 + 空格 + 1
        
            # 调用Kafka Producer发送消息
            echo "$MESSAGE" | "$KAFKA_HOME/bin/kafka-console-producer.sh" \
                --bootstrap-server "$BROKER" \
                --topic "$TOPIC_NAME"
            echo "已发送: $MESSAGE"
        done
        ```

    3. 为脚本文件添加可执行权限，然后执行脚本文件，生成测试数据并写入Source Topic。

        ```bash
        chmod +x producer.sh
        ./producer.sh
        ```

7. 构建作业JAR包。
    1. 进入物理机`/opt`路径，创建`/opt/job/src/main/java/com/huawei/boostkit`路径。

        ```bash
        mkdir -p /opt/job/src/main/java/com/huawei/boostkit
        cd /opt/job/
        ```

    2. 创建Flink作业Java文件。
        1. 打开`/opt/job/src/main/java/com/huawei/boostkit/FlinkWordCount.java`。

            ```bash
            vi /opt/job/src/main/java/com/huawei/boostkit/FlinkWordCount.java
            ```

        2. 按`i`进入编辑模式，添加如下内容。

            ```java
            package com.huawei.boostkit;
            
            import org.apache.flink.api.common.eventtime.WatermarkStrategy;
            import org.apache.flink.api.common.serialization.SimpleStringSchema;
            import org.apache.flink.connector.base.DeliveryGuarantee;
            import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
            import org.apache.flink.connector.kafka.sink.KafkaSink;
            import org.apache.flink.connector.kafka.source.KafkaSource;
            import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
            import org.apache.flink.streaming.api.datastream.DataStream;
            import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
            import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
            import org.apache.kafka.clients.consumer.ConsumerConfig;
            import org.apache.kafka.clients.producer.ProducerConfig;
            import org.apache.kafka.common.serialization.ByteArrayDeserializer;
            
            import java.util.Properties;
            
            public class FlinkWordCount {
                public static void main(String[] args) throws Exception {
                    String broker = "ip:port";
                    String sourceTopic = "source_abcd";
                    String targetTopic = "result";
                    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
                    env.setParallelism(1);
                    Properties properties = new Properties();
                    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker);
                    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
                    properties.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                        ByteArrayDeserializer.class.getCanonicalName());
                    properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                        ByteArrayDeserializer.class.getCanonicalName());
                    KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                        .setBootstrapServers(broker)
                        .setTopics(sourceTopic)
                        .setGroupId("your-group-id")
                        .setStartingOffsets(OffsetsInitializer.earliest())
                        .setValueOnlyDeserializer(new SimpleStringSchema())
                        .setProperties(properties)
                        .build();
                    
                    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker);
                    properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                        "org.apache.kafka.common.serialization.ByteArraySerializer");
                    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                        "org.apache.kafka.common.serialization.ByteArraySerializer");
                    properties.put(ProducerConfig.ACKS_CONFIG, "0");
                    properties.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
                    properties.put(ProducerConfig.CLIENT_ID_CONFIG, "DataGenerator");
                    KafkaSink<String> sink = KafkaSink.<String>builder()
                        .setBootstrapServers(broker)
                        .setRecordSerializer(
                            KafkaRecordSerializationSchema.builder()
                                .setTopic(targetTopic)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build())
                        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                        .setKafkaProducerConfig(properties)
                        .build();
                    DataStream<String> source;
                    source = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source").disableChaining();
                    SingleOutputStreamOperator<String> result = source.map(line ->
                        line
                    );
                    result.sinkTo(sink);
                    result.disableChaining();
                    env.execute("Wordcount");
                }
            }
            ```

        3. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。

    3. 创建pom.xml文件。
        1. 打开`/opt/job/pom.xml`。

            ```bash
            vi /opt/job/pom.xml
            ```

        2. 按`i`进入编辑模式，添加如下内容。

            ```xml
            <?xml version="1.0" encoding="UTF-8"?>
            <project xmlns="http://maven.apache.org/POM/4.0.0"
                     xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
                     xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
                <modelVersion>4.0.0</modelVersion>
            
                <groupId>com.huawei.boostkit</groupId>
                <artifactId>ziliao</artifactId>
                <version>1.0-SNAPSHOT</version>
                <packaging>jar</packaging>
            
                <properties>
                   <flink.version>1.16.3</flink.version>
                   <maven.compiler.source>1.8</maven.compiler.source>
                   <maven.compiler.target>1.8</maven.compiler.target>
                </properties>
            
                <dependencies>
                   <!-- Flink dependencies -->
                   <dependency>
                      <groupId>org.apache.flink</groupId>
                      <artifactId>flink-java</artifactId>
                      <version>${flink.version}</version>
                      <exclusions>
                         <exclusion>
                            <groupId>org.lz4</groupId>
                            <artifactId>lz4</artifactId>
                         </exclusion>
                      </exclusions>
                   </dependency>
                   <dependency>
                      <groupId>org.apache.flink</groupId>
                      <artifactId>flink-streaming-java</artifactId>
                      <version>${flink.version}</version>
                      <exclusions>
                         <exclusion>
                            <groupId>org.lz4</groupId>
                            <artifactId>lz4</artifactId>
                         </exclusion>
                      </exclusions>
                   </dependency>
                   <dependency>
                      <groupId>org.apache.flink</groupId>
                      <artifactId>flink-clients</artifactId>
                      <version>${flink.version}</version>
                      <exclusions>
                         <exclusion>
                            <groupId>org.lz4</groupId>
                            <artifactId>lz4</artifactId>
                         </exclusion>
                      </exclusions>
                   </dependency>
                   <dependency>
                      <groupId>org.apache.flink</groupId>
                      <artifactId>flink-connector-kafka</artifactId>
                      <version>${flink.version}</version>
                      <exclusions>
                         <exclusion>
                            <groupId>org.lz4</groupId>
                            <artifactId>lz4</artifactId>
                         </exclusion>
                      </exclusions>
                   </dependency>
                   <dependency>
                      <groupId>org.apache.kafka</groupId>
                      <artifactId>kafka-clients</artifactId>
                      <version>2.5.0</version>
                      <exclusions>
                         <exclusion>
                            <groupId>org.lz4</groupId>
                            <artifactId>lz4</artifactId>
                         </exclusion>
                      </exclusions>
                   </dependency>
                   <dependency>
                      <groupId>org.apache.flink</groupId>
                      <artifactId>flink-statebackend-rocksdb</artifactId>
                      <version>1.16.3</version>
                   </dependency>
                </dependencies>
            
                <build>
                   <plugins>
                      <plugin>
                         <groupId>org.apache.maven.plugins</groupId>
                         <artifactId>maven-assembly-plugin</artifactId>
                         <version>3.3.0</version>
                         <configuration>
                            <descriptorRefs>
                               <descriptorRef>jar-with-dependencies</descriptorRef>
                            </descriptorRefs>
                         </configuration>
                         <executions>
                            <execution>
                               <id>make-assembly</id>
                               <phase>package</phase>
                               <goals>
                                  <goal>single</goal>
                               </goals>
                            </execution>
                         </executions>
                      </plugin>
                   </plugins>
                </build>
            
            </project>
            ```

        3. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。

    4. 执行**mvn clean package**打包命令后，将会在target目录下生成ziliao-1.0-SNAPSHOT-jar-with-dependencies.jar。再将该JAR包上传到flink\_jm\_8c32g容器的`/usr/local/flink`目录。

        ```bash
        mvn clean package
        docker cp /opt/job/target/ziliao-1.0-SNAPSHOT-jar-with-dependencies.jar flink_jm_8c32g:/usr/local/flink
        ```

8. 在flink\_jm\_8c32g容器导出环境变量。

    ```bash
    # 头文件搜索路径：JDK头文件、UDF翻译工具基础库头文件、KSL头文件
    export CPLUS_INCLUDE_PATH=${JAVA_HOME}/include/:${JAVA_HOME}/include/linux:/opt/udf-trans-opt/libbasictypes/include:/opt/udf-trans-opt/libbasictypes/OmniStream/include:/opt/udf-trans-opt/libbasictypes/include/libboundscheck:/opt/udf-trans-opt/libbasictypes/OmniStream/core/include:/usr/local/ksl/include:$CPLUS_INCLUDE_PATH
    export C_INCLUDE_PATH=${JAVA_HOME}/include/:${JAVA_HOME}/include/linux:/opt/udf-trans-opt/libbasictypes/include:/opt/udf-trans-opt/libbasictypes/OmniStream/include:/opt/udf-trans-opt/libbasictypes/include/libboundscheck:/opt/udf-trans-opt/libbasictypes/OmniStream/core/include:/usr/local/ksl/include:$C_INCLUDE_PATH
    # 库搜索路径：JDK库、UDF翻译工具基础库、KSL库
    export LIBRARY_PATH=${JAVA_HOME}/jre/lib/aarch64:${JAVA_HOME}/jre/lib/aarch64/server:/opt/udf-trans-opt/libbasictypes/lib:/usr/local/ksl/lib:$LIBRARY_PATH
    export LD_LIBRARY_PATH=${JAVA_HOME}/jre/lib/aarch64:${JAVA_HOME}/jre/lib/aarch64/server:/opt/udf-trans-opt/libbasictypes/lib:/usr/local/ksl/lib:$LD_LIBRARY_PATH
    ```

9. 修改UDF配置文件。
    1. 设置运行用例包名udf\_package和主类名main\_class。

        ```bash
        vim /opt/udf-trans-opt/udf-translator/conf/udf_tune.properties
        ```

    2. 按`i`进入编辑模式，修改udf\_package和main\_class，修改为以下内容。

        ```properties
        udf_package=com.huawei.boostkit
        main_class=com.huawei.boostkit.FlinkWordCount
        ```

    3. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。

10. 翻译测试用例JAR包。

    ```bash
    sh /opt/udf-trans-opt/udf-translator/bin/udf_translate.sh /usr/local/flink/ziliao-1.0-SNAPSHOT-jar-with-dependencies.jar flink
    ```

11. 在flink\_jm\_8c32g容器提交作业。

    ```bash
    cd /usr/local/flink
    bin/flink run -c com.huawei.boostkit.FlinkWordCount ziliao-1.0-SNAPSHOT-jar-with-dependencies.jar
    ```

12. 查看Sink Topic的数据。
  
    消费Kafka数据查看作业是否正常运行。

    ```bash
    cd /usr/local/kafka
    bin/kafka-console-consumer.sh --bootstrap-server Kafka服务端的物理机IP地址:9092 --topic result --from-beginning
    ```

    ![kafka-console-consumer消费result Topic的回显，输出producer脚本发送的消息，表示作业正常运行](figures/zh-cn_image_0000002549520819.png)

13. 在flink\_jm\_8c32g容器上查看最新的Flink客户端日志。先按修改时间列出日志，再查看最新文件的末尾。

    ```bash
    cd /usr/local/flink-1.16.3/log
    ls -lt flink-*-client-*.log
    ```

    执行`tail -n 100 <日志文件名>`查看日志，将`<日志文件名>`替换为列表中的最新文件名。确认无报错信息，表示已经成功启用OmniStream。

    ![flink-root-client-xxx.log客户端日志回显，无报错信息，表示OmniStream已成功启用](figures/zh-cn_image_0000002518120980.png)

#### 创建和恢复Checkpoint/Savepoint

在DataStream场景下，按如下步骤创建和恢复CP或SP。

1. 创建CP。在Job Manager和所有Task Manager所在容器的`/usr/local/flink/conf/flink-conf.yaml`文件中增加如下配置。

    ```yaml
    execution.checkpointing.interval: 10s
    execution.checkpointing.mode: EXACTLY_ONCE
    execution.checkpointing.storage: filesystem
    state.checkpoints.dir: file:///path/to/checkpoints
    state.savepoints.dir: file:///home/data/savepoint
    execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
    ```

    配置项说明如下：

    - `execution.checkpointing.interval`：用于配置CP的创建周期。
    - `execution.checkpointing.mode`：用于配置CP的一致性模式，取值为`EXACTLY_ONCE`时表示精确一次。
    - `execution.checkpointing.storage`：用于配置CP的存储实现，取值为`filesystem`时表示将CP持久化到文件系统。
    - `state.checkpoints.dir`：用于配置CP的存储目录，将`file:///path/to/checkpoints`替换为实际的CP存储路径。
    - `state.savepoints.dir`：用于配置SP的默认存储目录。
    - `execution.checkpointing.externalized-checkpoint-retention`：用于配置作业取消后保留外部化CP。

2. 重启Flink集群并重新提交作业。Flink会按照配置的时间间隔自动创建CP，可以在Flink Web UI的作业详情页面查看已完成CP的存储路径。

3. 创建SP。在flink\_jm\_8c32g容器的Flink `bin`目录下查询作业ID，并为运行中的作业创建SP。

    ```bash
    ./flink list
    ./flink savepoint --type <native|canonical> <jobId>
    ```

    `--type`用于指定SP的格式，支持`native`和`canonical`两种取值。`native`表示保存OmniStream原生格式的SP，`canonical`表示保存Flink标准格式的SP。将`<jobId>`替换为实际的作业ID。SP将保存到`state.savepoints.dir`配置的目录中，命令执行成功后，记录返回的SP路径。

4. 恢复CP或SP。使用`-s`参数指定待恢复CP或SP的路径，重新提交作业。

    ```bash
    bin/flink run -s file:///path/to/checkpoint-or-savepoint -c com.huawei.boostkit.FlinkWordCount ziliao-1.0-SNAPSHOT-jar-with-dependencies.jar
    ```

    将`file:///path/to/checkpoint-or-savepoint`替换为步骤1中已完成CP的路径或步骤3中返回的SP路径。

## 维护特性<a name="ZH-CN_TOPIC_0000002517961044"></a>

升级或卸载OmniStream时请满足操作规范。

#### 升级软件<a name="section1255684918527"></a>

>![](public_sys-resources/icon-notice.gif) **须知：** 
>当前暂不支持通过工具进行升级，因此如需要升级，请下载安装包重新安装。

请通过[鲲鹏社区](https://www.hikunpeng.com/zh/developer/download?title=%E5%A4%A7%E6%95%B0%E6%8D%AE&subTitle=OmniRuntime)下载要升级的OmniStream Flink Native化软件安装包。

#### 卸载软件<a name="section1939611410533"></a>

>![](public_sys-resources/icon-notice.gif) **须知：** 
>
>- 当前步骤仅供需要卸载OmniStream时参考，不属于部署OmniStream的必要操作步骤。
>- 卸载OmniStream之前，请确保Flink引擎没有处于任务执行的状态。

下述卸载过程以安装目录为`/opt/Dependency_library`和`/usr/local/OmniStream`为例进行说明。

1. 删除`/opt/Dependency_library`和`/usr/local/OmniStream`部署软件时加入的依赖软件包。
2. 修改`$FLINK_HOME/bin`目录下的config.sh文件，恢复Flink默认配置。

    具体操作为，将[安装指南-安装OmniStream-步骤3](installation_guide.md)中的修改还原至未修改前的状态。

3. 修改`$FLINK_HOME/conf`目录下的flink-conf.yaml文件，恢复Flink默认配置。

    具体操作为，将[安装指南-安装OmniStream-步骤4](installation_guide.md)中的修改还原至未修改前的状态。

| 文档版本 | 发布日期 | 修改说明 |
| --- | --- | --- |
| 01 | 2026-09-30 | 第一次正式发布。 |
