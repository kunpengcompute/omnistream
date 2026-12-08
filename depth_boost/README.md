# depth_boost 构建、部署与配置

唯一的发行产物是 `dist/boostkit-omnistream-depth-boost.jar`。同一个 JAR 包含两个独立启用的模块。

| 模块 | 用途 | 启用方式 |
| --- | --- | --- |
| Java Agent | 替换指定业务方法中的 `String.toLowerCase()` 和 `StringUtils.isBlank(CharSequence)` 调用 | 用户配置 `-javaagent`、目标类和目标方法 |
| Flink 序列化与反序列化 | 通过同名类覆盖 Flink 的 `StringValue` 和相关读写视图，为字符串读写提供 SVE 快路径 | 复制 JAR 到 `$FLINK_HOME/lib` 并重启 Flink，无需额外配置 |

## 构建

在支持 SVE 的 Linux AArch64 上构建。需要完整 JDK 8 或 17、Maven、CMake 3.16+、支持 C++17 和 SVE 的 GCC，以及 `nm`、`ldd` 和 `flock`。部署环境需提供兼容的 glibc 和 C++ 运行库。

在仓库根目录执行以下命令。

```bash
bash depth_boost/build.sh
```

默认使用 Flink 1.16.3 的 API 编译，Flink 本身由部署环境提供。部署到其他版本前，需要确认被覆盖的 Flink 类与目标发行包兼容，再用 `-Dflink.version=<版本>` 指定编译版本。脚本使用 `JAVA_HOME` 定位 JDK，`MVN` 可指定 Maven，`JOBS` 控制本地编译并发数。脚本参数会传给 Maven，可传入 `-s /path/to/settings.xml` 或 `-o`。

脚本先编译 Java 并生成 JNI 头文件，再构建 `libregex.so` 和 `libflink_stringvalue_sve.so`。通过 JNI 符号、动态依赖和 Agent 入口检查后，两份动态库一起写入发行 JAR。`java/target/` 和 `build/` 中的文件用于构建和排查，只部署 `dist/` 中的发行 JAR。

## 部署 Flink 序列化与反序列化加速

将发行 JAR 复制到每个运行 Flink 进程的节点上的 `$FLINK_HOME/lib/`，然后重启这些 Flink 进程。

```bash
cp depth_boost/dist/boostkit-omnistream-depth-boost.jar "$FLINK_HOME/lib/"
```

标准 Flink 1.16.3 启动脚本会将 `lib/` 中的普通 JAR 放在 `flink-dist*.jar` 前面，Flink 因而会优先加载本 JAR 提供的同名类。自定义启动脚本也需要保持这个 classpath 顺序。该模块无需 `-javaagent` 或配置项。 [Flink 1.16.3 启动脚本](https://github.com/apache/flink/blob/release-1.16.3/flink-dist/src/main/flink-bin/bin/config.sh#L19-L43)

`StringValueHelper` 会按需从同一 JAR 加载 SVE 编码库。满足长度、读写视图和 CPU 条件时使用快路径，其他情况沿用 Java 读写路径。排查问题时，可用 `-Dflink.stringvalue.sve.enabled=false` 临时关闭 SVE 快路径。

## 可选配置 Java Agent

需要函数替换时，在 `$FLINK_HOME/conf/flink-conf.yaml` 中为目标 JVM 指定同一个 JAR。以下示例假定 Flink 安装在 `/opt/flink`，会替换 `CleanJob.buildIndex` 方法体中的无参 `String.toLowerCase()` 调用，以及 `CleanJob.validatePayload` 方法体中的 `org.apache.commons.lang3.StringUtils.isBlank(CharSequence)` 调用。按实际安装路径、类名和方法名调整后重启相关进程。

```yaml
env.java.opts: "-javaagent:/opt/flink/lib/boostkit-omnistream-depth-boost.jar -Dagent.targets=com.demo.pipeline.CleanJob -Dagent.lowerMethods=buildIndex -Dagent.blankMethods=validatePayload"
```

| JVM 属性 | 说明 |
| --- | --- |
| `agent.targets` | 目标业务类的全限定名，多个类用英文逗号分隔 |
| `agent.lowerMethods` | 包含待替换的 `String.toLowerCase()` 调用的业务方法名，多个方法用英文逗号分隔 |
| `agent.blankMethods` | 包含待替换的 `StringUtils.isBlank(CharSequence)` 调用的业务方法名，多个方法用英文逗号分隔 |
| `agent.native.tmpdir` | 可选，指定用于提取 Agent 动态库的现有目录，必须可写且允许加载共享库 |

`targets`、`lowerMethods` 和 `blankMethods` 也可放到 `-javaagent:<JAR路径>=targets=...;lowerMethods=...;blankMethods=...` 的参数段中，参数用分号分隔，非空 Agent 参数优先于对应的 JVM 属性。配置目标类和需要加速的函数对应的目标方法；`lowerMethods` 和 `blankMethods` 可按需单独配置，也可同时配置。

`toLowerCase` 的 native 路径适用于长度大于 1024 且可使用 compact String 布局的字符串。JDK 8、特殊语言环境及需要 JDK 原生转换语义的字符走 Java 回退路径。

`isBlank` 用于判断输入是否为 `null`、空字符串或仅包含空白字符。Agent 将目标业务方法中的 `StringUtils.isBlank(CharSequence)` 调用替换为 `com.huawei.boostkit.omnistream.IsBlankHelper.isBlankFast(CharSequence)`。String 输入按 Latin1 或 UTF-16 存储形式通过 JNI 调用 SVE 实现，支持 JDK 8 的 `char[]` 和 JDK 9+ 的 `byte[]` 布局；其他 `CharSequence` 输入使用 `Character.isWhitespace` 逐字符判断。
