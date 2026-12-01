# 特性指南

## 1. 特性概述

本特性基于 Java Agent 技术实现业务方法的动态替换与加速。

应用启动时加载 Java Agent。Agent 会读取 JVM 参数中配置的目标类和目标方法，定位业务代码中符合替换规则的方法调用，并将其替换为项目提供的加速实现。

以 `String.replaceAll` 为例，原业务代码如下：

```java
String result = input.replaceAll(regex, replacement);
```

当目标类和目标方法命中配置规则后，Agent 会在目标业务方法中将此类调用替换为 `ReplaceHelper.replaceAllFast` 方法。`ReplaceHelper` 负责匹配加速规则，并通过 JNI 调用 Native 动态库，使用基于 SVE 的向量化实现完成字符串处理，从而提升执行效率。

整个替换过程在应用启动阶段自动完成，无需手工修改业务代码。

## 2. 特性使能

部署 `flink-tnel-0.1-SNAPSHOT-linux-aarch64.jar` 到支持 SVE 和 CRC 的 Linux AArch64 机器。
Agent 启用后，将内嵌的 `libregex.so` 提取到 JVM 临时目录并加载。临时目录需要可写且允许加载共享库，
可用 `-Dagent.native.tmpdir=/path/to/exec-enabled-dir` 指定已有目录。

### 2.1 加载 Java Agent

通过 `-javaagent` 参数指定 Java Agent JAR：

```bash
-javaagent:/opt/flink-tnel-0.1-SNAPSHOT-linux-aarch64.jar
```

### 2.2 配置目标类和目标方法

通过 JVM 系统属性指定需要进行字节码增强的目标类和目标方法（参考配置文档 [配置手册](AGENT_CONFIG.md) ）：

```bash
-Dagent.targets=com.example.classA
-Dagent.replaceMethods=methodA
```

示例中的类名和方法名仅用于说明。实际使用时，请根据业务代码填写正确的完整类名和方法名。

### 2.3 完整启动示例

将 Agent 路径和替换规则加入应用的 JVM 启动参数。

```bash
  -javaagent:/opt/flink-tnel-0.1-SNAPSHOT-linux-aarch64.jar
  -Dagent.targets=com.example.classA
  -Dagent.replaceMethods=methodA
  -jar application.jar
```

## 3. 核心类说明

### 3.1 `MethodReplacerAgent`

Java Agent 的入口类，负责读取配置、加载 Native 动态库，并使用 Byte Buddy 替换目标方法内的指定调用。以 `replaceAll` 为例，Agent 会将目标方法中的 `String.replaceAll` 调用替换为 `ReplaceHelper.replaceAllFast`。

### 3.2 `Helper` 加速类

`Helper` 类用于承接替换后的 Java 方法调用，并通过 Native 实现完成加速。以 `ReplaceHelper` 为例，其 `replaceAllFast` 方法会通过 JNI 调用 `libregex.so` 中的 Native 方法。

`LowerCaseHelper` 对接 `nativeToLower(byte[], byte, int[])`，按 String 的 coder 处理 Latin1 或 UTF-16 存储。Native 路径处理 Latin1
字符范围，JDK 8、长度不超过 1024 的字符串、超出 Latin1 范围的 Unicode 字符，以及土耳其语、阿塞拜疆语和立陶宛语环境使用 Java
`toLowerCase()`，保留上下文相关转换和字符展开的语义。

`IsBlankHelper.isBlankFast(CharSequence)` 对接 Native 的 `nativeIsBlank(byte[], byte)` 和 `nativeIsBlankChars(char[])`
，支持 JDK 9+ 和 JDK 8 的字符串存储形式。`null`、空字符串返回 `true`，其他 `CharSequence` 输入使用 `Character.isWhitespace`
判断。JDK 8 中包含 U+180E 的字符串使用 Java 判断，以保留该版本的 Unicode 空白字符语义。通过 `agent.blankMethods` 指定需要替换
`StringUtils.isBlank` 调用的业务方法。

## 4. 编译构建

在 `depth_boost` 根目录执行编译、JNI 导出符号与依赖及 Agent manifest 检查和出包：

```bash
bash build.sh
```

构建成功后，发行 JAR 位于以下路径。

```text
dist/flink-tnel-0.1-SNAPSHOT-linux-aarch64.jar
```

仅构建 Java 中间产物可执行 `mvn -f java/pom.xml -DskipTests clean package`，
再通过 `java.library.path` 加载同版本独立构建的 `libregex.so`。
环境要求和完整流程参考上层 [构建指南](../README.md)。
