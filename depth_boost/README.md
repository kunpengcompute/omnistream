# depth_boost 热点函数优化构建指南

本目录包含 Java Agent 和 C++ JNI 实现，支持 replaceAll、toLowerCase、isBlank 和 CRC32。
Java Agent 的第三方依赖为 Byte Buddy 和 SLF4J，Maven 构建会将这些依赖打入 Agent JAR。

完整出包在支持 SVE 和 CRC 指令的 Linux AArch64 机器上执行。需要完整 JDK 8 或 JDK 17、
Maven、CMake 3.16+、支持 C++17 和 SVE 的 GCC、binutils、flock，以及 PCRE2-16 头文件和
支持位置无关代码（PIC）的 `libpcre2-16.a`。运行时 JDK 17 支持 lower 的 native 路径，
JDK 8 的 lower 使用 Java 回退。

openEuler 可以安装以下系统构建依赖，JDK 和 Maven 也可以使用环境中已有的安装目录。

```bash
yum install -y gcc-c++ cmake binutils pcre2-devel maven coreutils util-linux
```

在工程根目录执行以下命令。

```bash
cd /opt/buildtools/FlinkNative/OmniStream_depth_boost
export JAVA_HOME=/opt/buildtools/jdk/bisheng-jdk-17.0.18
bash build.sh
```

脚本以自身所在目录定位源码，也支持从其他工作目录调用。
JOBS 控制 C++ 构建并行数，MVN 可以指定 Maven 可执行文件。
脚本参数会传给 Maven，可以使用自定义 settings.xml 或离线构建。
PCRE2 许可证默认从系统软件包查找，自行安装 PCRE2 时可以通过 `PCRE2_LICENSE_FILE` 指定对应的许可证文件。

```bash
JOBS=4 bash build.sh -s /path/to/settings.xml
bash build.sh -o
```

构建顺序为 Maven 编译 Java、生成 JNI 头文件、CMake 编译动态库、检查 JNI 导出符号与
动态库运行依赖、检查 Agent JAR 的 Premain-Class，最后将动态库和文档写入发行 JAR。
检查失败时返回非零退出码。函数运行正确性和实际 JNI 调用需要通过独立用例验证。

产物位置如下。

```text
java/target/flink-tnel-0.1-SNAPSHOT.jar
java/target/headers/                         Java 自动生成的 JNI 头文件
build/native/libregex.so
build/native-exports.txt                     动态库导出符号
build/native-dependencies.txt                动态库依赖检查结果
dist/flink-tnel-0.1-SNAPSHOT-linux-aarch64.jar
```

发行 JAR 的 `META-INF/depth-boost/` 包含 Linux AArch64 动态库、构建信息、配置说明和 PCRE2 许可证。
PCRE2-16 已静态链接，部署机器仍需具备兼容的 glibc、C++ 运行库和 SVE、CRC 指令支持。
构建时实际使用的动态依赖记录在 `build/native-dependencies.txt`。

将发行 JAR 放到目标部署目录，例如 `/opt/flink-function`，并为目标 JVM 配置以下参数。
启用 Agent 后，JVM 启动时会从 JAR 提取动态库到临时目录并加载。

```bash
-javaagent:/opt/flink-function/flink-tnel-0.1-SNAPSHOT-linux-aarch64.jar
-Dagent.targets=com.example.CleanJob
-Dagent.lowerMethods=map
-Dagent.blankMethods=map
-Dagent.replaceMethods=map
```

临时目录需要允许应用写入和加载共享库。JVM 默认临时目录位于 `noexec` 挂载点时，
可通过 `-Dagent.native.tmpdir=/path/to/exec-enabled-dir` 指向已有的目录。

lower 在长度大于 1024 且 JDK 支持 compact String 布局时考虑 native 路径。
土耳其语、阿塞拜疆语、立陶宛语，以及 UTF-16 中超出 Latin1 范围的字符使用 JDK 转换。
其他配置参考源码中的 `java/AGENT_CONFIG.md`，发行 JAR 内对应位置为 `META-INF/depth-boost/AGENT_CONFIG.md`。

仅构建 Java 中间产物时可执行以下命令。该中间产物通过 `java.library.path` 加载独立的 `libregex.so`。

```bash
mvn -f java/pom.xml -DskipTests clean package
```

C++ 编译使用上述 Java 构建生成的头文件。需要单独排查 native 构建时可以执行以下命令。

```bash
cmake -S cpp -B build/native -DCMAKE_BUILD_TYPE=Release
cmake --build build/native --parallel 4
```
