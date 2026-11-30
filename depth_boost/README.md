# depth_boost 热点函数优化构建指南

本目录包含 Java Agent 和 C++ JNI 实现，支持 replaceAll、toLowerCase、isBlank 和 CRC32。
Java Agent 的第三方依赖为 Byte Buddy 和 SLF4J，Maven 构建会将这些依赖打入 Agent JAR。

完整出包在支持 SVE 和 CRC 指令的 Linux AArch64 机器上执行。需要完整 JDK 8 或 JDK 17、
Maven、CMake 3.16+、支持 C++17 和 SVE 的 GCC、binutils、PCRE2-16 开发库，以及
tar、sha256sum 和 flock。运行时 JDK 17 支持 lower 的 native 路径，JDK 8 的 lower 使用 Java 回退。

openEuler 可以安装以下系统构建依赖，JDK 和 Maven 也可以使用环境中已有的安装目录。

```bash
yum install -y gcc-c++ cmake binutils pcre2-devel maven coreutils util-linux tar gzip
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

```bash
JOBS=4 bash build.sh -s /path/to/settings.xml
bash build.sh -o
```

构建顺序为 Maven 编译 Java、生成 JNI 头文件、CMake 编译动态库、检查 JNI 导出符号与
动态库运行依赖、检查 Agent JAR 的 Premain-Class，最后生成归档。
检查失败时返回非零退出码。函数运行正确性和实际 JNI 调用需要通过独立用例验证。

产物位置如下。

```text
java/target/flink-tnel-0.1-SNAPSHOT.jar
java/target/headers/                         Java 自动生成的 JNI 头文件
build/native/libregex.so
build/native-exports.txt                     动态库导出符号
build/native-dependencies.txt                动态库依赖检查结果
dist/depth-boost-0.1-SNAPSHOT-linux-aarch64.tar.gz
dist/depth-boost-0.1-SNAPSHOT-linux-aarch64.tar.gz.sha256
```

归档包含 Agent JAR、libregex.so、README.md、AGENT_CONFIG.md、BUILD_INFO.txt 和 SHA256SUMS。
BUILD_INFO.txt 记录构建环境及 JNI 导出符号、动态库依赖和 Agent manifest 的检查结果。
libregex.so 动态依赖 PCRE2-16、C++ 标准库等，
部署机器需要能够解析 build/native-dependencies.txt 中记录的依赖库。

```bash
cd dist
sha256sum -c depth-boost-0.1-SNAPSHOT-linux-aarch64.tar.gz.sha256
tar -xzf depth-boost-0.1-SNAPSHOT-linux-aarch64.tar.gz
cd depth-boost-0.1-SNAPSHOT-linux-aarch64
sha256sum -c SHA256SUMS
```

将解包后的 JAR 和 SO 放到目标部署目录，例如 /opt/flink-function，
为目标 JVM 配置以下参数。java.library.path 指向 SO 所在目录。

```bash
-javaagent:/opt/flink-function/flink-tnel-0.1-SNAPSHOT.jar
-Djava.library.path=/opt/flink-function
-Dagent.targets=com.example.CleanJob
-Dagent.lowerMethods=map
-Dagent.blankMethods=map
-Dagent.replaceMethods=map
```

lower 在长度大于 1024 且 JDK 支持 compact String 布局时考虑 native 路径。
土耳其语、阿塞拜疆语、立陶宛语，以及 UTF-16 中超出 Latin1 范围的字符使用 JDK 转换。
其他配置参考源码中的 java/AGENT_CONFIG.md，发行包内对应文件为 AGENT_CONFIG.md。

仅编译 Java 可以在完整 JDK 环境执行以下命令。

```bash
mvn -f java/pom.xml -DskipTests clean package
```

C++ 编译使用上述 Java 构建生成的头文件。需要单独排查 native 构建时可以执行以下命令。

```bash
cmake -S cpp -B build/native -DCMAKE_BUILD_TYPE=Release
cmake --build build/native --parallel 4
```
