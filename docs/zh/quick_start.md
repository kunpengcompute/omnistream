# 快速入门

本文以ARM架构的openEuler 22.03 LTS SP4操作系统为例，介绍OmniStream的安装和基本使用方法。

## OmniStream介绍

OmniStream是鲲鹏BoostKit大数据 [OmniRuntime](../../README.md#ZH-CN_TOPIC_0000002517961778) 中面向 Flink 的加速特性。Native 化指由 C/C++ 实现并执行Flink SQL和DataStream中受支持的算子。Java适配层转换执行计划，C++核心运行算子链，可用于含聚合或关联的流式分析作业。支持范围取决于算子、数据类型和状态后端，实际收益以作业对比测试为准。本文演示单容器安装和验证，详见[架构图](../../README.md#architecture-of-omnistream-flink-sql-native)及[约束与限制](../../README.md#约束与限制)。

## 快速安装OmniStream

### 安装前准备

本文使用鲲鹏服务器、openEuler 22.03 LTS SP4容器镜像、毕昇 JDK（Java Development Kit，Java 开发工具包）17.0.18-b13，以及Flink 1.16.3 的 Scala 2.12 发行包。其他部署环境请参见《[安装指南](./installation_guide.md#操作系统和软件要求)》。

- 在宿主机执行uname -m，应返回aarch64。架构不符时，请更换与本文镜像匹配的环境。使用df -h检查下载目录和Docker存储目录所在文件系统的可用空间，使用free -h查看可用内存。空间不足时清理或扩容后再试。
- 安装Docker、启动服务需使用root或具备相应sudo权限的账号。id -u 返回0表示当前为root。Docker命令需要访问Docke 服务的权限。若提示权限不足，请按报错命令检查对应权限。
- 确认命令所在环境能访问系统软件源，以及mirrors.huaweicloud.com、gitcode.com、repo.maven.apache.org、github.com和下载跳转地址。若出现域名解析失败或连接超时，在命令所在环境检查DNS、代理和网络访问权限。
- 如需代理，在宿主机安装Docker、下载镜像前设置。进入容器后，在安装基础依赖前按需再次设置。以下为当前终端的示例，请替换代理地址和端口。如包管理器已配置专用代理，请核对该配置。

    ```bash
    export http_proxy='http://proxy.example.com:3128'
    export https_proxy="$http_proxy"
    ```
    
### 开始安装

1. 安装Docker

    执行以下命令安装。

    ```bash
    yum install -y docker
    systemctl start docker
    ```

    验证Docker是否安装成功。

    ```bash
    docker version
    ```

    已安装信息如图所示。

    ![Docker版本信息](figures/quick-start/docker-version.png)

2. 导入openEuler镜像

    导入命令如下。

    ```bash
    wget --no-check-certificate https://mirrors.huaweicloud.com/openeuler/openEuler-22.03-LTS-SP4/docker_img/aarch64/openEuler-docker.aarch64.tar.xz
    docker load -i openEuler-docker.aarch64.tar.xz
    ```

    验证镜像是否导入成功。

    ```bash
    docker images
    ```

    > ![](public_sys-resources/icon-note.gif) **说明：**
    >
    > 输出中包含`openeuler-22.03-lts-sp4`的镜像记录，即为导入成功。

3. 创建并进入容器

    1. 检查宿主机的30211端口是否被占用。

        ```bash
        ss -tuln | grep -w 30211
        ```

        > ![](public_sys-resources/icon-note.gif) **说明：**
        >
        > 命令没有输出表示端口未被占用。如果端口已被占用，请将后续命令中的30211替换为其他空闲端口。

    2. 创建容器。

        ```bash
        CONTAINER_NAME=omnistream-demo
        docker run -itd --name "$CONTAINER_NAME" --hostname "$CONTAINER_NAME" --privileged=true -p 0.0.0.0:30211:8081 openeuler-22.03-lts-sp4 /bin/bash
        ```

        > ![](public_sys-resources/icon-notice.gif) **须知：**
        >
        > `omnistream-demo`为示例容器名，请使用不与已有容器重名的名称。请在同一宿主机终端执行创建和进入命令，另开终端时先设定相同的变量值。
        >
        > 特权模式（--privileged=true）赋予容器广泛的Linux能力及宿主机设备访问权限，会降低容器隔离性。请在隔离的试用环境执行本示例。
        >
        > 0.0.0.0:30211:8081将容器内Flink Web UI 的 TCP 8081发布到宿主机全部 IPv4 接口的 30211。仅需在宿主机访问时可改用127.0.0.1:30211:8081。Docker 28.0.0之前的版本仍可能允许同一二层网络的其他主机访问此端口，请结合网络访问控制使用。

    3. 进入容器。

        ```bash
        docker exec -it "$CONTAINER_NAME" /bin/bash --login
        ```

    以下操作均在容器内以root用户执行。先运行cat /etc/os-release，确认容器系统为openEuler 22.03 LTS SP4。

4. 安装基础依赖

    安装如下依赖。

    ```bash
    yum install -y wget findutils unzip libXext libX11 libXrender libXtst libXi
    ```

    执行以下命令确认各依赖均已安装。预期每项都显示已安装版本。如提示缺包，检查安装报错和软件源后重试。

    ```bash
    rpm -q wget findutils unzip libXext libX11 libXrender libXtst libXi
    ```

5. 安装 JDK

    本示例使用Linux ARM64（aarch64）版毕昇JDK 17.0.18-b13。

    1. 安装命令如下。

        ```bash
        mkdir -p /usr/local
        cd /usr/local
        JDK_TAR="bisheng-jdk-17.0.18-b13-linux-aarch64.tar.gz"
        wget --no-check-certificate "https://mirrors.huaweicloud.com/kunpeng/archive/compiler/bisheng_jdk/${JDK_TAR}"
        # 从归档的第一条路径取出顶层目录名，供后续建立软链接。
        JDK_DIR=$(tar -tf "${JDK_TAR}" | head -1 | cut -d/ -f1)
        tar -zxf "${JDK_TAR}"
        chown -R root:root "/usr/local/${JDK_DIR}"
        ln -sfn "/usr/local/${JDK_DIR}" /usr/local/java
        rm -f "${JDK_TAR}"
        ```

    2. 配置 JDK 环境变量。

        C_INCLUDE_PATH 和 CPLUS_INCLUDE_PATH 用于编译时查找 C/C++ 头文件，LIBRARY_PATH 用于链接时查找库，LD_LIBRARY_PATH 用于运行时查找动态库。本文安装的是预编译包。

        ```bash
        echo 'export JAVA_HOME=/usr/local/java' >> /etc/profile
        echo 'export PATH=$JAVA_HOME/bin:$PATH' >> /etc/profile
        echo 'export C_INCLUDE_PATH=$JAVA_HOME/include:$JAVA_HOME/include/linux:$C_INCLUDE_PATH' >> /etc/profile
        echo 'export CPLUS_INCLUDE_PATH=$JAVA_HOME/include:$JAVA_HOME/include/linux:$CPLUS_INCLUDE_PATH' >> /etc/profile
        echo 'export LIBRARY_PATH=$JAVA_HOME/lib:$JAVA_HOME/lib/server:$LIBRARY_PATH' >> /etc/profile
        echo 'export LD_LIBRARY_PATH=$JAVA_HOME/lib:$JAVA_HOME/lib/server:$LD_LIBRARY_PATH' >> /etc/profile
        source /etc/profile
        ```

    3. 验证JDK是否安装成功。

        ```bash
        java -version
        ```

        执行结果如图。

        ![JDK版本信息](figures/quick-start/jdk-version.png)

6. 安装Flink

    本文使用Scala 2.12发行包flink-1.16.3-bin-scala_2.12.tgz。

    1. 安装命令如下。

        ```bash
        mkdir -p /usr/local
        cd /usr/local
        FLINK_TAR="flink-1.16.3-bin-scala_2.12.tgz"
        wget --no-check-certificate "https://mirrors.huaweicloud.com/apache/flink/flink-1.16.3/${FLINK_TAR}"
        # 从归档的第一条路径取出顶层目录名，供后续建立软链接。
        FLINK_DIR=$(tar -tf "${FLINK_TAR}" | head -1 | cut -d/ -f1)
        tar -zxf "${FLINK_TAR}"
        chown -R root:root "/usr/local/${FLINK_DIR}"
        ln -sfn "/usr/local/${FLINK_DIR}" /usr/local/flink
        rm -f "${FLINK_TAR}"
        echo 'export FLINK_HOME=/usr/local/flink' >> /etc/profile
        source /etc/profile
        ```

    2. 下载JSON和Gson依赖。

        ```bash
        cd "$FLINK_HOME/lib"
        wget --no-check-certificate https://repo.maven.apache.org/maven2/org/json/json/20240303/json-20240303.jar
        wget --no-check-certificate https://repo.maven.apache.org/maven2/com/google/code/gson/gson/2.11.0/gson-2.11.0.jar
        ```

    3. 检查依赖是否下载成功。

        ```bash
        ls -la "$FLINK_HOME/lib" | grep -E "json|gson"
        ```

        检查结果如图。

        ![Flink的JSON和Gson依赖](figures/quick-start/flink-json-gson-libs.png)

    4. 验证Flink是否安装成功。

        ```bash
        "$FLINK_HOME/bin/flink" --version
        ```

        检查结果如图。

        ![Flink版本信息](figures/quick-start/flink-version.png)

7. 安装OmniStream和依赖库

    1. 获取OmniStream 1.3.0主包和配套依赖包。两个包都从同一发布条目 tag_BoostKit_26.1.RC1.B030_001获取，适用于本文的 ARM64 容器示例。

        | 软件包 | 用途 | 解压目录 | 安装路径 |
        | --- | --- | --- | --- |
        | BoostKit-omniruntime-omnistream-1.3.0.zip | 必选，OmniStream主包 | OmniStream_Default | /usr/local/OmniStream |
        | Dependency_library_OmniStream.zip | 必选，运行依赖 | Dependency_library_Default | /opt/Dependency_library |

        在容器内创建并进入空的下载目录。

        ```bash
        mkdir -p /opt/omnistream-packages
        cd /opt/omnistream-packages
        ```

        选择一种方式获取两个包。手动下载时，从[发布页面](https://gitcode.com/openeuler/OmniStream/releases)选择上述标签，将文件复制到容器内的 /opt/omnistream-packages。也可以在该目录执行以下命令直接下载。

        ```bash
        wget --no-check-certificate https://gitcode.com/openeuler/OmniStream/releases/download/tag_BoostKit_26.1.RC1.B030_001/BoostKit-omniruntime-omnistream-1.3.0.zip
        wget --no-check-certificate https://gitcode.com/openeuler/OmniStream/releases/download/tag_BoostKit_26.1.RC1.B030_001/Dependency_library_OmniStream.zip
        ```

        如发布条目提供对应文件的 SHA-256 值，按《[安装指南](./installation_guide.md#section16501429204018)》核验。随后测试 ZIP 是否可完整读取，两条测试命令均成功后再解压。

        ```bash
        unzip -t BoostKit-omniruntime-omnistream-1.3.0.zip
        unzip -t Dependency_library_OmniStream.zip
        unzip BoostKit-omniruntime-omnistream-1.3.0.zip
        unzip Dependency_library_OmniStream.zip
        ```

        > ![](public_sys-resources/icon-notice.gif) **须知：**
        >
        > 后续复制会覆盖安装目录中的同名文件。权限设置会移除匹配文件和子目录的写权限。请在新建示例容器中操作。如果目标目录已有文件，请先备份，重装或升级请参见对应版本的安装指南。

    2. 安装依赖库。

        ```bash
        # 按目录名查找解压结果，找到第一个匹配后停止。
        DEPENDENCY_DIR=$(find /opt/omnistream-packages -type d -name Dependency_library_Default -print -quit)
        test -n "${DEPENDENCY_DIR}"
        mkdir -p /opt/Dependency_library
        cp -rf "${DEPENDENCY_DIR}/"* /opt/Dependency_library/
        chmod -R 550 /opt/Dependency_library/*
        ```

        检查依赖库。

        ```bash
        ls -la /opt/Dependency_library
        ```

        应看到如下包。

        ![OmniStream依赖库](figures/quick-start/dependency-libraries.png)

    3. 安装OmniStream。

        ```bash
        # 按目录名查找解压结果，找到第一个匹配后停止。
        OMNISTREAM_DIR=$(find /opt/omnistream-packages -type d -name OmniStream_Default -print -quit)
        test -n "${OMNISTREAM_DIR}"
        mkdir -p /usr/local/OmniStream
        cp -rf "${OMNISTREAM_DIR}/"* /usr/local/OmniStream/
        chmod -R 550 /usr/local/OmniStream/*
        ```

        执行以下命令检查OmniStream文件：

        ```bash
        ls -la /usr/local/OmniStream
        ```

        应看到如下包。

        ![OmniStream安装文件](figures/quick-start/omnistream-files.png)

    4. 配置动态库搜索路径。

        ```bash
        echo 'export LD_LIBRARY_PATH=/opt/Dependency_library:/usr/local/OmniStream:$LD_LIBRARY_PATH' >> /etc/profile
        source /etc/profile
        ```

    5. 检查`libtnel.so`的依赖是否完整。

        ```bash
        ldd /usr/local/OmniStream/libtnel.so | grep "not found"
        ```

        > ![](public_sys-resources/icon-note.gif) **说明：**
        >
        > 命令没有输出表示依赖完整。

8. 配置Flink

    1. 编辑Flink配置脚本。

        ```bash
        vi "$FLINK_HOME/bin/config.sh"
        ```

        编辑前运行find /usr/local/OmniStream -maxdepth 1 -type f -name 'flink-tnel-*.jar' -print，确认Java适配层JAR的实际路径。未找到或出现多个候选时，先检查对应发布包是否完整安装。libtnel.so 是C++侧的动态库，随后通过JVM的本地库路径定位。

        在vi中输入 /constructFlinkClassPath 并按Enter，定位到函数定义。在闭合花括号前找到原有的echo行，并用以下两行替换。JAR路径以实际安装结果为准。

        ```bash
        OMNISTREAM_JAR=/usr/local/OmniStream/flink-tnel-0.1-SNAPSHOT.jar
        echo "$OMNISTREAM_JAR:$FLINK_CLASSPATH$FLINK_DIST"
        ```

        按`Esc`键，输入`:wq`，按`Enter`键保存并退出。

        修改后的配置示意如图。

        ![Flink类路径配置](figures/quick-start/flink-classpath-config.png)

    2. 编辑Flink配置文件。

        ```bash
        vi "$FLINK_HOME/conf/flink-conf.yaml"
        ```

        env.java.opts 为Flink进程提供JVM启动参数。-Djava.library.path指定本地库搜索目录。--add-opens 允许对指定包进行深度反射，--add-exports 允许访问指定包的公开类型。ALL-UNNAMED 表示所有未命名模块，例如类路径上的应用代码。

        在文件末尾添加以下配置。

        ```yaml
        env.java.opts: -Djava.library.path=/usr/local/OmniStream:/opt/Dependency_library --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.io=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.util.concurrent=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.net=ALL-UNNAMED --add-opens java.base/sun.security.ssl=ALL-UNNAMED --add-exports java.base/sun.net.dns=ALL-UNNAMED --add-exports java.base/sun.net.util=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.lang.invoke=ALL-UNNAMED --add-opens java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/java.math=ALL-UNNAMED --add-opens java.base/java.text=ALL-UNNAMED --add-opens java.base/java.time=ALL-UNNAMED
        ```

        按`Esc`键，输入`:wq`，按`Enter`键保存并退出。

        > ![](public_sys-resources/icon-notice.gif) **须知：**
        >
        > 请按示例整行粘贴。直接换行可能导致 Flink 无法解析后续内容，或未将完整参数传给 JVM。

        修改后的配置示意如图。

        ![Flink JVM参数配置](figures/quick-start/flink-jvm-options.png)

9. 安装Nexmark

    Nexmark 是一组流处理基准查询。本文使用其Flink版本 v0.2.0 中的Q0 验证OmniStream是否生效，查询清单见[Nexmark项目](https://github.com/nexmark/nexmark/tree/v0.2.0)。

    1. 执行以下命令安装。

        ```bash
        cd /usr/local
        wget --no-check-certificate https://github.com/nexmark/nexmark/releases/download/v0.2.0/nexmark-flink.tgz
        tar -zxf nexmark-flink.tgz
        mv nexmark-flink nexmark
        chown -R root:root /usr/local/nexmark
        rm -f nexmark-flink.tgz
        cp /usr/local/nexmark/lib/nexmark-flink-0.2-SNAPSHOT.jar "$FLINK_HOME/lib/"
        ```

    2. 编辑Nexmark配置脚本。

        ```bash
        vi /usr/local/nexmark/bin/config.sh
        ```

        JAVA_TOOL_OPTIONS由JVM启动时读取，对继承该变量的JVM生效，例如通过Nexmark脚本启动的查询客户端。Flink配置项 env.java.opts 用于Flink启动脚本所启动的JVM。两处参数均包含本地库路径和Java模块访问设置。若所需的模块开放参数未生效，可能出现 InaccessibleObjectException。

        在文件末尾添加以下配置。

        ```bash
        export JAVA_TOOL_OPTIONS="-Djava.library.path=/usr/local/OmniStream:/opt/Dependency_library --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/sun.security.ssl=ALL-UNNAMED --add-exports=java.base/sun.net.dns=ALL-UNNAMED --add-exports=java.base/sun.net.util=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.math=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED"
        ```

        按`Esc`键，输入`:wq`，按`Enter`键保存并退出。

        > ![](public_sys-resources/icon-notice.gif) **须知：**
        >
        > 请按示例整行粘贴。拆行时若破坏Shell赋值或引号，JVM可能收不到完整参数，运行查询时可能出现反射访问异常。

        修改后的配置示意如图。

        ![Nexmark JVM参数配置](figures/quick-start/nexmark-jvm-options.png)

## 快速开始使用OmniStream

在同一容器中完成[快速安装 OmniStream](#快速安装omnistream)，确认JDK、Flink、OmniStream和Nexmark均已安装，Flink类路径、flink-conf.yaml 及Nexmark配置脚本均已配置。启动步骤会加载/etc/profile中的环境变量。

本示例启动Flink和Nexmark，运行Q0，再检查作业结果和Native日志。

1. 启动Flink

    1. 执行以下命令启动。

        ```bash
        source /etc/profile
        "$FLINK_HOME/bin/start-cluster.sh"
        ```

    2. 检查Flink进程。

        ```bash
        jps
        ```

        Flink进程检查结果如图。

        ![Flink进程](figures/quick-start/flink-processes.png)

        > ![](public_sys-resources/icon-note.gif) **说明：**
        >
        > 输出中包含`StandaloneSessionClusterEntrypoint`和`TaskManagerRunner`，表示Flink启动成功。

2. 初始化Nexmark

    1. 初始化命令如下。

        ```bash
        bash /usr/local/nexmark/bin/setup_cluster.sh
        ```

    2. 检查进程。

        ```bash
        jps
        ```

        初始化进程检查结果如图。

        ![Nexmark指标采集进程](figures/quick-start/nexmark-process.png)

        > ![](public_sys-resources/icon-note.gif) **说明：**
        >
        > 输出中包含`CpuMetricSender`，表示Nexmark的指标采集进程已启动。如果首次未看到该进程，先检查初始化命令是否报错，稍后重试 jps。若仍未出现，检查Flink进程和Nexmark日志，修复报错后重新初始化。

3. 执行Nexmark的Q0用例

    Q0是Nexmark v0.2.0 的直通查询。它读取竞价事件（bid），把字段直接写入丢弃结果的blackhole sink。命令中的q0指定该查询编号。其他查询可参见[上游查询目录](https://github.com/nexmark/nexmark/tree/v0.2.0/nexmark-flink/src/main/resources/queries)，实际适用范围以 OmniStream 对应版本的支持说明为准。

    输入以下命令。

    ```bash
    bash /usr/local/nexmark/bin/run_query.sh q0
    ```

    终端先显示 `Benchmark Queries: [q0]`。运行结束后，应在 `Nexmark Results` 表中看到 `q0` 行。可查看事件数（`Events Num`）、耗时（`Time(s)`）和单位 CPU 核吞吐（`Throughput/Cores`），并在 Flink Web UI 检查作业有无失败。Q0使用blackhole sink，因此不会输出业务数据行。确认是否进入OmniStream Native（C++侧执行时，请继续检查下一步的日志。

    ![Nexmark Q0执行结果](figures/quick-start/nexmark-q0-result.png)

4. 验证OmniStream是否生效

    输入以下命令。

    ```bash
    grep "welcome to native" "$FLINK_HOME"/log/*
    ```

    执行结果如图。

    ```bash
    java -version
    ```

    执行结果如图：

    ![JDK版本信息](figures/quick-start/jdk-version.png)

### 6. 安装Flink

1) 安装命令如下。

    ```bash
    mkdir -p /usr/local
    cd /usr/local
    FLINK_TAR="flink-1.16.3-bin-scala_2.12.tgz"
    wget --no-check-certificate "https://mirrors.huaweicloud.com/apache/flink/flink-1.16.3/${FLINK_TAR}"
    FLINK_DIR=$(tar -tf "${FLINK_TAR}" | head -1 | cut -d/ -f1)
    tar -zxf "${FLINK_TAR}"
    chown -R root:root "/usr/local/${FLINK_DIR}"
    ln -sfn "/usr/local/${FLINK_DIR}" /usr/local/flink
    rm -f "${FLINK_TAR}"
    echo 'export FLINK_HOME=/usr/local/flink' >> /etc/profile
    source /etc/profile
    ```

2) 下载JSON和Gson依赖。

    ```bash
    cd "$FLINK_HOME/lib"
    wget --no-check-certificate https://repo.maven.apache.org/maven2/org/json/json/20240303/json-20240303.jar
    wget --no-check-certificate https://repo.maven.apache.org/maven2/com/google/code/gson/gson/2.11.0/gson-2.11.0.jar
    ```

3) 检查依赖是否下载成功。

    ```bash
    ls -la "$FLINK_HOME/lib" | grep -E "json|gson"
    ```

    检查结果如图。

    ![Flink的JSON和Gson依赖](figures/quick-start/flink-json-gson-libs.png)

4) 验证Flink是否安装成功。

    ```bash
    "$FLINK_HOME/bin/flink" --version
    ```

    检查结果如图。

    ![Flink版本信息](figures/quick-start/flink-version.png)

### 7. 安装OmniStream和依赖库

1) 从[OmniStream发布页面](https://gitcode.com/openeuler/OmniStream/releases)下载以下软件包（以OmniStream 1.5.0版本为例）。

    - BoostKit-omniruntime-omnistream-1.5.0.zip
    - Dependency_library_OmniStream.zip

    创建软件包存放目录`/opt/omnistream-packages`：

    ```bash
    mkdir -p /opt/omnistream-packages
    ```

    从发布页面下载上述两个软件包，保存到`/opt/omnistream-packages`目录后解压：

    ```bash
    cd /opt/omnistream-packages
    unzip BoostKit-omniruntime-omnistream-1.5.0.zip
    unzip Dependency_library_OmniStream.zip
    ```

2) 安装依赖库。

    ```bash
    DEPENDENCY_DIR=$(find /opt/omnistream-packages -type d -name Dependency_library_Default -print -quit)
    test -n "${DEPENDENCY_DIR}"
    mkdir -p /opt/Dependency_library
    cp -rf "${DEPENDENCY_DIR}/"* /opt/Dependency_library/
    chmod -R 550 /opt/Dependency_library/*
    ```

    检查依赖库。

    ```bash
    ls -la /opt/Dependency_library
    ```

    应看到如下包。

    ![OmniStream依赖库](figures/quick-start/dependency-libraries.png)

3) 安装OmniStream。

    ```bash
    OMNISTREAM_DIR=$(find /opt/omnistream-packages -type d -name OmniStream_Default -print -quit)
    test -n "${OMNISTREAM_DIR}"
    mkdir -p /usr/local/OmniStream
    cp -rf "${OMNISTREAM_DIR}/"* /usr/local/OmniStream/
    chmod -R 550 /usr/local/OmniStream/*
    ```

    执行以下命令检查OmniStream文件：

    ```bash
    ls -la /usr/local/OmniStream
    ```

    应看到如下包。

    ![OmniStream安装文件](figures/quick-start/omnistream-files.png)

4) 配置动态库搜索路径。

    ```bash
    echo 'export LD_LIBRARY_PATH=/opt/Dependency_library:/usr/local/OmniStream:$LD_LIBRARY_PATH' >> /etc/profile
    source /etc/profile
    ```

5) 检查`libboostkit-omnistream.so.1.5.0`的依赖是否完整。

    ```bash
    ldd /usr/local/OmniStream/libboostkit-omnistream.so.1.5.0 | grep "not found"
    ```

    > ![](public_sys-resources/icon-note.gif) **说明：**
    >
    > 日志中出现`OmniTask::DoRunInvoke welcome to native`，表示该日志对应的任务已进入 OmniStream Native（C++）侧执行。请核对日志时间，确认记录来自本次 Q0 验证，并结合上一步的作业结果判断本次验证是否通过。

### 8. 配置Flink

1) 编辑Flink配置脚本。

    ```bash
    vi "$FLINK_HOME/bin/config.sh"
    ```

    找到`constructFlinkClassPath`函数，在函数末尾注释原有的`echo`命令，并添加以下内容。

    ```bash
    # echo "$FLINK_CLASSPATH""$FLINK_DIST"
    PATCH=/usr/local/OmniStream/boostkit-omniadaptor-flink-1.5.0.jar
    echo $PATCH:"$FLINK_CLASSPATH""$FLINK_DIST"
    ```

    按`Esc`键，输入`:wq`，按`Enter`键保存并退出。

    修改后的配置示意如图。

    ![Flink类路径配置](figures/quick-start/flink-classpath-config.png)

2) 编辑Flink配置文件。

    ```bash
    vi "$FLINK_HOME/conf/flink-conf.yaml"
    ```

    在文件末尾添加以下配置。

    ```yaml
    env.java.opts: -Djava.library.path=/usr/local/OmniStream:/opt/Dependency_library --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.io=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.util.concurrent=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.net=ALL-UNNAMED --add-opens java.base/sun.security.ssl=ALL-UNNAMED --add-exports java.base/sun.net.dns=ALL-UNNAMED --add-exports java.base/sun.net.util=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.lang.invoke=ALL-UNNAMED --add-opens java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/java.math=ALL-UNNAMED --add-opens java.base/java.text=ALL-UNNAMED --add-opens java.base/java.time=ALL-UNNAMED
    ```

    按`Esc`键，输入`:wq`，按`Enter`键保存并退出。

    > ![](public_sys-resources/icon-notice.gif) **须知：**
    >
    > 该配置必须位于同一行中，不能将参数拆分为多行。

    修改后的配置示意如图。

    ![Flink JVM参数配置](figures/quick-start/flink-jvm-options.png)

### 9. 安装Nexmark

1) 执行以下命令安装。

    ```bash
    cd /usr/local
    wget --no-check-certificate https://github.com/nexmark/nexmark/releases/download/v0.2.0/nexmark-flink.tgz
    tar -zxf nexmark-flink.tgz
    mv nexmark-flink nexmark
    chown -R root:root /usr/local/nexmark
    rm -f nexmark-flink.tgz
    cp /usr/local/nexmark/lib/nexmark-flink-0.2-SNAPSHOT.jar "$FLINK_HOME/lib/"
    ```

2) 编辑Nexmark配置脚本。

    ```bash
    vi /usr/local/nexmark/bin/config.sh
    ```

    在文件末尾添加以下配置。

    ```bash
    export JAVA_TOOL_OPTIONS="-Djava.library.path=/usr/local/OmniStream:/opt/Dependency_library --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/sun.security.ssl=ALL-UNNAMED --add-exports=java.base/sun.net.dns=ALL-UNNAMED --add-exports=java.base/sun.net.util=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.math=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED"
    ```

    按`Esc`键，输入`:wq`，按`Enter`键保存并退出。

    > ![](public_sys-resources/icon-notice.gif) **须知：**
    >
    > 该配置必须位于同一行中，不能将参数拆分为多行。

    修改后的配置示意如图。

    ![Nexmark JVM参数配置](figures/quick-start/nexmark-jvm-options.png)

## 快速开始

启动Flink并初始化Nexmark，执行Q0用例验证OmniStream是否生效。

### 1. 启动Flink

1) 执行以下命令启动。

    ```bash
    source /etc/profile
    "$FLINK_HOME/bin/start-cluster.sh"
    ```

2) 检查Flink进程。

    ```bash
    jps
    ```

    Flink进程检查结果如图。

    ![Flink进程](figures/quick-start/flink-processes.png)

    > ![](public_sys-resources/icon-note.gif) **说明：**
    >
    > 输出中包含`StandaloneSessionClusterEntrypoint`和`TaskManagerRunner`，表示Flink启动成功。

### 2. 初始化Nexmark

1) 初始化命令如下。

    ```bash
    bash /usr/local/nexmark/bin/setup_cluster.sh
    ```

2) 检查进程。

    ```bash
    jps
    ```

    初始化进程检查结果如图。

    ![Nexmark指标采集进程](figures/quick-start/nexmark-process.png)

    > ![](public_sys-resources/icon-note.gif) **说明：**
    >
    > 输出中包含`CpuMetricSender`，表示Nexmark初始化成功。

### 3. 执行Nexmark的Q0用例

输入以下命令。

```bash
bash /usr/local/nexmark/bin/run_query.sh q0
```

执行结果如图。

![Nexmark Q0执行结果](figures/quick-start/nexmark-q0-result.png)

### 4. 验证OmniStream是否生效

输入以下命令。

```bash
grep "welcome to native" "$FLINK_HOME"/log/*
```

执行结果如图。

![OmniStream Native日志](figures/quick-start/omnistream-native-log.png)

> ![](public_sys-resources/icon-note.gif) **说明：**
>
> 日志中出现`OmniTask::DoRunInvoke welcome to native`，表示OmniStream已经成功启用。

## 常见问题

安装和验证过程中可能遇到以下问题。

### Flink启动后未找到对应的Flink进程

**问题**

Flink启动后未找到对应的Flink进程

**回答**

执行`ldd /usr/local/OmniStream/libboostkit-omnistream.so.1.5.0 | grep "not found"`检查动态库依赖，安装缺失依赖。

### Flink日志提示无法解析配置

**问题**

Flink日志提示无法解析配置

**回答**

`flink-conf.yaml`采用`key: value`格式。`env.java.opts`及其全部参数必须位于同一个物理行中，不能将`--add-opens`或`--add-exports`参数拆分为多行。

### 执行Q0时提示`{"jobs":[]}`

**问题**

执行Q0时提示`{"jobs":[]}`

**回答**

执行`grep -nE "ERROR|Exception|Caused by" /usr/local/nexmark/log/nexmark-flink.log`查看日志。如果日志包含`InaccessibleObjectException`，检查`/usr/local/nexmark/bin/config.sh`中是否已经配置`JAVA_TOOL_OPTIONS`。

## 更多功能

更多功能及详细操作，请参见以下指南。

- 《[编译指南](./compile_guide.md)》说明如何准备编译环境并从源码构建 OmniStream。
- 《[安装指南](./installation_guide.md)》说明完整部署所需的环境、软件包和安装流程。
- 《[用户指南](./user_guide.md)》说明 SQL 算子支持范围、配置和使用限制。
- 《[常见问题](./faq.md)》提供更多安装和运行问题的排查方法。

## 免责声明

此代码仓计划参与Flink软件开源，仅作Flink功能扩展/Flink性能提升，编码风格遵照原生开源软件，继承原生开源软件安全设计，不破坏原生开源软件设计及编码风格和方式，软件的任何漏洞与安全问题，均由相应的上游社区根据其漏洞和安全响应机制解决。请密切关注上游社区发布的通知和版本更新。参见 [Apache Flink安全信息](https://flink.apache.org/what-is-flink/security/)及[鲲鹏社区OmniStream资料](https://www.hikunpeng.com/document/detail/zh/omniruntime/omnistream/README.md)。鲲鹏计算社区对软件的漏洞及安全问题不承担任何责任。

## 修订记录

| 文档版本 | 发布日期 | 修改说明 |
| --- | --- | --- |
| 01 | 2026-09-30 | 第一次正式发布。 |
