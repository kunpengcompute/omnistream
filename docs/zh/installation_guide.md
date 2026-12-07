# 安装指南<a name="ZH-CN_TOPIC_0000002517504838"></a>

本文介绍OmniStream的单机容器化部署，包括环境准备、软件包获取、Flink集群配置和OmniStream安装。安装后，可参见[用户指南](./user_guide.md)启用OmniStream并运行作业。

## 安装简介<a name="ZH-CN_TOPIC_0000002548944711"></a>

### 组网规划<a name="ZH-CN_TOPIC_0000002549064701"></a>

本文使用Docker容器运行Flink。Flink Native化指由OmniStream的C++实现执行受支持的Flink算子，详见[项目简介](../../README.md#ZH-CN_TOPIC_0000002517961778)。

一共部署3个Docker容器，容器规格均为8c32g，其中1个容器运行JobManager，另外2个容器运行TaskManager。组网规划如[**图 1** 组网规划](#组网规划)所示。

**图 1** 组网规划<a name="zh-cn_topic_0000002263664085_fig2900236105214"></a><a id="组网规划"></a><br>
![单机容器化组网：3个8c32g Docker容器接入同一bridge网络，1个运行JobManager、2个运行TaskManager](figures/组网规划.png "组网规划")

### 环境要求<a name="ZH-CN_TOPIC_0000002517344922"></a>

安装OmniStream Flink Native化特性前，请参见本节内容，提前准备软硬件安装环境，以确保后续安装操作正常进行。

#### 硬件要求<a name="zh-cn_topic_0000002228744546_section7861618121914"></a>

节点硬件要求如[**表 1** 硬件要求](#硬件要求)所示。本文以表 1 所列硬件配置为部署示例。

**表 1** 硬件要求<a id="硬件要求"></a>

|硬件环境|节点|
|--|--|
|处理器|鲲鹏920新型号处理器|
|内存大小|384GB（12 * 32GB）|
|内存频率|2666MHz|
|网络|业务网络10GE<br>管理网络1GE|
|硬盘|系统盘：1 \* RAID 0（1 \* 1.2TB SAS HDD）<br>数据盘：12 \* RAID 0（12 \* 8TB SATA HDD）|
|RAID控制卡|LSI SAS3508|

#### 操作系统和软件要求<a name="zh-cn_topic_0000002228744546_section412511315357"></a>

操作系统和软件要求如[**表 2** 操作系统和软件要求](#操作系统和软件要求)所示。

**表 2** 操作系统和软件要求<a id="操作系统和软件要求"></a>

|项目| 版本                                                                                                                                                                                                                                                                                           | 说明                                                                                                                                                                |
|--|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|
|操作系统| [openEuler 22.03 LTS SP4](https://dl-cdn.openeuler.openatom.cn/openEuler-22.03-LTS-SP4/ISO/aarch64/openEuler-22.03-LTS-SP4-everything-debug-aarch64-dvd.iso)                                                                                                                                 | 无特殊要求。                                                                                                                                                            |
|JDK| [毕昇JDK 17（建议使用毕昇JDK 17.0.18-b13）](https://mirrors.huaweicloud.com/kunpeng/archive/compiler/bisheng_jdk/bisheng-jdk-17.0.18-b13-linux-aarch64.tar.gz)                                                                                                                                                      | JDK需要部署到所有容器内。                                                                                                                                                    |
|Flink| [1.16.3](https://archive.apache.org/dist/flink/flink-1.16.3/flink-1.16.3-bin-scala_2.12.tgz)<br>[1.17.1](https://archive.apache.org/dist/flink/flink-1.17.1/flink-1.17.1-bin-scala_2.12.tgz)<br>[1.20.0](https://archive.apache.org/dist/flink/flink-1.20.0/flink-1.20.0-bin-scala_2.12.tgz) | 部署指南请参见《[Flink 部署指南（CentOS&openEuler）](https://www.hikunpeng.com/document/detail/zh/kunpengbds/ecosystemEnable/Flink/kunpengflink_04_0001.html)》。Flink需要部署到所有容器内。 |
|Docker| [19.03.15](https://www.hikunpeng.com/document/detail/zh/kunpengboostkithistory/251RC1/bds/kunpengbds_omniruntime_20_0911.html.)                                                                                                                                                      | 无特殊说明。                                                                                                                                                            |
|Nexmark| [v0.2.0](https://www.hikunpeng.com/document/detail/zh/kunpengboostkithistory/251RC1/bds/kunpengbds_omniruntime_20_0914.html.html)                                                                                                                                                        | 请按照[官网说明](https://github.com/nexmark/nexmark)进行编译，Nexmark需要部署到所有容器内。                                                                                                                                |
|Python| [3.9.9](https://www.hikunpeng.com/document/detail/zh/kunpengboostkithistory/251RC1/bds/kunpengbds_omniruntime_20_0915.html.html)                                                                                                                                                         | Python需要部署到提交作业的容器或者物理机上。                                                                                                                                         |
|yaml-cpp| [0.6.3](https://www.hikunpeng.com/document/detail/zh/kunpengboostkithistory/251RC1/bds/kunpengbds_omniruntime_20_0916.html.html)                                                                                                                                                         | 需要安装到提交作业的容器或者物理机上。                                                                                                                                               |
|GCC| [10.3.1](https://repo.openeuler.openatom.cn/openEuler-22.03-LTS-SP4/update/aarch64/Packages/gcc-10.3.1-66.oe2203sp4.aarch64.rpm)                                                                                                                                                             | 无特殊说明。                                                                                                                                                            |
|Maven| [3.8.7](https://archive.apache.org/dist/maven/maven-3/3.8.7/binaries/apache-maven-3.8.7-bin.zip)                                                                                                                                                                                             | 用于生成UDF验证用例JAR包。                                                                                                                                                  |
|jemalloc| [5.3.0](https://github.com/jemalloc/jemalloc/archive/refs/tags/5.3.0.tar.gz)                                                                                                                                                                                                                 | 用于提供UDF翻译使用的头文件。                                                                                                                                                  |
|OmniOperator| [master](https://atomgit.com/openeuler/OmniOperator/tree/master)                                                                                                                                                                                                                             | 用于提供UDF翻译使用的头文件。                                                                                                                                                  |
|xxHash| [0.8.2](https://github.com/Cyan4973/xxHash/tree/v0.8.2)                                                                                                                                                                                                                                      | 用于提供UDF翻译使用的头文件。                                                                                                                                                  |
|nlohmann json| [3.11.3](https://github.com/nlohmann/json/tree/v3.11.3)                                                                                                                                                                                                                                      | 用于提供UDF翻译使用的头文件。                                                                                                                                                  |

#### 软件安装包获取<a name="zh-cn_topic_0000002228744546_section189181357102011"></a>

安装OmniStream Flink Native化特性所需软件安装包及其获取方式如[**表 3** 软件获取列表](#软件获取列表)所示。

**表 3** 软件获取列表<a id="软件获取列表"></a>

|名称| 包名                                        |发布类型|说明| 获取地址                                                                                                                                                                                                                                                               |
|--|-------------------------------------------|--|--|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
|OmniStream压缩包| BoostKit-omniruntime-omnistream-{version}.zip |开源|OmniStream Flink Native化特性软件安装包。请从开源仓Releases页面获取最新发布版本的软件包，{version}为实际发布版本号。| [OmniStream发布版本列表](https://gitcode.com/openeuler/OmniStream/releases) |
|UDF翻译工具| UNT-1.0-35.noarch.rpm                     |开源|UDF（User-Defined Function，用户自定义函数）翻译工具RPM包，安装后在/opt路径下新增UDF翻译工具。该工具用于将Java UDF翻译为C++实现（即UDF自动Native化），仅在需要翻译UDF时安装。| [UNT-1.0-35.noarch.rpm下载页面](https://eur.openeuler.openatom.cn/results/cutie-deng/UNT/openeuler-22.03_LTS_SP4-aarch64/00110412-UNT/UNT-1.0-35.noarch.rpm)                                                                                                                                |
|AI4C| AI4C-1.0.4-8.aarch64.rpm                  |开源|AI4C（AI for Compiler，AI辅助编译器）支持编译器集成机器学习驱动的优化技术的框架。RPM包直接安装。| [AI4C-1.0.4-8.aarch64.rpm下载页面](https://gitcode.com/boostkit/boostkit-bigdata/releases/download/25.1.RC1-OmniStream-release/AI4C-1.0.4-8.aarch64.rpm)                                                                                                                                   |
|KACC_JSON| BoostKit-kaccjson_1.1.0.zip               |闭源|用于UDF翻译中替换Gson的C++版实现，该zip包含适配层和KACC_JSON核心实现，内含若干头文件和静态库。<br>该文件从Dependency_library_OmniStream.zip解压获得。| [Dependency_library_OmniStream.zip下载页面](https://gitcode.com/openeuler/OmniStream/releases/download/tag_BoostKit_26.0.RC1.B031_001/Dependency_library_OmniStream.zip)                                                                                                                                    |
|KSL| BoostKit-ksl_2.5.1.zip                    |闭源|正则加速库，该zip包含ReplaceAll用于优化String基础库，内含头文件和1个静态库。| [鲲鹏BoostKit Hyperscan库页面](https://www.hikunpeng.com/boostkit/library/system?subtab=Hyperscan&version=2.5.1)                                                                                                                                                                           |
|依赖库| Dependency_library_OmniStream.zip         |开源|OmniStream Flink Native化运行时所依赖的库文件。<br>解压后得到`Dependency_library_Default`目录。| [Dependency_library_OmniStream.zip下载页面](https://gitcode.com/openeuler/OmniStream/releases/download/tag_BoostKit_26.0.RC1.B031_001/Dependency_library_OmniStream.zip) |

#### 软件安装包完整性校验<a name="section16501429204018"></a>

从鲲鹏社区获取的软件安装包，下载软件安装包后需要校验软件安装包，确保与网站上的原始软件安装包一致。
>![](public_sys-resources/icon-note.gif) **说明：**
> 本章节以BoostKit-omniruntime-omnistream-1.5.0.zip为例。

##### 前提条件

在校验发布包完整性之前，需要准备如下文件。

- zip压缩包文件：BoostKit-omniruntime-omnistream-1.5.0.zip。

- 校验文件：软件发布仓中代码仓压缩包对应的完整性SHA256校验值，复制并保存对应生成的SHA256校验值。

##### 操作指导

文件完整性校验操作步骤如下：

1. 计算文件的SHA256校验值。Linux执行命令如下：

    ```sh
    sha256sum BoostKit-omniruntime-omnistream-1.5.0.zip
    ```

   Windows执行命令如下：

    ```bat
    certutil -hashfile BoostKit-omniruntime-omnistream-1.5.0.zip SHA256
    ```

   命令执行完成后，输出校验值。

2. 对比步骤1计算的校验值与软件发布仓中提供的SHA256值是否一致。

   如果校验值一致说明zip压缩包文件完整，如果校验值不一致则可以确认文件完整性已被破坏，需要重新获取。

## 安装特性<a name="ZH-CN_TOPIC_0000002549064703"></a>

安装与启动过程中如遇Flink进程未启动、日志提示无法解析配置等问题，请参见《[快速入门](./quick_start.md)》的「常见问题」章节。

### 安装基础环境<a name="ZH-CN_TOPIC_0000002549064713"></a>

#### 安装Docker<a name="ZH-CN_TOPIC_0000002549064717"></a>

安装Docker并部署多个容器以搭建Flink环境。可先执行`curl -I https://repo.openeuler.org`，根据命令是否能正常返回判断服务器能否访问外网软件源；若无法访问，请先配置本地Yum源（例如将openEuler 22.03 LTS SP4的ISO镜像挂载为本地Yum源），确保安装过程正常进行。

1. 请参见《[Docker 安装指南（CentOS&openEuler）](https://www.hikunpeng.com/document/detail/zh/kunpengcpfs/ecosystemEnable/Docker/kunpengdocker_03_0001.html)》安装Docker，并导入基础镜像。

    ```bash
    cd /opt
    wget --no-check-certificate https://mirrors.huaweicloud.com/openeuler/openEuler-22.03-LTS-SP4/docker_img/aarch64/openEuler-docker.aarch64.tar.xz
    docker load < openEuler-docker.aarch64.tar.xz
    ```

2. 创建bridge模式网络。

    ```bash
    docker network create -d bridge flink-network
    ```

    确认网络是否创建成功。

    ```bash
    docker network ls
    ```

    ![docker network ls命令回显，NETWORK ID列显示新建的bridge模式网络](figures/zh-cn_image_0000002548944731.png)

3. 创建并启动3个Docker容器。

    创建的容器规格为8c32g，分别命名为flink\_jm\_8c32g、flink\_tm1\_8c32g、flink\_tm2\_8c32g。所有容器启动完成后自动退出命令执行流程。

    ```bash
    docker run -it -d --name flink_jm_8c32g --cpus=8 --memory=32g --network flink-network openeuler-22.03-lts-sp4 /bin/bash 
    docker run -it -d --name flink_tm1_8c32g --cpus=8 --memory=32g --network flink-network openeuler-22.03-lts-sp4 /bin/bash 
    docker run -it -d --name flink_tm2_8c32g --cpus=8 --memory=32g --network flink-network openeuler-22.03-lts-sp4 /bin/bash 
    ```

4. 查询容器ID。

    ```bash
    docker ps
    ```

    下图中第一列为容器ID。

    ![docker ps命令回显，第一列为容器ID，三个容器均为Up状态](figures/zh-cn_image_0000002549064727.png)

5. 登录所有容器，容器内启动SSH服务，并配置免密登录。
    1. 依次登录容器，在每个容器内依次执行步骤[2](#zh-cn_topic_0000002228584730_li791415596401)～[7](#li1581214912220)。所有容器完成步骤2～7后，回到物理机执行步骤8，仅从JobManager容器配置到各TaskManager容器的免密登录。

        ```bash
        docker exec -it flink_jm_8c32g /bin/bash
        docker exec -it flink_tm1_8c32g /bin/bash
        docker exec -it flink_tm2_8c32g /bin/bash
        ```

    2. <a name="zh-cn_topic_0000002228584730_li791415596401"></a>安装SSH服务依赖、修改密码依赖、编辑命令依赖、查找命令依赖、网络管理依赖，如提示其他依赖缺失，先执行`yum repolist`检查容器内的软件源，再从与当前系统版本和架构匹配的软件源安装。

        ```bash
        yum -y install openssh-clients openssh-server passwd vim findutils net-tools libXext libXrender gcc cmake make gcc-c++ unzip wget libXtst
        ```

        如果提示依赖缺失或找不到软件包，请先执行`dnf repolist`确认容器内已配置可用的软件源；openEuler软件仓库的地址与使用说明请参见[openEuler软件仓库](https://repo.openeuler.org/)。

    3. 生成RSA密钥。

        ```bash
        ssh-keygen -A
        ```

    4. 启动容器内SSH服务。

        ```bash
        /usr/sbin/sshd -D &
        ```

    5. 为容器设置密码。

        ```bash
        # 通过passwd命令设置当前用户密码，密码请自行记忆
        passwd
        ```

    6. 再次生成RSA密钥，遇到提示时，按`Enter`。

        ```bash
        ssh-keygen -t rsa
        ```

    7. <a name="li1581214912220"></a>退出容器。

        ```bash
        exit
        ```

    8. 在物理机重新进入JobManager容器，再从该容器向各TaskManager容器配置SSH免密登录。请替换为实际容器名和SSH目标。若提示`Connection refused`，先检查目标地址、端口和目标容器内的SSH服务状态，再重试。

        ```bash
        docker exec -it flink_jm_8c32g /bin/bash
        ssh-copy-id -i ~/.ssh/id_rsa.pub root@flink_tm1_8c32g
        ssh-copy-id -i ~/.ssh/id_rsa.pub root@flink_tm2_8c32g
        ```

#### 安装JDK<a name="ZH-CN_TOPIC_0000002517344928"></a>

安装并配置毕昇 JDK，为运行Flink集群提供运行时环境。

1. 进入物理机的`/usr/local`目录并下载bisheng-jdk-17.0.18-b13-linux-aarch64.tar.gz。

    ```bash
    cd /usr/local
    wget --no-check-certificate https://mirrors.huaweicloud.com/kunpeng/archive/compiler/bisheng_jdk/bisheng-jdk-17.0.18-b13-linux-aarch64.tar.gz
    ```

2. 进入`/usr/local`目录并解压bisheng-jdk-17.0.18-b13-linux-aarch64.tar.gz，且将解压后的JDK目录的所属用户、所属用户组变更为`root`。

    ```bash
    tar -zxvf bisheng-jdk-17.0.18-b13-linux-aarch64.tar.gz
    chown -R root /usr/local/bisheng-jdk-17.0.18
    chgrp -R root /usr/local/bisheng-jdk-17.0.18
    ```

#### 安装Flink<a name="ZH-CN_TOPIC_0000002517504826"></a>

在物理机上部署并配置Flink，使其能够运行在多个Docker容器中，以便后续可以提交并运行Flink作业。

1. 进入物理机的`/usr/local`目录并下载Flink软件部署包。

    ```bash
    cd /usr/local
    wget --no-check-certificate https://archive.apache.org/dist/flink/flink-1.16.3/flink-1.16.3-bin-scala_2.12.tgz
    ```

    >![](public_sys-resources/icon-note.gif) **说明：** 
    >flink-1.16.3-bin-scala\_2.12.tgz为Flink软件包名称，如果使用的是其他版本的Flink，请根据实际情况修改。

2. 到`/usr/local`目录解压flink-1.16.3-bin-scala\_2.12.tgz，建立软链接，便于后期版本更换。

    ```bash
    tar -zxvf flink-1.16.3-bin-scala_2.12.tgz
    chown -R root:root flink-1.16.3
    ln -s flink-1.16.3 flink
    ```

    >![](public_sys-resources/icon-note.gif) **说明：** 
    >flink-1.16.3为Flink软件目录名称，如果使用的是其他版本的Flink，请根据实际情况修改。

3. 配置Flink的masters和workers文件。
    1. 打开`/usr/local/flink/conf/masters`文件。

        ```bash
        vi /usr/local/flink/conf/masters
        ```

    2. 按`i`进入编辑模式，将masters内容修改为容器flink\_jm\_8c32g的容器ID:8081，例如：

        ```bash
        4a376b30106b:8081
        ```

    3. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。
    4. 打开`/usr/local/flink/conf/workers`文件。

        ```bash
        vi /usr/local/flink/conf/workers
        ```

    5. 按`i`进入编辑模式，将workers内容修改为flink\_tm1\_8c32g、flink\_tm2\_8c32g容器的容器ID，。以下示例中，每个TaskManager容器的标识各写4行，启动集群后每个容器运行4个TaskManager进程，共8个。

        ```bash
        c3ddf10d0353
        c3ddf10d0353
        c3ddf10d0353
        c3ddf10d0353
        c3bbdbcc1ae1
        c3bbdbcc1ae1
        c3bbdbcc1ae1
        c3bbdbcc1ae1
        ```

    6. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。
    7. 打开`/usr/local/flink/conf/flink-conf.yaml`文件。

        ```bash
        vi /usr/local/flink/conf/flink-conf.yaml
        ```

    8. 按`i`进入编辑模式，替换为如下配置，并将jobmanager.rpc.address修改为容器flink\_jm\_8c32g的容器ID，示例作业所需的slot数不能超过可用slot总数，例如：

        ```bash
        jobmanager.rpc.address: 4a376b30106b
        jobmanager.rpc.port: 6123
        jobmanager.memory.process.size: 8G
        taskmanager.memory.process.size: 8G
        taskmanager.numberOfTaskSlots: 2
        parallelism.default: 16
        rest.port: 8081
        rest.bind-port: 8081
        io.tmp.dirs: /tmp
        #pipeline.operator-chaining: true
        #execution.runtime-mode: STREAMING
        #jobmanager.execution.failover-strategy: region
        #table.optimizer.agg-phase-strategy: ONE_PHASE
        #pipeline.object-reuse: true
        #==============================================================================
        # JVM
        #==============================================================================
        # JVM options for GC
        #env.java.opts: -verbose:gc -XX:NewRatio=3 -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:ParallelGCThreads=4
        ```

    9. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。

#### 安装Nexmark<a name="ZH-CN_TOPIC_0000002549064707"></a>

安装和配置Nexmark，用于验证和测试Flink。

1. 下载nexmark-flink.tgz到物理机`/opt`目录中并解压。

    ```bash
    cd /opt
    wget --no-check-certificate https://github.com/nexmark/nexmark/releases/download/v0.2.0/nexmark-flink.tgz
    tar xzf nexmark-flink.tgz
    mv nexmark-flink nexmark
    chown -R root:root nexmark
    ```

2. 修改Nexmark配置文件`/opt/nexmark/conf/nexmark.yaml`。
    1. 打开文件。

        ```bash
        vi /opt/nexmark/conf/nexmark.yaml
        ```

    2. 按`i`进入编辑模式，将文件内容替换为如下，并修改nexmark.metric.reporter.host为flink\_jm\_8c32g容器的ID。

        ```bash
        ################################################################################
        #  Licensed to the Apache Software Foundation (ASF) under one
        #  or more contributor license agreements.  See the NOTICE file
        #  distributed with this work for additional information
        #  regarding copyright ownership.  The ASF licenses this file
        #  to you under the Apache License, Version 2.0 (the
        #  "License"); you may not use this file except in compliance
        #  with the License.  You may obtain a copy of the License at
        #
        #      https://www.apache.org/licenses/LICENSE-2.0
        #
        #  Unless required by applicable law or agreed to in writing, software
        #  distributed under the License is distributed on an "AS IS" BASIS,
        #  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
        #  See the License for the specific language governing permissions and
        # limitations under the License.
        ################################################################################
        
        #==============================================================================
        # Rest & web frontend
        #==============================================================================
        
        # The metric reporter server host.
        nexmark.metric.reporter.host: 4a376b30106b
        # The metric reporter server port.
        nexmark.metric.reporter.port: 9098
        
        #==============================================================================
        # Benchmark workload configuration (events.num)
        #==============================================================================
        
        nexmark.workload.suite.100m.events.num: 50000000
        nexmark.workload.suite.100m.tps: 10000000
        nexmark.workload.suite.100m.queries: "q0,q1,q2,q3,q4,q5,q7,q8,q9,q10,q11,q12,q13,q14,q15,q16,q17,q18,q19,q20,q21,q22"
        nexmark.workload.suite.100m.queries.cep: "q0,q1,q2,q3"
        nexmark.workload.suite.100m.warmup.duration: 120s
        nexmark.workload.suite.100m.warmup.events.num: 50000000
        nexmark.workload.suite.100m.warmup.tps: 10000000
        
        #==============================================================================
        # Benchmark workload configuration (tps, legacy mode)
        # Without events.num and with monitor.duration
        # NOTE: The numerical value of TPS is unstable
        #==============================================================================
        
        # When to monitor the metrics, default 3min after job is started
        # nexmark.metric.monitor.delay: 3min
        # How long to monitor the metrics, default 3min, i.e. monitor from 3min to 6min after job is started
        # nexmark.metric.monitor.duration: 3min
        
        # nexmark.workload.suite.10m.tps: 10000000
        # nexmark.workload.suite.10m.queries: "q0,q1,q2,q3,q4,q5,q7,q8,q9,q10,q11,q12,q13,q14,q15,q16,q17,q18,q19,q20,q21,q22"
        
        #==============================================================================
        # Workload for data generation
        #==============================================================================
        
        nexmark.workload.suite.datagen.tps: 1000000
        nexmark.workload.suite.datagen.queries: "insert_kafka"
        nexmark.workload.suite.datagen.queries.cep: "insert_kafka"
        
        #==============================================================================
        # Flink REST
        #==============================================================================
        
        flink.rest.address: 4a376b30106b
        flink.rest.port: 8081
        
        #==============================================================================
        # Kafka config
        #==============================================================================
        
        # kafka.bootstrap.servers: ***:9092
        ```

    3. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。

#### 安装Python<a name="ZH-CN_TOPIC_0000002517344926"></a>

在JobManager所在容器内安装Python相关依赖。以下RPM包提供setuptools，执行前请使用`python3 --version`确认Python 3已安装。如果后续工具要求使用`python`命令，并且该路径尚不存在，可创建指向`python3`的链接。以下为本文示例容器的进入命令，请将容器名替换为实际名称。

```bash
docker exec -it flink_jm_8c32g /bin/bash
```

进入容器后执行以下命令。

```bash
wget --no-check-certificate https://repo.openeuler.org/openEuler-preview/openEuler-22.03-LTS-SP4-HP-preview/OS/aarch64/Packages/python3-setuptools-59.4.0-5.oe2203sp4.noarch.rpm
rpm -ivh python3-setuptools-59.4.0-5.oe2203sp4.noarch.rpm --nodeps
if [ ! -e /usr/bin/python ] && [ ! -L /usr/bin/python ]; then
    ln -s /usr/bin/python3 /usr/bin/python
fi
```

#### 安装yaml-cpp<a name="ZH-CN_TOPIC_0000002548944719"></a>

在JobManager所在容器内通过RPM包安装yaml-cpp。以下为本文示例容器的进入命令，请将容器名替换为实际名称。

```bash
docker exec -it flink_jm_8c32g /bin/bash
```

进入容器后执行以下命令。

```bash
wget --no-check-certificate https://repo.openeuler.org/openEuler-preview/openEuler-22.03-LTS-SP4-HP-preview/OS/aarch64/Packages/yaml-cpp-0.6.3-2.oe2203sp4.aarch64.rpm
rpm -ivh yaml-cpp-0.6.3-2.oe2203sp4.aarch64.rpm
```

#### 安装必要依赖<a name="ZH-CN_TOPIC_0000002517344930"></a>

安装运行时依赖的其他软件包。

1. 在物理机运行以下命令，安装JSON依赖包。

    ```bash
    wget -P /usr/local/flink/lib/ https://repo.maven.apache.org/maven2/org/json/json/20240303/json-20240303.jar
    ```

2. 在物理机运行以下命令，安装Gson依赖包。

    ```bash
    wget -P /usr/local/flink/lib/ https://repo.maven.apache.org/maven2/com/google/code/gson/gson/2.11.0/gson-2.11.0.jar
    ```

3. 安装其他依赖包。
    1. 请参见[**表 3** 软件获取列表](#软件获取列表)获取依赖包Dependency_library_OmniStream.zip，解压到`/opt`路径。

        ```bash
        # 在物理机上进入保存Dependency_library_OmniStream.zip的目录后执行。
        unzip Dependency_library_OmniStream.zip -d /opt
        mkdir -p /opt/Dependency_library
        cp -r /opt/Dependency_library_Default/. /opt/Dependency_library/
        chmod -R 550 /opt/Dependency_library/*
        ```

### 安装OmniStream<a name="ZH-CN_TOPIC_0000002549064711"></a>

在Flink独立部署模式中，可以通过安装预先编译好的OmniStream Flink Native化二进制包，将其以插件的形式集成到Flink中。

1. 在物理机上创建目录`/usr/local/OmniStream`，用于存放OmniStream Flink Native化的二进制文件。

    将从[**表 3** 软件获取列表](#软件获取列表)中获取的BoostKit-omniruntime-omnistream-{version}.zip安装包放在当前目录并解压，再将解压出的`openEuler22.03_JDK17/OmniStream_Default`目录中的文件复制到`/usr/local/OmniStream`。{version}为实际下载的版本号，下同。

    ```bash
    unzip BoostKit-omniruntime-omnistream-*.zip
    mkdir -p /usr/local/OmniStream
    cp -r openEuler22.03_JDK17/OmniStream_Default/* /usr/local/OmniStream/
    chmod -R 550 /usr/local/OmniStream/*
    ```

2. <a name="zh-cn_topic_0000002263584129_li146334222212"></a>查看解压文件。

    ```bash
    cd /usr/local/OmniStream/
    ls
    ```

    解压二进制包后主要得到如下JAR包、so文件和基础库、头文件目录include。

    ```bash
    boostkit-omniadaptor-flink-1.5.0.jar
    libboostkit-omnistream.so.1.5.0
    libboundscheck.so
    libboostkit-omniop-codegen-2.2.0-aarch64.so
    libboostkit-omniop-operator-2.2.0-aarch64.so
    libboostkit-omniop-vector-2.2.0-aarch64.so
    libre2.so.11
    libbasictypes
    include
    ```

3. 编辑Flink的配置文件 `/usr/local/flink/bin/config.sh`。<a id="editconfigsh"></a>
    1. 打开文件。

        ```bash
        vi /usr/local/flink/bin/config.sh
        ```

    2. 按`i`进入编辑模式，找到constructFlinkClassPath\(\)函数，注释掉原有的echo行，新增PATCH变量指向OmniStream插件JAR包，并修改echo将该JAR包加入类路径前置。

        ```bash
        # echo "$FLINK_CLASSPATH""$FLINK_DIST"
        # 使用实际安装包中的JAR文件名，以下以1.5.0为例。
        PATCH=/usr/local/OmniStream/boostkit-omniadaptor-flink-1.5.0.jar
        echo $PATCH:"$FLINK_CLASSPATH""$FLINK_DIST"
        ```

        修改后的配置文件如下图。

        ![修改后的config.sh片段：新增PATCH变量指向boostkit-omniadaptor-flink JAR包并置于类路径最前](figures/zh-cn_image_0000002517504848.png)

    3. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。

4. 编辑Flink的配置文件 `/usr/local/flink/conf/flink-conf.yaml`。<a id="editconfigyaml"></a>
    1. 打开文件。

        ```bash
        vi /usr/local/flink/conf/flink-conf.yaml
        ```

    2. 按`i`进入编辑模式，添加libboostkit-omnistream.so.1.5.0文件所在的路径到env.java.opts中，即[2](#zh-cn_topic_0000002263584129_li146334222212)中解压后so文件所在的目录。

        ```bash
        env.java.opts: -Djava.library.path=/usr/local/OmniStream/ --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.io=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.util.concurrent=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.net=ALL-UNNAMED --add-opens java.base/sun.security.ssl=ALL-UNNAMED --add-exports java.base/sun.net.dns=ALL-UNNAMED --add-exports java.base/sun.net.util=ALL-UNNAMED --add-opens java.base/java.lang.invoke=ALL-UNNAMED --add-opens java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/java.math=ALL-UNNAMED --add-opens java.base/java.text=ALL-UNNAMED --add-opens java.base/java.time=ALL-UNNAMED
        ```

        >![](public_sys-resources/icon-notice.gif) **须知：**
        >
        >该配置必须位于同一个物理行中，不能将`--add-opens`或`--add-exports`参数拆分为多行，否则Flink 1.16.3只会读取第一行，后续参数不生效。

    3. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。

### 安装UDF翻译工具（可选）<a name="ZH-CN_TOPIC_0000002517504824"></a>

#### 安装UDF翻译工具RPM包<a name="section5466185845817"></a>

1. 从[**表 3** 软件获取列表](#软件获取列表)中获取UDF翻译工具的RPM包，将RPM包上传至物理机的`/opt`目录。
2. 在物理机执行以下命令，将RPM包复制到JobManager容器。进入容器后安装该RPM包。

    ```bash
    docker cp /opt/UNT-1.0-35.noarch.rpm flink_jm_8c32g:/opt/
    docker exec -it flink_jm_8c32g /bin/bash
    ```

    在容器内执行以下命令。

    ```bash
    rpm -ivh /opt/UNT-1.0-35.noarch.rpm
    ```

    命令执行完成后会自动创建`/opt/udf-trans-opt`目录。

    >![](public_sys-resources/icon-note.gif) **说明：** 
    >如果没有创建`/opt/udf-trans-opt`目录，请执行以下命令手动创建。
    >
    >```bash
    >mkdir /opt/udf-trans-opt
    >```

3. 将[安装OmniStream](#安装omnistream)中安装后的基础库目录复制到`/opt/udf-trans-opt`。

    ```bash
    docker cp /usr/local/OmniStream/libbasictypes flink_jm_8c32g:/opt/udf-trans-opt
    ```

#### 安装UDF依赖<a name="section1041811513598"></a>

1. 在物理机上传并解压KACC\_JSON。

    从[**表 3** 软件获取列表](#软件获取列表)中获取BoostKit-kaccjson\_1.1.0.zip，上传该压缩包至物理机的`/opt`目录，并解压。

    ```bash
    cd /opt/
    unzip BoostKit-kaccjson_1.1.0.zip
    ```

2. 将KACC\_JSON头文件和静态库复制到flink\_jm\_8c32g容器中的UDF翻译工具路径`/opt/udf-trans-opt/libbasictypes`。

    ```bash
    docker exec flink_jm_8c32g mkdir -p /opt/udf-trans-opt/libbasictypes/include 
    docker exec flink_jm_8c32g mkdir -p /opt/udf-trans-opt/libbasictypes/lib
    docker cp include/kacc_json flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
    docker cp include/kacc_gson_shell flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
    docker cp libkaccgson.a flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/lib/
    ```

3. 下载KSL并解压安装。
    1. 从[**表 3** 软件获取列表](#软件获取列表)获取BoostKit-ksl\_2.5.1.zip，上传该压缩包至物理机的`/opt`目录，解压并复制RPM包到flink\_jm\_8c32g容器中。

        ```bash
        cd /opt
        unzip BoostKit-ksl_2.5.1.zip
        docker cp boostkit-ksl-2.5.1-1.aarch64.rpm flink_jm_8c32g:/opt/udf-trans-opt/
        ```

    2. 进入flink\_jm\_8c32g容器并安装KSL的RPM包。

        ```bash
        docker exec -it flink_jm_8c32g bash
        cd /opt/udf-trans-opt/
        rpm -ivh boostkit-ksl-2.5.1-1.aarch64.rpm
        ```

4. 在物理机准备OmniStream依赖头文件，并将所需文件复制到JobManager容器。
    1. 将依赖头文件拷贝到flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/目录下。

        ```bash
        docker cp /usr/local/OmniStream/libbasictypes/OmniStream flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
        docker cp /usr/local/OmniStream/libbasictypes/include/core flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
        docker cp /usr/local/OmniStream/libbasictypes/include/runtime flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
        docker cp /usr/local/OmniStream/libbasictypes/include/streaming flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
        docker cp /usr/local/OmniStream/libbasictypes/include/table flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
        docker cp /usr/local/OmniStream/libbasictypes/include/third_party flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
        ```

    2. 安装jemalloc。
        1. 下载[jemalloc-5.3.0.tar.gz](https://github.com/jemalloc/jemalloc/archive/refs/tags/5.3.0.tar.gz)，并上传到物理机的`/opt/omni-operator/`目录。如目录不存在，请先创建。

           ```bash
           mkdir -p /opt/omni-operator/
           cd /opt/omni-operator/
           tar zxvf jemalloc-5.3.0.tar.gz
           mv jemalloc-5.3.0 jemalloc
           ```

           >![](public_sys-resources/icon-note.gif) **说明：**
           >`/opt/omni-operator/jemalloc`目录用户可自行定义。

        2. 进入`jemalloc`目录，运行脚本并安装。执行前，在物理机使用`command -v autoconf make gcc`检查构建工具。预期每个命令都返回可执行文件路径。缺少工具时，请从与宿主机匹配的软件源安装后再继续。

            ```bash
            cd jemalloc
            ./autogen.sh --disable-initial-exec-tls
            make -j2
            ```

        3. 拷贝`/opt/omni-operator/jemalloc/lib/libjemalloc.so.2`到`/opt/omni-operator/lib`目录下。

         ```bash
         mkdir -p /opt/omni-operator/lib/
         cp /opt/omni-operator/jemalloc/lib/libjemalloc.so.2 /opt/omni-operator/lib/
         ```

    3. 复制jemalloc.h到容器UDF工具的头文件引用目录中。

        ```bash
        docker cp /opt/omni-operator/jemalloc/include/jemalloc/jemalloc.h flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
        ```

    4. 下载OmniOperator，将OmniOperator源码全部拷贝到容器UDF工具的头文件引用目录中。

       ```bash
       mkdir -p /usr/local/OmniStream/depend/
       cd /usr/local/OmniStream/depend/
       git clone https://atomgit.com/openeuler/OmniOperator.git -b master
       mv OmniOperator OmniOperatorJIT 
       docker cp /usr/local/OmniStream/depend/OmniOperatorJIT flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
       ```

    5. 下载xxHash，将xxhash.h拷贝到UDF工具的头文件引用目录中。

        ```bash
        cd /usr/local/OmniStream/depend/
        git clone https://github.com/Cyan4973/xxHash.git
        cd xxHash && git checkout tags/v0.8.2
        docker cp /usr/local/OmniStream/depend/xxHash/xxhash.h flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
        ```

    6. 下载nlohmann json，将本地代码中的include/nlohmann目录拷贝到容器UDF工具的头文件引用目录中。

        ```bash
        cd /usr/local/OmniStream/depend/
        git clone https://github.com/nlohmann/json.git -b v3.11.3
        docker cp /usr/local/OmniStream/depend/json/include/nlohmann flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/
        ```

5. 安装libboundscheck头文件`/opt/udf-trans-opt/libbasictypes`。
    1. 进入flink\_jm\_8c32g容器创建目录`/opt/udf-trans-opt/libbasictypes/include/libboundscheck`并退出容器。

        ```bash
        docker exec -it flink_jm_8c32g bash
        mkdir -p /opt/udf-trans-opt/libbasictypes/include/libboundscheck/
        exit
        ```

    2. 将[安装OmniStream](#安装omnistream)步骤中安装后的include复制到flink\_jm\_8c32g容器的`/opt/udf-trans-opt/libbasictypes/include/libboundscheck`目录。

        ```bash
        docker cp /usr/local/OmniStream/include flink_jm_8c32g:/opt/udf-trans-opt/libbasictypes/include/libboundscheck
        ```

### 安装AI4C<a name="ZH-CN_TOPIC_0000002517344924"></a>

从[**表 3** 软件获取列表](#软件获取列表)中获取依赖包AI4C-1.0.4-8.aarch64.rpm，先将RPM包下载到物理机，并在包所在目录执行复制命令。随后进入JobManager容器，在容器的`/opt`目录安装。

```bash
docker cp AI4C-1.0.4-8.aarch64.rpm flink_jm_8c32g:/opt
docker exec -it flink_jm_8c32g bash
cd /opt
rpm -ivh --nodeps AI4C-1.0.4-8.aarch64.rpm
```

### 容器化部署<a name="ZH-CN_TOPIC_0000002549064715"></a>

在物理机完成软件安装后，通过下面的命令将Nexmark、JDK、Flink、第三方依赖和OmniStream目录复制到各容器，再在各容器内配置环境变量。

1. 将Nexmark、JDK、Flink、第三方依赖、OmniStream目录复制到所有容器内。

    ```bash
    docker cp /opt/nexmark flink_jm_8c32g:/usr/local/
    docker cp /usr/local/flink-1.16.3 flink_jm_8c32g:/usr/local/
    docker cp /usr/local/bisheng-jdk-17.0.18 flink_jm_8c32g:/usr/local/
    docker cp /opt/Dependency_library/Dependency_library_Default flink_jm_8c32g:/opt/Dependency_library
    docker cp /usr/local/OmniStream flink_jm_8c32g:/usr/local/
    
    docker cp /opt/nexmark flink_tm1_8c32g:/usr/local/
    docker cp /usr/local/flink-1.16.3 flink_tm1_8c32g:/usr/local/
    docker cp /usr/local/bisheng-jdk-17.0.18 flink_tm1_8c32g:/usr/local/
    docker cp /opt/Dependency_library/Dependency_library_Default flink_tm1_8c32g:/opt/Dependency_library
    docker cp /usr/local/OmniStream flink_tm1_8c32g:/usr/local/
    
    docker cp /opt/nexmark flink_tm2_8c32g:/usr/local/
    docker cp /usr/local/flink-1.16.3 flink_tm2_8c32g:/usr/local/
    docker cp /usr/local/bisheng-jdk-17.0.18 flink_tm2_8c32g:/usr/local/
    docker cp /opt/Dependency_library/Dependency_library_Default flink_tm2_8c32g:/opt/Dependency_library
    docker cp /usr/local/OmniStream flink_tm2_8c32g:/usr/local/
    ```

2. 分别进入每个容器，并在每个容器内执行步骤[3](#zh-cn_topic_0000002263664073_li8865185893116)。

    ```bash
    docker exec -it flink_jm_8c32g /bin/bash
    docker exec -it flink_tm1_8c32g /bin/bash
    docker exec -it flink_tm2_8c32g /bin/bash
    ```

3. <a name="zh-cn_topic_0000002263664073_li8865185893116"></a>在每个容器内设置Flink、JDK、Nexmark和OmniStream的环境变量。
    1. 打开`/etc/profile`文件。

        ```bash
        vi /etc/profile
        ```

    2. 按`i`进入编辑模式，添加如下内容。

        ```bash
        export JAVA_HOME=/usr/local/bisheng-jdk-17.0.18
        export PATH=$JAVA_HOME/bin:$PATH
        export FLINK_HOME=/usr/local/flink-1.16.3
        export PATH=$FLINK_HOME/bin:$PATH
        export NEXMARK=/usr/local/nexmark
        export PATH=$NEXMARK/bin:$PATH
        export LD_PRELOAD=/opt/Dependency_library/libjemalloc.so.2:$LD_PRELOAD
        export LD_LIBRARY_PATH=/usr/local/OmniStream:/opt/Dependency_library/:$JAVA_HOME/lib:$LD_LIBRARY_PATH
        ```

    3. 按`Esc`键，输入 **:wq!**，按`Enter`保存并退出编辑。
    4. 使环境变量生效。

        ```bash
        source /etc/profile
        ```

    5. 确认环境变量已生效。

        ```bash
        java -version
        echo $FLINK_HOME
        echo $LD_LIBRARY_PATH
        ```

        `java -version`显示17.0.18版本信息，`echo $FLINK_HOME`输出`/usr/local/flink-1.16.3`，`echo $LD_LIBRARY_PATH`的输出包含`/usr/local/OmniStream`，表示环境变量已生效。

    6. 退出容器。

        ```bash
        exit
        ```

| 文档版本 | 发布日期 | 修改说明 |
| --- | --- | --- |
| 01 | 2026-09-30 | 第一次正式发布。 |
