# 编译指南

本文档介绍OmniStream在openEuler操作系统上的编译流程，涵盖依赖组件、搭建编译环境、OmniStream编译与单元测试。本文档适用于需要在openEuler环境编译OmniStream的开发人员。

>![须知](public_sys-resources/icon-notice.gif) **须知：**
>本文档仅适用于openEuler操作系统。

## 依赖组件

<a name="table12473143919118"></a>
<table><thead align="left"><tr id="row154733396114"><th class="cellrowborder" valign="top" width="50%" id="mcps1.1.3.1.1"><p id="p5473143971116"><a name="p5473143971116"></a><a name="p5473143971116"></a>软件</p>
</th>
<th class="cellrowborder" valign="top" width="50%" id="mcps1.1.3.1.2"><p id="p1947393921119"><a name="p1947393921119"></a><a name="p1947393921119"></a>版本</p>
</th>
</tr>
</thead>
<tbody><tr id="row547315397112"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p11473139161116"><a name="p11473139161116"></a><a name="p11473139161116"></a>GCC</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p1447333916113"><a name="p1447333916113"></a><a name="p1447333916113"></a>10.3.1</p>
</td>
</tr>
<tr id="row19473939121120"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p847363915116"><a name="p847363915116"></a><a name="p847363915116"></a>CMake</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p15473239131119"><a name="p15473239131119"></a><a name="p15473239131119"></a>3.22.0</p>
</td>
</tr>
<tr id="row9474193915114"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p1247463911110"><a name="p1247463911110"></a><a name="p1247463911110"></a>JDK</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p1347433931113"><a name="p1347433931113"></a><a name="p1347433931113"></a>17.0.18</p>
</td>
</tr>
<tr id="row647473913118"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p3474153914116"><a name="p3474153914116"></a><a name="p3474153914116"></a>zlib</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p2474143961111"><a name="p2474143961111"></a><a name="p2474143961111"></a>1.2.8</p>
</td>
</tr>
<tr id="row12474183911120"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p19474173917114"><a name="p19474173917114"></a><a name="p19474173917114"></a>LLVM</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p9474143931119"><a name="p9474143931119"></a><a name="p9474143931119"></a>15</p>
</td>
</tr>
<tr id="row114741039161113"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p447410393119"><a name="p447410393119"></a><a name="p447410393119"></a>googletest</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p447433981120"><a name="p447433981120"></a><a name="p447433981120"></a>1.11.0</p>
</td>
</tr>
<tr id="row17474173911111"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p104741239191112"><a name="p104741239191112"></a><a name="p104741239191112"></a>jemalloc</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p18474183919116"><a name="p18474183919116"></a><a name="p18474183919116"></a>5.3.0</p>
</td>
</tr>
<tr id="row1474163919111"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p8474039101118"><a name="p8474039101118"></a><a name="p8474039101118"></a>nlohmann json</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p3474739121110"><a name="p3474739121110"></a><a name="p3474739121110"></a>3.11.3</p>
</td>
</tr>
<tr id="row4474639131117"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p647453931110"><a name="p647453931110"></a><a name="p647453931110"></a><a href="https://gitee.com/openeuler/libboundscheck.git">libboundscheck</a></p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p147415395116"><a name="p147415395116"></a><a name="p147415395116"></a>1.1.16</p>
</td>
</tr>
<tr id="row124741539151110"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p9474153919114"><a name="p9474153919114"></a><a name="p9474153919114"></a>OmniOperator</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p18474113921117"><a name="p18474113921117"></a><a name="p18474113921117"></a>20250630</p>
</td>
</tr>
<tr id="row547413394112"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p16474203916115"><a name="p16474203916115"></a><a name="p16474203916115"></a>snappy</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p1747443961114"><a name="p1747443961114"></a><a name="p1747443961114"></a>1.1.10</p>
</td>
</tr>
<tr id="row3474139111116"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p94749399115"><a name="p94749399115"></a><a name="p94749399115"></a><a href="https://gitee.com/mirrors/rocksdb.git">rocksdb</a></p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p174741339121113"><a name="p174741339121113"></a><a name="p174741339121113"></a>8.11.4</p>
</td>
</tr>
<tr id="row154740392119"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p104741439191118"><a name="p104741439191118"></a><a name="p104741439191118"></a>BoostKit-kaccjson</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p1147423916119"><a name="p1147423916119"></a><a name="p1147423916119"></a>1.1.0</p>
</td>
</tr>
<tr id="row1147418391119"><td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.1 "><p id="p847513911117"><a name="p847513911117"></a><a name="p847513911117"></a>BoostKit-ksl</p>
</td>
<td class="cellrowborder" valign="top" width="50%" headers="mcps1.1.3.1.2 "><p id="p64751439141116"><a name="p64751439141116"></a><a name="p64751439141116"></a>2.5.1</p>
</td>
</tr>
<tr><td><p><a href="https://gitee.com/mirrors/re2.git">RE2</a></p></td><td><p>2024-07-02</p></td></tr>
<tr><td><p><a href="https://github.com/Cyan4973/xxHash.git">xxHash</a></p></td><td><p>0.8.2</p></td></tr>
<tr><td><p><a href="https://gitee.com/mirrors/librdkafka.git">librdkafka</a></p></td><td><p>2.6.1</p></td></tr>
<tr><td><p>OmniRuntime</p></td><td><p>1.3.0</p></td></tr>
</tbody>
</table>

表中带链接的组件可通过链接获取对应源码，其余组件的获取方式如下：

- GCC、CMake：由编译环境镜像通过系统软件源安装；JDK由install-dependencies.sh下载并安装。
- BoostKit-ksl（正则加速库）、BoostKit-kaccjson（C++版JSON实现，UDF翻译工具中使用其替换Gson）：由[install-dependencies.sh](../../dockerfiles/scripts/install-dependencies.sh)从鲲鹏社区软件包仓库下载后安装。
- OmniOperator：由install-dependencies.sh从[OmniOperator仓库](https://gitcode.com/openeuler/OmniOperator)克隆源码后编译安装，其编译产物同时提供OmniRuntime的头文件和库文件。
- LLVM、googletest（C++单元测试框架）、jemalloc（内存分配器）、nlohmann json（JSON解析库）、snappy（压缩库）、rocksdb（嵌入式存储引擎）、xxHash（非加密哈希算法库）、libboundscheck（C安全函数库）：由install-dependencies.sh克隆源码后编译安装。

## 搭建编译环境

仓内脚本[build-compile-env-image.sh](../../dockerfiles/scripts/build-compile-env-image.sh)使用[Dockerfile](../../dockerfiles/Dockerfile)和[install-dependencies.sh](../../dockerfiles/scripts/install-dependencies.sh)构建编译环境镜像。脚本用法可通过`dockerfiles/scripts/build-compile-env-image.sh --help`查看。执行该脚本前，请确认宿主机已安装Docker且磁盘空间充足。

以openEuler-22.03-lts-sp4操作系统为例，使用方式如下：

1. 执行脚本，构建容器镜像。

    ```bash
    bash dockerfiles/scripts/build-compile-env-image.sh openeuler-22.03-lts-sp4 aarch64
    ```

    第一个参数指定操作系统，支持`openeuler-22.03-lts-sp4`和`openeuler-24.03-lts-sp4`。第二个参数指定CPU架构，当前脚本支持`aarch64`。如需通过代理下载依赖，可追加`--proxy <url>`选项，例如`--proxy http://proxy.example.com:8080`。
    
    脚本执行完毕后（耗时约1小时），镜像会被加载到宿主机中，默认镜像Tag为`omnistream-compile-env:openeuler-22.03-lts-sp4-aarch64-<date>`，
    其中`<date>`为镜像构建的当天日期，比如`20260909`。可执行`docker images | grep omnistream-compile-env`查看已加载镜像的完整Tag。

2. 基于容器镜像启动编译环境。将下列`IMAGE_TAG`的示例值替换为上一步查到的实际Tag。

    ```bash
    CONTAINER_NAME=omnistream-compile-env
    IMAGE_TAG=openeuler-22.03-lts-sp4-aarch64-20260909
    docker run -itd \
      --name ${CONTAINER_NAME} \
      --hostname ${CONTAINER_NAME} \
      "omnistream-compile-env:${IMAGE_TAG}"
    ```
   
## 编译OmniStream

1. 进入容器环境。
    
    ```bash
    docker exec -it omnistream-compile-env bash --login
    ```
   
2. 在容器中下载OmniStream并编译。

    ```bash
    mkdir -p /opt/buildtools && cd /opt/buildtools
    #下载OmniStream源码
    git clone https://gitcode.com/openeuler/OmniStream.git
    cd /opt/buildtools/OmniStream
    #指定用户目录，避免CMake缓存写入容器默认HOME
    export HOME=/opt/buildtools
    cmake -S cpp -B cpp/build -G Ninja -DCMAKE_BUILD_TYPE=Release
    cmake --build cpp/build --parallel 32 # 32为并行编译任务数，可按机器CPU核数调整
    ```

构建成功时，`cmake --build`以状态码0退出，构建目录为`cpp/build`。可在该目录查找生成的库和测试程序。以下为构建回显。

![OmniStream编译结果](figures/compile-guide/build-result.png)

编译完成后，主产物`libboostkit-omnistream.so`生成在`cpp/build/jni/`目录下（文件名带版本号，如`libboostkit-omnistream.so.1.5.0`），UDF相关动态库生成在`cpp/build/libs/`目录下。

## 单元测试

完成上述编译后，运行单元测试。

1. 进入单元测试目录并执行测试程序。

    ```bash
    cd /opt/buildtools/OmniStream/cpp/build/test
    ./tneltest
    ```

结果如下：

![在容器内执行tneltest后终端回显的单元测试结果，显示各测试用例的通过情况](figures/compile-guide/unit-test-result.png)

## 修订记录

| 文档版本 | 发布日期 | 修改说明 |
| --- | --- | --- |
| 01 | 2026-12-30 | 第一次正式发布。 |
