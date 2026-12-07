# 编译镜像制作说明

OmniStream / OmniOperator 的源码编译镜像采用**三层制作**：每一层的产物是下一层的基础镜像。
分层的目的不是省磁盘，而是把"变更频率"和"重建成本"绑定在一起——日常变更几乎都落在第三层，
只需要重建第三层（分钟级），不必重跑前两层的数小时编译。

流水线上的镜像由华为云 CodeArts 的「制作镜像并推送到 SWR 仓库」插件构建并推送。
本地不需要登录也不需要推送：本地构建的目的是复现同一套编译环境，镜像留在本机自用。
本文给出与该插件调用方式完全等价的本地 `docker build` 命令（见 §5）。

---

## 1. 三层职责

| 层 | Dockerfile | 调用的开关 | 装什么 | 产物 tag |
| --- | --- | --- | --- | --- |
| 第一层 | `Dockerfile_01` | `--install-base-pkgs`<br>`--install-all-tools` | 换 repo 源；系统工具包 `base_pkgs`（gcc/cmake/make/git/ninja/ccache/perf…）；构建工具 `supported_tools`（bisheng-jdk-17.0.18、bisheng-jdk-8u342、cmake-3.28.2、maven-3.9.9、llvm-15.0.4、lcov） | `:omnistream_arm_01` |
| 第二层 | `Dockerfile_02` | `--install-all-libs` | 开源依赖 `supported_libs`（googletest、jemalloc、nlohmann-json、snappy、rocksdb、xxhash、libboundscheck、abseil-cpp、re2、rapidjson、librdkafka、flink、nexmark） | `:omnistream_arm_02` |
| 第三层 | `Dockerfile_03` | `--setup maven`<br>`--install-all-operator-libs` | OmniOperator（Adaptor）特有依赖 `supported_operator_libs`（operator-pkgs、protobuf-3.21.9、zlib、zlib-ng、lz4、zstd、cyrus-sasl、jsoncpp、arrow-11.0.0、orc-1.7.4、hadoop-3.2.0、fmt、folly），并接入 Jenkins agent | `:omnistream_arm_03` |

`:omnistream_arm_03` 既是编译镜像，也是 CI 执行机镜像（`ENTRYPOINT ["jenkins-agent"]`），
`.gitcode/workflows/` 下的 `docker_img*` 参数默认值就是它。

**新依赖一律先加在第三层。** 步骤：

1. 在 `scripts/install_operator_dependencies.sh` 里写 `install_<目标>` 函数（名字里的 `.`/`-` 会被换成 `_`）；
2. 把目标名按**依赖顺序**插入 `install-dependencies.sh` 的 `supported_operator_libs` 数组；
3. 需要系统包时加到 `install_operator_pkgs()` 的 `yum install` 行（它在数组第一位，先于所有源码编译执行）；
4. 只重建第三层镜像即可。

改动若落在第一、二层（例如换 JDK、换 rocksdb 版本），下游三层都要按顺序重建。

## 2. 一键式构建

`Dockerfile_arm_all` 把上面五个开关串在同一条 `RUN` 里，从官方基础镜像一次成型：

```text
--install-base-pkgs → --install-all-tools → --install-all-libs
→ export JAVA_HOME/MAVEN_HOME/PATH → --setup maven → --install-all-operator-libs → rm -rf build_cache
```

- 优点：一条命令，不需要中间的 `omnistream_arm_01/02` 镜像存在，适合从零拉起或做基线验证。
- 缺点：单个 `RUN` 无层缓存，任何一个目标失败都要从头重跑整条链（数小时量级）；日常迭代不要用。
- 22.03 与 24.03 的开关序列一致，`--setup maven` 都在 operator 依赖之前——`setup_maven()` 写的是
  `/opt/buildtools/apache-maven-3.9.9/conf/settings.xml`，hadoop 那步的 `mvn` 必须等它就位。
- 末了那条 `rm -rf "/root/build_cache/"` 清的是 `settings.xml` 里 `localRepository` 指过去的
  mvn 缓存（上千个 jar），必须和构建动作在**同一条 `RUN`** 里：拆成单独的 `RUN`，层已提交，删掉的只是
  下一层的视图，镜像体积不会变小。
- `${user.home}` 只在 Maven 侧成立：它是 Maven 对 `settings.xml` 内容做的插值，构建期跑 mvn 的是 root，
  展开成 `/root`，所以清理那行写的是 shell 变量 `${HOME:-/root}`。同样的字面量一旦落到 `RUN` 里、或落到
  未加引号的 heredoc（`<< EOF`）中，shell 会抢先按自己的语法解析并报 `bad substitution`——`user.home`
  不是合法的 shell 变量名。`setup_maven()` 因此用 `<< 'EOF'` 关闭展开。

### 2.1 Maven 镜像仓库何时才生效

`--setup maven` 只改工具链 Maven 自己的全局配置，而 Maven 读哪个全局配置取决于**命中的是哪个
`mvn`**：`bin/mvn` 按自身脚本路径反推 `MAVEN_HOME`。`base_pkgs` 里装了发行版 `maven` 包
（`/usr/bin/mvn`，全局配置在 `/usr/share/maven/conf/`，从未被改过），而 `RUN` 是非 login shell，
读不到 `/etc/profile` 追加的 PATH——两者一撞，构建期就会绕过镜像、直连中央仓。

因此第三层与一键式的 `RUN` 在执行开关之前显式导出：

```bash
export JAVA_HOME=/opt/buildtools/bisheng-jdk1.8.0_342      # hadoop 3.2.0 需 JDK 8 构建
export MAVEN_HOME=/opt/buildtools/apache-maven-3.9.9
export PATH="${MAVEN_HOME}/bin:${JAVA_HOME}/bin:/usr/local/bin:${PATH}"
```

同一条 `RUN` 内的 `export` 对其后所有命令及子进程有效，但**不跨 `RUN`**（每条 `RUN` 是新容器），
也不影响运行期。运行期（Jenkins agent 的 shell 步骤）要靠 `/etc/profile`，需要它时改用 `ENV` 指令。

## 3. 文件结构

```text
.gitcode/dockerfiles/
├── README.md
├── Dockerfile                          # 早期一次性布局（脚本装到 /root/scripts，逐个 --install）
├── openeuler2203/
│   ├── Dockerfile_01 / _02 / _03       # 分层
│   └── Dockerfile_arm_all              # 一键式
├── openeuler2403/                        # 同上，仅基础镜像与 repo URL 不同
└── scripts/
    ├── install-dependencies.sh            # 调度器：supported_* 数组 + main() 分发
    ├── install-buildtools.sh              # 第一层：jdk/cmake/maven/llvm/lcov、setup_maven
    ├── install-boostkit-dependencies.sh   # BoostKit/Omni 组件（当前分层链未调用）
    ├── install_operator_dependencies.sh   # 第三层：operator 特有依赖
    └── build-compile-env-image.sh         # 找 scripts/Dockerfile 并按 ARG BASE_IMAGE 注入，与当前分层布局不符，本地构建请用 §5
```

三个 `install-*.sh` 由 `install-dependencies.sh` 通过 `source` 合并进同一命名空间，
分发规则是 `"install_${target//[.-]/_}"`，所以新函数务必与数组里的目标名按该规则对应。

## 4. 镜像 tag 链（以 22.03 为例）

```text
openeuler22.03_lts_sp3:latest
      └─ Dockerfile_01 → openeuler_22.03_lts_sp3:omnistream_arm_01
                          └─ Dockerfile_02 → openeuler_22.03_lts_sp3:omnistream_arm_02
                                              └─ Dockerfile_03 → openeuler_22.03_lts_sp3:omnistream_arm_03
```

24.03 同构，基础镜像是 `openeuler-24.03-lts-sp3:latest`（连字符），分层产物仍是
`openeuler_24.03_lts_sp3:omnistream_arm_0N`（下划线）——两者的名字格式不同，别混用。

`Dockerfile_01/02` 结尾的历史注释里写着 `omni_base`、`omnistream_01`，与实际 `FROM`/workflows 引用的
`omnistream_arm_0N` 不一致，以本表和各文件的 `FROM` 为准。

## 5. 插件调用方式 → 本地等价命令

从流水线日志还原出的三个事实，决定了本地命令的写法：

| 事实 | 日志证据 | 本地命令对应 |
| --- | --- | --- |
| 构建上下文 = 仓库根目录 | `COPY .gitcode/dockerfiles/scripts /opt/docker_build_scripts` 用的是仓库根相对路径；`Sending build context to Docker daemon 34.86MB` | 在仓库根执行，context 写 `.` |
| Dockerfile 用 `-f` 指定 | 16 个 `Step n/16` 与 `Dockerfile_03` 的 16 条指令逐一对应，`Step 1/16 FROM ...omnistream_arm_02` | `-f .gitcode/dockerfiles/openeuler2203/Dockerfile_03` |
| 执行机是 arm64（`CI_TEST_HK`） | 节点名与 `aarch64` 包 | 非 arm64 机器需 `--platform=linux/arm64` + qemu |

> 插件的 login / push 属于流水线上线，本地不需要：第一层 `FROM` 的 openEuler 基础镜像由 docker 在
> 构建时自动拉取（也可提前 `docker pull` 确认能取到），构建结果只保存在本机。
>
> 关键：不能 `cd .gitcode/dockerfiles/openeuler2203 && docker build -f Dockerfile_01 .`，
> 那样 `COPY .gitcode/dockerfiles/scripts` 会找不到路径。必须留在仓库根。

### 5.1 逐层构建

各层 Dockerfile 的 `FROM` 都写死了绝对 tag，本地无需登录任何仓库；只要上一层用同名 tag 打在本地，
下一层构建时就会直接命中本地镜像（本地同名镜像优先于远端）。因此顺序是固定的 01 → 02 → 03。

```bash
cd <OmniStream 仓库根>

SWR=swr.cn-north-4.myhuaweicloud.com/cloud_boostkit
L01=${SWR}/openeuler_22.03_lts_sp3:omnistream_arm_01  # 24.03 换成 openeuler_24.03_lts_sp3
L02=${SWR}/openeuler_22.03_lts_sp3:omnistream_arm_02
L03=${SWR}/openeuler_22.03_lts_sp3:omnistream_arm_03
DIR=.gitcode/dockerfiles/openeuler2203               # 24.03 换成 openeuler2403

# 第一层：构建工具 + 系统工具（FROM 为 openEuler 官方基础镜像）
docker build --platform=linux/arm64 -f "${DIR}/Dockerfile_01" -t "${L01}" .

# 第二层：开源依赖
docker build --platform=linux/arm64 -f "${DIR}/Dockerfile_02" -t "${L02}" .

# 第三层：operator 特有依赖 + Jenkins agent（日常变更只需重跑这一条）
#   该 RUN 先按 §2.1 导出 JAVA_HOME/MAVEN_HOME/PATH，再执行 --setup maven
docker build --platform=linux/arm64 -f "${DIR}/Dockerfile_03" -t "${L03}" .
```

三层跑完，`${L03}` 就是与流水线编译环境等价的本地镜像，后面的章节都围绕它使用。

### 5.2 一键式构建

```bash
docker build --platform=linux/arm64 \
  -f .gitcode/dockerfiles/openeuler2203/Dockerfile_arm_all \
  -t "${L03}" .
```

### 5.3 用它起一套本地编译环境

第三层镜像沿用了执行机布局：`USER` 是 `jenkins`，`ENTRYPOINT` 是 `jenkins-agent`，直接 `docker run`
会去启动 Jenkins agent 进程（没有 Master 地址就退出），不会给你 shell，所以本地要覆盖入口：

```bash
docker run -it --rm \
  --entrypoint /bin/bash \
  -u root \
  -v "$(pwd)":/home/jenkins/agent/OmniStream \
  "${L03}" -l
```

- `-l`（login shell）不能省：`JAVA_HOME`、`PROTOBUF_HOME`、`LD_LIBRARY_PATH` 等都是各安装函数追加进
  `/etc/profile` 的，非 login shell 不读它。落盘的是写入时展开好的实际路径。
  注意 profile 里的 `JAVA_HOME` 指向 JDK 17，而第三层构建期为 hadoop 3.2.0 用的是 JDK 8，两者不同。
- 挂载点选在 `${AGENT_WORKDIR}=/home/jenkins/agent` 下面，和流水线里的工作目录保持一致。
- 默认加 `-u root`：`Dockerfile_03` 把 `/tmp` 和 `${AGENT_WORKDIR}` 都 `chown` 给了 1000:1000 并
  `chmod 755`，`/home/jenkins/.jenkins` 是 root 用 `mkdir` 建的、仍归 root；要贴近流水线的用户身份就
  去掉 `-u root`，但 `JENKINS_HOME` 那步会因为没有写权限失败。
- mvn 的本地仓库固定在 `${user.home}/build_cache/.maven_cache`（由 `--setup maven` 写进
  `settings.xml`），第三层在同一条 `RUN` 末尾把它 `rm -rf` 掉，所以镜像里查不到这坨缓存。同一个值在
  构建期展开成 `/root/build_cache`、在容器里以 `jenkins` 用户跑时展开成 `/home/jenkins/build_cache`，
  后者由 Maven 自己创建，家目录归 jenkins 所有所以写得进去；要缓存跨任务复用，就在
  `/home/jenkins/build_cache` 挂卷，或用 `-Dmaven.repo.local=` 指到宿主目录。
- 环境被编译操作改脏了想还原：`docker rm` 后重新 `docker run`，镜像本身不受影响；
  需要长期保留改动就 `docker commit` 成个人标签，别覆盖 `${L03}` 本体。

### 5.4 只改脚本、不重建镜像的调试方式

`COPY .gitcode/dockerfiles/scripts /opt/docker_build_scripts` 之后各层的脚本都在镜像里，
临时验证某个目标可以用挂载覆盖，避免整层重建：

```bash
docker run --rm -it \
  -v "$(pwd)/.gitcode/dockerfiles/scripts:/opt/docker_build_scripts" \
  "${L02}" bash
# 容器内按需增减目标，命令与各层 Dockerfile 完全一致：
bash /opt/docker_build_scripts/install-dependencies.sh --help
bash /opt/docker_build_scripts/install-dependencies.sh --install folly-2024.07.01.00
bash /opt/docker_build_scripts/install-dependencies.sh --install-all-operator-libs
```

### 5.5 产物自检

`${L03}` 的 `ENTRYPOINT` 是 `jenkins-agent`，命令要经 `--entrypoint` 覆盖后才轮得到 bash：

```bash
docker run --rm --entrypoint /bin/bash "${L03}" -lc '
  protoc --version
  ldconfig -p | grep -E "liborc|libprotobuf|libsasl2|libfolly|libarrow"
  ls -d /usr/local/lib/liborc.so /usr/local/include/orc /usr/local/include/arrow
  echo "JAVA_HOME=${JAVA_HOME}"      # 期望 /opt/buildtools/bisheng-jdk-17.0.18
  echo "MAVEN_HOME=${MAVEN_HOME}"    # 期望 /opt/buildtools/apache-maven-3.9.9
  command -v mvn; mvn -v; java -version
'
```

`command -v mvn` 落到 `/usr/bin/mvn` 说明 `/etc/profile` 的 PATH 行没生效；构建日志里下载行的仓库 id
应为 `huaweicloud-maven`，出现 `Downloading from central: https://repo.maven.apache.org`
则说明 `mvn` 又绕开了 `--setup maven` 写的配置（见 §2.1）。
