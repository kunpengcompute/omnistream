#!/bin/bash
# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# omnistream is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan
# PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#         http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
# KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.

set -euo pipefail

readonly BUILD_PARALLELISM="${BUILD_PARALLELISM:-32}"

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)
source "${SCRIPT_DIR}/install-buildtools.sh"
source "${SCRIPT_DIR}/install-boostkit-dependencies.sh"
source "${SCRIPT_DIR}/install_operator_dependencies.sh"

readonly -a supported_tools=(
    bisheng-jdk-17.0.18
    bisheng-jdk-8u342
    cmake-3.28.2
    maven-3.9.9
    llvm-15.0.4
    lcov
)

readonly -a supported_libs=(
    googletest-1.11.0
    jemalloc-5.3.0
    nlohmann-json-3.11.3
    snappy-1.1.10
    rocksdb-8.11.4
    xxhash-0.8.2
    libboundscheck-1.1.16
    abseil-cpp-20250127.0
    re2-2024-07-02
    rapidjson-master
    librdkafka-2.6.1
    flink-1.16.3
    nexmark-master
)

readonly -a supported_boostkit_libs=(
    boostkit-ksl-2.5.1
    boostkit-kaccjson-1.1.0
    omniadaptor-master
    omnioperator-master
)

# OmniOperator（Adaptor）特有依赖，函数在 install_operator_dependencies.sh
# 顺序即 --install-all-operator-libs 的执行顺序：先系统包，再压缩/sasl/jsoncpp，然后 arrow/orc/hadoop，最后 fmt/folly
readonly -a supported_operator_libs=(
    operator-pkgs
    protobuf-3.21.9
    zlib-1.3.1
    zlib-ng-2.0.4
    lz4-1.10.0
    zstd-1.5.6
    cyrus-sasl-2.1.28
    jsoncpp-1.9.6
    arrow-11.0.0
    orc-1.7.4
    hadoop-3.2.0
    fmt-10.1.1
    folly-2024.07.01.00
)

readonly -a supported_install=(
    "${supported_tools[@]}"
    "${supported_libs[@]}"
    "${supported_boostkit_libs[@]}"
    "${supported_operator_libs[@]}"
)
readonly -a supported_setup=(maven)

readonly -a base_pkgs=(
    autoconf boost-devel cmake curl dos2unix file findutils gcc gcc-c++ gdb git
    glibc-locale-source iproute iputils make maven net-tools ninja-build ccache
    openssh-clients openssh-server openssl passwd patch perf sudo unzip vim wget
    xz zip zlib pcre2 rpm-build libasan libasan-static jq python3-pip
)

usage() {
    cat <<'EOF'
Usage:
  bash dockerfiles/scripts/install-dependencies.sh --install <component>
  bash dockerfiles/scripts/install-dependencies.sh --install-base-pkgs
  bash dockerfiles/scripts/install-dependencies.sh --install-all-tools
  bash dockerfiles/scripts/install-dependencies.sh --install-all-libs
  bash dockerfiles/scripts/install-dependencies.sh --install-all-boostkit-libs
  bash dockerfiles/scripts/install-dependencies.sh --install-all-operator-libs
  bash dockerfiles/scripts/install-dependencies.sh --setup <type>
  bash dockerfiles/scripts/install-dependencies.sh --help

Options:
  --install <component>              Install one component
  --install-base-pkgs               Install the base OS packages required to build
  --install-all-tools               Install all build tools (jdk/cmake/maven/llvm)
  --install-all-libs                Install all third‑party libraries(exclude boostkit)
  --install-all-boostkit-libs       Install all boostkit & omni components
  --install-all-operator-libs       Install all OmniOperator(Adaptor) specific dependencies
  --setup <type>                    Apply one configuration type
  -h, --help                        Show this help message

Supported build‑tool targets:
EOF
    printf '  %s\n' "${supported_tools[@]}"
    printf '\nSupported library targets(non‑boostkit):\n'
    printf '  %s\n' "${supported_libs[@]}"
    printf '\nSupported boostkit/omni targets:\n'
    printf '  %s\n' "${supported_boostkit_libs[@]}"
    printf '\nSupported OmniOperator targets:\n'
    printf '  %s\n' "${supported_operator_libs[@]}"
    printf '\nSupported setup types:\n'
    printf '  %s\n' "${supported_setup[@]}"
}

is_supported() {
    local target="$1"
    shift
    local supported
    for supported in "$@"; do
        if [[ "$target" == "$supported" ]]; then
            return 0
        fi
    done
    return 1
}

install_base_pkgs() {
    echo -e "\n===== Install base packages ====="
    yum install -y --setopt=install_weak_deps=False "${base_pkgs[@]}"
    # 下载下来的 rpm 与元数据落在同一层，不清就跟着进镜像
    yum clean all
    rm -rf /var/cache/dnf /var/cache/yum
}

install_all_tools() {
    for comp in "${supported_tools[@]}"; do
        echo -e "\n===== Install tool: ${comp} ====="
        "install_${comp//[.-]/_}"
    done
}

install_all_libs() {
    for comp in "${supported_libs[@]}"; do
        echo -e "\n===== Install library: ${comp} ====="
        "install_${comp//[.-]/_}"
    done
    # 留一份体积清单在构建日志里，下次瘦身有据可查
    du -sh /opt/buildtools /usr/local 2>/dev/null | sed 's/^/du: /' || true
}

install_all_boostkit_libs() {
    for comp in "${supported_boostkit_libs[@]}"; do
        echo -e "\n===== Install boostkit component: ${comp} ====="
        "install_${comp//[.-]/_}"
    done
}

install_all_operator_libs() {
    for comp in "${supported_operator_libs[@]}"; do
        echo -e "\n===== Install operator dependency: ${comp} ====="
        "install_${comp//[.-]/_}"
    done
}

install_googletest_1_11_0() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch release-1.11.0 https://atomgit.com/GitHub_Trending/go/googletest.git
    cd /opt/buildtools/googletest
    mkdir -p /opt/buildtools/googletest/build && cd /opt/buildtools/googletest/build
    cmake ..
    make -j"$BUILD_PARALLELISM"
    make install
    rm -rf /opt/buildtools/googletest
}

install_jemalloc_5_3_0() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch 5.3.0 https://atomgit.com/GitHub_Trending/je/jemalloc.git
    cd /opt/buildtools/jemalloc
    ./autogen.sh --disable-initial-exec-tls --with-lg-page=16
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/jemalloc
}

install_nlohmann_json_3_11_3() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch v3.11.3 https://gitcode.com/GitHub_Trending/js/json.git
    mkdir -p /opt/buildtools/json/build && cd /opt/buildtools/json/build
    cmake ..
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/json
}

install_snappy_1_1_10() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch openEuler-24.03-LTS-SP1-release https://atomgit.com/src-openeuler/snappy.git
    cd /opt/buildtools/snappy
    tar -zxvf snappy-1.1.10.tar.gz
    cd snappy-1.1.10 && patch -p1 < ../add-option-to-enable-rtti-set-default-to-current-ben.patch && patch -p1 < ../remove-dependency-on-google-benchmark-and-gmock.patch
    mkdir -p /opt/buildtools/snappy/snappy-1.1.10/build && cd /opt/buildtools/snappy/snappy-1.1.10/build
    cmake -DSNAPPY_BUILD_BENCHMARKS=OFF -DSNAPPY_BUILD_TESTS=OFF -DBUILD_SHARED_LIBS=ON -DCMAKE_POSITION_INDEPENDENT_CODE=ON  ..
    make -j"$BUILD_PARALLELISM" && make install
    echo 'export LIBRARY_PATH=/usr/local/lib64:$LIBRARY_PATH' >> /etc/profile
    echo 'export LD_LIBRARY_PATH=/usr/local/lib64:$LD_LIBRARY_PATH' >> /etc/profile
    rm -rf /opt/buildtools/snappy
}

install_rocksdb_8_11_4() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch v8.11.4 https://gitcode.com/gh_mirrors/ro/rocksdb.git
    mkdir -p /opt/buildtools/rocksdb/build && cd /opt/buildtools/rocksdb/build
    cmake .. -DWITH_SNAPPY=1 -DCMAKE_BUILD_TYPE=Release -DUSE_RTTI=1 -DWITH_GFLAGS=0
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/rocksdb
}

install_xxhash_0_8_2() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch v0.8.2 https://gitcode.com/gh_mirrors/xx/xxHash.git
    mkdir -p /opt/buildtools/xxHash/cmake_unofficial/build && cd /opt/buildtools/xxHash/cmake_unofficial/build
    cmake ..
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/xxHash
}

install_libboundscheck_1_1_16() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch v1.1.16 https://atomgit.com/openeuler/libboundscheck.git
    cd /opt/buildtools/libboundscheck
    make CC=gcc
    echo 'export C_INCLUDE_PATH=/opt/buildtools:/opt/buildtools/libboundscheck/include:$C_INCLUDE_PATH' >> /etc/profile
    echo 'export CPLUS_INCLUDE_PATH=/opt/buildtools:/opt/buildtools/libboundscheck/include:$CPLUS_INCLUDE_PATH' >> /etc/profile
    echo 'export LIBRARY_PATH=/opt/buildtools/libboundscheck/lib:$LIBRARY_PATH' >> /etc/profile
    echo 'export LD_LIBRARY_PATH=/opt/buildtools/libboundscheck/lib:$LD_LIBRARY_PATH' >> /etc/profile
    # include/ 与 lib/ 被 /etc/profile 和 init_env 之后的构建脚本直接引用，其余只增体积
    find /opt/buildtools/libboundscheck -mindepth 1 -maxdepth 1 ! -name include ! -name lib -exec rm -rf {} +
}

install_abseil_cpp_20250127_0() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch 20250127.0 https://gitcode.com/GitHub_Trending/ab/abseil-cpp.git
    mkdir -p /opt/buildtools/abseil-cpp/build && cd /opt/buildtools/abseil-cpp/build
    cmake .. -DCMAKE_CXX_STANDARD=17 -DCMAKE_CXX_STANDARD_REQUIRED=ON -DABSL_PROPAGATE_CXX_STD=ON -DBUILD_SHARED_LIBS=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON
    make -j"$BUILD_PARALLELISM" install
    rm -rf /opt/buildtools/abseil-cpp
}

install_re2_2024_07_02() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch 2024-07-02 https://gitcode.com/gh_mirrors/re21/re2.git
    mkdir -p /opt/buildtools/re2/build && cd /opt/buildtools/re2/build
    cmake .. -DCMAKE_CXX_STANDARD=17 -DCMAKE_CXX_STANDARD_REQUIRED=ON -DBUILD_SHARED_LIBS=ON -DCMAKE_CXX_FLAGS="-fPIC"
    make -j"$BUILD_PARALLELISM" install
    rm -rf /opt/buildtools/re2
}

install_rapidjson_master() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 https://gitcode.com/GitHub_Trending/ra/rapidjson.git
    echo 'export C_INCLUDE_PATH=/opt/buildtools/rapidjson/include:$C_INCLUDE_PATH' >> /etc/profile
    echo 'export CPLUS_INCLUDE_PATH=/opt/buildtools/rapidjson/include:$CPLUS_INCLUDE_PATH' >> /etc/profile
    # header-only，profile 只引用 include/，历史与测试/文档/example 全丢
    find /opt/buildtools/rapidjson -mindepth 1 -maxdepth 1 ! -name include -exec rm -rf {} +
}

install_librdkafka_2_6_1() {
    local librdkafka_patch_url="https://raw.gitcode.com/openeuler/OmniStream/raw/master/cpp/connector/kafka/omni_kafka_opt.patch"
    local librdkafka_patch_file="$(mktemp)"
    trap "rm -f -- '${librdkafka_patch_file}'" EXIT
    wget --no-check-certificate -O "${librdkafka_patch_file}" "${librdkafka_patch_url}"
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch v2.6.1 https://atomgit.com/GitHub_Trending/li/librdkafka.git
    cd /opt/buildtools/librdkafka
    git apply "$librdkafka_patch_file"
    ./configure --CFLAGS="-O3" --CXXFLAGS="-O3"
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/librdkafka
}

install_flink_1_16_3() {
    mkdir -p /usr/local && cd /usr/local
    FLINK_TAR="flink-1.16.3-bin-scala_2.12.tgz"
    wget --no-check-certificate "https://mirrors.huaweicloud.com/apache/flink/flink-1.16.3/${FLINK_TAR}"
    set +o pipefail
    FLINK_DIR=$(tar -tf "${FLINK_TAR}" | head -1 | cut -d/ -f1)
    set -o pipefail
    tar -zxvf "/usr/local/${FLINK_TAR}"
    chown -R root:root "/usr/local/${FLINK_DIR}"
    ln -s "/usr/local/${FLINK_DIR}" /usr/local/flink
    rm -f "/usr/local/${FLINK_TAR}"
    echo "Flink installed to: /usr/local/${FLINK_DIR}, soft link: /usr/local/flink"
    echo 'export FLINK_HOME=/usr/local/flink' >> /etc/profile
    cd /usr/local/flink/lib
    wget --no-check-certificate https://repo.maven.apache.org/maven2/org/json/json/20240303/json-20240303.jar
    wget --no-check-certificate https://repo.maven.apache.org/maven2/com/google/code/gson/gson/2.11.0/gson-2.11.0.jar
    cd -
}

install_nexmark_master() {
    cd /tmp
    git clone --depth 1 https://github.com/nexmark/nexmark.git
    cd /tmp/nexmark/nexmark-flink
    sed -i 's#<flink.version>.*</flink.version>#<flink.version>1.16.3</flink.version>#' ../pom.xml
    sed -i 's/-DskipTests/-Dmaven.test.skip=true/' build.sh
    bash /tmp/nexmark/nexmark-flink/build.sh
    NEXMARK_TAR="nexmark-flink.tgz"
    cp -f /tmp/nexmark/nexmark-flink/"${NEXMARK_TAR}" /usr/local/
    set +o pipefail
    NEXMARK_DIR=$(tar -tf "/usr/local/${NEXMARK_TAR}" | head -1 | cut -d/ -f1)
    set -o pipefail
    tar -zxvf "/usr/local/${NEXMARK_TAR}" -C /usr/local
    chown -R root:root "/usr/local/${NEXMARK_DIR}"
    ln -sfn "/usr/local/${NEXMARK_DIR}" /usr/local/nexmark
    rm -f "/usr/local/${NEXMARK_TAR}"
    echo "Nexmark installed to: /usr/local/${NEXMARK_DIR}, soft link: /usr/local/nexmark"
    echo "export NEXMARK_HOME=/usr/local/nexmark" >> /etc/profile
    cp -f /usr/local/nexmark/lib/* /usr/local/flink/lib
    # build.sh 的 mvn 会把整棵 Flink 依赖树落到 ~/.m2，镜像里只需要打包好的 nexmark
    rm -rf /tmp/nexmark /root/.m2 "${HOME:+${HOME}/.m2}"
}

main() {
    if [[ $# -eq 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
        usage
        return 0
    fi
    if [[ $# -eq 1 ]]; then
        case "$1" in
            --install-base-pkgs)
                install_base_pkgs
                return 0
                ;;
            --install-all-tools)
                install_all_tools
                return 0
                ;;
            --install-all-libs)
                install_all_libs
                return 0
                ;;
            --install-all-boostkit-libs)
                install_all_boostkit_libs
                return 0
                ;;
            --install-all-operator-libs)
                install_all_operator_libs
                return 0
                ;;
        esac
    fi
    if [[ $# -ne 2 ]]; then
        echo "Expected --install <component> / --install-all-tools / --install-all-libs / --install-all-boostkit-libs / --install-all-operator-libs / --setup <type>." >&2
        usage >&2
        return 1
    fi
    local opt="$1"
    local target="$2"
    case "${opt}" in
        --install)
            if ! is_supported "$target" "${supported_install[@]}"; then
                echo "Unsupported install target: $target" >&2
                usage >&2
                return 1
            fi
            "install_${target//[.-]/_}"
            ;;
        --setup)
            if ! is_supported "$target" "${supported_setup[@]}"; then
                echo "Unsupported setup type: $target" >&2
                usage >&2
                return 1
            fi
            "setup_${target//[.-]/_}"
            ;;
        *)
            echo "Unknown option: $opt" >&2
            usage >&2
            return 1
            ;;
    esac
}

main "$@"
