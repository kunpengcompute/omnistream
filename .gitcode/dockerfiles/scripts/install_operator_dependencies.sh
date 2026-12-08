#!/bin/bash
# OmniOperator（Adaptor）编译环境的特有依赖。用途：制作编译镜像时逐目标调用，
#   bash /opt/docker_build_scripts/install-dependencies.sh --install <目标>
# 约定：每个目标装完就把 /opt/buildtools 下的源码树删掉，镜像里只留 /usr/local（或各自 prefix）
#   下的头文件与动态/静态库 —— 后续源码编译依赖的是这些产物，不是源码树。
# 不在此装的：jemalloc/nlohmann-json/snappy/rocksdb/xxhash/abseil-cpp/re2/rapidjson/librdkafka
#   与 base_pkgs、jdk/cmake/maven/llvm 等工具，都由 install-dependencies.sh 覆盖。
set -euo pipefail

readonly OPERATOR_PROTOBUF_HOME="${OPERATOR_PROTOBUF_HOME:-/opt/buildtools/Protobuf-3.21.9}"
readonly BOOSTKIT_BIGDATA_URL="https://gitee.com/kunpengcompute/boostkit-bigdata.git"

# arrow 与 hadoop 的补丁都取自 boostkit-bigdata；补丁拷走即删，不留 GB 级 clone
operator_contrib_dir() {
    if [[ ! -d /opt/buildtools/boostkit-bigdata ]]; then
        mkdir -p /opt/buildtools
        cd /opt/buildtools
        git clone --depth 1 -b main "${BOOSTKIT_BIGDATA_URL}" /opt/buildtools/boostkit-bigdata || exit 1
    fi
    printf '%s' /opt/buildtools/boostkit-bigdata
}

install_operator_pkgs() {
    # lld 不在这里装：supported_tools 的 llvm-15.0.4 已把 lld 编到 /usr/local/bin，
    yum install -y double-conversion-devel libevent-devel glog-devel \
        binutils binutils-devel tree doxygen patchelf texinfo python3-pip \
        automake libtool openssl-devel
    pip3 install --no-cache-dir pandas tqdm openpyxl pyinstaller fastcov pre-commit \
        -i http://mirrors.aliyun.com/pypi/simple/ --trusted-host mirrors.aliyun.com
    # 同一层里清掉包缓存，否则 dnf 缓存会跟着进镜像
    yum clean all
    rm -rf /var/cache/dnf /var/cache/yum /root/.cache/pip
}

install_protobuf_3_21_9() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 https://github.com/protocolbuffers/protobuf.git
    cd protobuf
    git fetch --depth 1 origin tag v3.21.9
    git checkout v3.21.9
    ./autogen.sh
    ./configure --enable-static=no --prefix="${OPERATOR_PROTOBUF_HOME}"
    make -j"$BUILD_PARALLELISM" && make install
    echo "export PROTOBUF_HOME=${OPERATOR_PROTOBUF_HOME}" >> /etc/profile
    echo 'export PATH=$PROTOBUF_HOME/bin:$PATH' >> /etc/profile
    echo 'export LD_LIBRARY_PATH=$PROTOBUF_HOME/lib:/usr/local/lib:$LD_LIBRARY_PATH' >> /etc/profile
    echo 'export LIBRARY_PATH=$PROTOBUF_HOME/lib:/usr/local/lib:$LIBRARY_PATH' >> /etc/profile
    rm -rf /opt/buildtools/protobuf
}

install_zlib_1_3_1() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch v1.3.1 https://gitee.com/mirrors/zlib.git
    cd zlib && ./configure
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/zlib
}

# zlib-ng 装成静态 + PIC，arrow/orc 静态链接时用它顶替 zlib（-lz-ng）
install_zlib_ng_2_0_4() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch 2.0.4 https://github.com/zlib-ng/zlib-ng.git
    cd zlib-ng && ./configure && mkdir -p build && cd build
    cmake -DBUILD_SHARED_LIBS=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON ../
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/zlib-ng
}

install_lz4_1_10_0() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch v1.10.0 https://gitee.com/mirrors/LZ4_old1.git lz4
    cd lz4
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/lz4
}

install_zstd_1_5_6() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch v1.5.6 https://gitee.com/mirrors/facebook-zstd.git zstd
    cd zstd
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/zstd
}

install_cyrus_sasl_2_1_28() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch cyrus-sasl-2.1.28 https://gitee.com/mirrors/cyrus-sasl.git
    cd cyrus-sasl
    ./autogen.sh
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/cyrus-sasl
}

# jsoncpp 与 orc 的 cmake 默认要求静态库，保持与原 dockerfile 一致
install_jsoncpp_1_9_6() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch 1.9.6 https://gitee.com/mirrors/jsoncpp.git
    cd jsoncpp && mkdir -p build && cd build
    cmake -DBUILD_STATIC_LIBS=ON -DBUILD_SHARED_LIBS=OFF ../
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/jsoncpp
}

install_arrow_11_0_0() {
    local contrib
    contrib=$(operator_contrib_dir)
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 https://gitee.com/mirrors/Apache-Arrow.git arrow
    cd arrow
    git fetch --depth 1 origin tag apache-arrow-11.0.0
    git checkout apache-arrow-11.0.0
    # 11.0.0 的 aarch64 页大小等问题靠 boostkit-bigdata 的补丁解决，补丁版本与 tag 绑定
    cp "${contrib}/omnioperator/contrib/arrow-maint-11_0_0/arrow-maint-11_0_0.patch" .
    git apply arrow-maint-11_0_0.patch
    mkdir -p cpp/_build && cd cpp/_build
    cmake -DARROW_JEMALLOC_LG_PAGE=16 -DARROW_BUILD_STATIC=OFF -DARROW_BUILD_TESTS=OFF \
        -DARROW_ENABLE_TIMING_TESTS=OFF -DARROW_BUILD_INTEGRATION=OFF -DARROW_COMPUTE=ON \
        -DARROW_DATASET=ON -DARROW_EXTRA_ERROR_CONTEXT=ON -DARROW_MIMALLOC=ON \
        -DARROW_SUBSTRAIT=ON -DARROW_WITH_BROTLI=ON -DARROW_WITH_BZ2=ON -DARROW_WITH_LZ4=ON \
        -DARROW_WITH_SNAPPY=ON -DARROW_WITH_UTF8POC=ON -DARROW_WITH_ZLIB=ON -DARROW_WITH_ZSTD=ON \
        -DARROW_HDFS=ON -DCMAKE_BUILD_TYPE=Release -S .. -B .
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/arrow /opt/buildtools/boostkit-bigdata
}

install_orc_1_7_4() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 -b v1.7.4_new \
        https://codehub.devcloud.cn-north-4.huaweicloud.com/b40eab964ee243e1a43336403eba828f/OpenSourceCenter/Adaptor/orc.git
    cd orc && mkdir -p build && cd build
    export ZSTD_HOME=/usr/local LZ4_HOME=/usr/local ZLIB_HOME=/usr/local \
        ZLIB_NG_HOME=/usr/local SNAPPY_HOME=/usr/local
    export LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}:/usr/local/lib:${OPERATOR_PROTOBUF_HOME}/lib"
    cmake ../ -DBUILD_JAVA=OFF -DANALYZE_JAVA=OFF -DBUILD_LIBHDFSPP=OFF -DBUILD_CPP_TESTS=OFF \
        -DBUILD_TOOLS=ON -DBUILD_POSITION_INDEPENDENT_LIB=ON
    make -j"$BUILD_PARALLELISM" && make install
    gcc -shared -fPIC -o liborc.so -Wl,--whole-archive /usr/local/lib/liborc.a -Wl,--no-whole-archive \
        -L"${OPERATOR_PROTOBUF_HOME}/lib" -L/usr/local/lib -L/usr/local/lib64 \
        -lsasl2 -lssl -lcrypto -lpthread -lprotobuf -lsnappy -lzstd -lz-ng -llz4
    ldd -r liborc.so
    cp -f liborc.so /usr/local/lib/
    ldconfig
    rm -rf /opt/buildtools/orc
}

# libhdfs：hadoop 3.2.0 打 boostkit-bigdata 补丁后只编 native client，头文件与 so 落 /usr/local
install_hadoop_3_2_0() {
    local contrib
    contrib=$(operator_contrib_dir)
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 https://gitee.com/mirrors/hadoop.git
    cd hadoop
    git fetch --depth 1 origin tag rel/release-3.2.0
    git checkout rel/release-3.2.0
    cp "${contrib}/omnioperator/contrib/hadoop-3_2_0/hadoop-3_2_0.patch" .
    git apply hadoop-3_2_0.patch
    cd hadoop-hdfs-project/hadoop-hdfs-native-client/
    # 这两处删行是原 dockerfile 的行号手术，去掉 native client 里依赖被剪掉的测试目标
    sed -i "172d" src/CMakeLists.txt
    sed -i "155d" src/CMakeLists.txt
    mvn clean package -DskipTests -Pdist,native -Dtar
    cp -rf src/main/native/libhdfs/include/* /usr/local/include/
    cp -rf target/target/usr/local/lib/* /usr/local/lib/
    cp -rf target/hadoop-hdfs-native-client-3.2.0/include/* /usr/local/include/
    ldconfig
    rm -rf /opt/buildtools/hadoop /opt/buildtools/boostkit-bigdata
}

install_fmt_10_1_1() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 --branch 10.1.1 https://gitee.com/mirrors/fmt.git
    cd fmt && mkdir -p build && cd build
    cmake .. -DCMAKE_BUILD_TYPE=Release -DFMT_TEST=OFF -DFMT_DOC=OFF -DFMT_INSTALL=ON -DBUILD_SHARED_LIBS=ON
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/fmt
}

# folly 静态 + PIC，前置依赖由 operator-pkgs（double-conversion/libevent/glog）和 snappy/lz4/zstd 提供
install_folly_2024_07_01_00() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone --depth 1 https://gitee.com/mirrors/folly.git
    cd folly
    git fetch --depth 1 origin tag v2024.07.01.00
    git checkout v2024.07.01.00
    mkdir -p build && cd build
    cmake .. -DFOLLY_HAVE_INT128_T=ON -DBUILD_SHARED_LIBS=OFF -DBUILD_TESTS=OFF \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON
    make -j"$BUILD_PARALLELISM" && make install
    rm -rf /opt/buildtools/folly
}
