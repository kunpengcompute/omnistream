#!/bin/bash
# This script is used to compile the OmniStream from the source code
set -ex

usage() {
cat <<EOF
Usage:
  bash OmniStream_build.sh [compile|coverages_cpp|package]

Scenarios (all read the same build.ini, values come from CI inputs when available):
  gate     门禁/PR 构建，入参由 pr_build.yml 透传，其余取 build.ini [build] 默认值
  version  版本构建，workflow_dispatch 入参覆盖同名环境变量
  nightly  每日构建，workflow_dispatch / 定时入参覆盖同名环境变量

Mode:
  compile          只编译 OmniStream
  coverages_cpp    编译并执行 C++ 单元测试
  package          编译 + 打包 zip/sha256sum/软件信息

Example:
  BUILD_SCENARIO=version OmniStream_Version=1.5.0 jdk_version=17 \\
    bash .gitcode/scripts/OmniStream_build.sh package

Options:
  -h | --help      Show this help message and exit
EOF
}

if [[ $# -ge 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
    usage
    exit 0
fi

#########加载配置：CI入参 > 场景 > build.ini [build] 默认 > 内置兜底#########
SCRIPT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "${SCRIPT_ROOT}/init_env.sh"
print_config

require_config OmniStream_Version jdk_version num_cpus Compiler_type
[ "${depends_on_kacc_json}" = "yes" ] && require_config kacc_json_branch kacc_json_version
[ "${depends_on_OmniOperator}" = "yes" ] && require_config OmniOperator_branch OmniOperatorJIT_url OmniOperatorJIT_Version
[ "${depends_on_OmniStateStore}" = "yes" ] && require_config OmniStateStore_branch OmniStateStore_url OmniStateStore_Version

# module（如 openEuler22.03_JDK8）由 init_env.sh 的 compute_module 统一给出

function jdk17_install(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk-17.0.18
    export LIBRARY_PATH=${JAVA_HOME}/lib:${JAVA_HOME}/lib/server:${LIBRARY_PATH}
    export LD_LIBRARY_PATH=${JAVA_HOME}/lib:${JAVA_HOME}/lib/server:${LD_LIBRARY_PATH}
}

function jdk8_set(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk1.8.0_342
    export JRE_HOME=/opt/buildtools/bisheng-jdk1.8.0_342/jre
    export LIBRARY_PATH=${JRE_HOME}/lib/aarch64:${JRE_HOME}/lib/aarch64/server:${LIBRARY_PATH}
    export LD_LIBRARY_PATH=${JRE_HOME}/lib/aarch64:${JRE_HOME}/lib/aarch64/server:${LD_LIBRARY_PATH}
    export PATH=$JRE_HOME/bin:$PATH
    export CLASSPATH=${JRE_HOME}/lib:$CLASSPATH
}

if [ "${jdk_version}" = "8" ];then
    jdk8_set
else
    jdk17_install
fi

export MAVEN_HOME=/opt/buildtools/apache-maven-3.9.9
export MAVEN_OPTS="${MAVEN_OPTS:-} -Dmaven.repo.local=/home/jenkins/agent/build_cache/.maven_cache"
export CMAKE_ROOT=/opt/buildtools/cmake-3.28.2-linux-aarch64/share
export PATH=${MAVEN_HOME}/bin:${JAVA_HOME}/bin:$PATH
export CLASSPATH=${JAVA_HOME}/lib:$CLASSPATH
export LD_LIBRARY_PATH=/usr/local/lib:$LD_LIBRARY_PATH
export LIBRARY_PATH=/usr/local/lib:$LIBRARY_PATH
export C_INCLUDE_PATH=/opt/buildtools/rapidjson/include:/opt/buildtools:/usr/local/include:$C_INCLUDE_PATH
export CPLUS_INCLUDE_PATH=/opt/buildtools/rapidjson/include:/opt/buildtools:/usr/local/include:$CPLUS_INCLUDE_PATH

mvn --version
#创建构建产物归档路径
agentpath="${WORKSPACE}/output"
if [ -d "${agentpath}" ];then rm -rf ${agentpath}; fi
mkdir -p ${agentpath}
mkdir -p ${WORKSPACE}/tmpbinary/${module}/OmniStream_${Compiler_type}/include
mkdir -p ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}


function install_ksl(){
    mkdir -p ${WORKSPACE}/OmniStream/3rdparty/KSL && pushd ${WORKSPACE}/OmniStream/3rdparty/KSL
    wget -q https://kunpeng-repo.obs.cn-north-4.myhuaweicloud.com/Kunpeng%20BoostKit/Kunpeng%20BoostKit%2025.1.RC1/BoostKit-ksl_2.5.1.zip
    unzip -o BoostKit-ksl_2.5.1.zip && sudo rpm -qa | grep boostkit-ksl | xargs -r sudo rpm -e || yes
    sudo rpm -ivh boostkit-ksl-*.aarch64.rpm && popd
    export LD_LIBRARY_PATH=/usr/local/ksl/lib:$LD_LIBRARY_PATH
    export LIBRARY_PATH=/usr/local/ksl/lib:$LIBRARY_PATH
    export C_INCLUDE_PATH=/usr/local/ksl/include:$C_INCLUDE_PATH
    export CPLUS_INCLUDE_PATH=/usr/local/ksl/include:$CPLUS_INCLUDE_PATH
}

function install_kaccjson(){
    mkdir -p ${WORKSPACE}/OmniStream/3rdparty/Kacc-Json && pushd ${WORKSPACE}/OmniStream/3rdparty/Kacc-Json
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/Kacc_Json/${kacc_json_branch}/Daily.26.0.0.B002/${module}/BoostKit-kaccjson_${kacc_json_version}.zip
    unzip -o BoostKit-kaccjson_${kacc_json_version}.zip && popd
    export LIBRARY_PATH=${WORKSPACE}/OmniStream/3rdparty/Kacc-Json:$LIBRARY_PATH
    export CPLUS_INCLUDE_PATH=${WORKSPACE}/OmniStream/3rdparty/Kacc-Json/include:$CPLUS_INCLUDE_PATH
    cp -rf ${WORKSPACE}/OmniStream/3rdparty/Kacc-Json/BoostKit-kaccjson_${kacc_json_version}.zip ${WORKSPACE}/inner/${module}/
}

function install_BSS(){
    pushd ${WORKSPACE}/OmniStream/3rdparty/ && git clone -b ${OmniStateStore_branch} ${OmniStateStore_url} OmniStateStore
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/OmniStateStore/${OmniStateStore_branch}/Daily.26.0.0.B002/${module}/BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.zip
    unzip BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.zip && tar -xf BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.tar.gz
    unzip BoostKit-omnistatestore_${OmniStateStore_Version}/java/jars/flink-boost-statebackend-${OmniStateStore_Version}-SNAPSHOT-for-flink-1.16.3.jar && popd
    export C_INCLUDE_PATH=${WORKSPACE}/OmniStream/3rdparty/OmniStateStore/src/core/include:$C_INCLUDE_PATH
    export CPLUS_INCLUDE_PATH=${WORKSPACE}/OmniStream/3rdparty/OmniStateStore/src/core/include:$CPLUS_INCLUDE_PATH
    export LD_LIBRARY_PATH=${WORKSPACE}/OmniStream/3rdparty:$LD_LIBRARY_PATH
    export LIBRARY_PATH=${WORKSPACE}/OmniStream/3rdparty:$LIBRARY_PATH
    cp -rvf ${WORKSPACE}/OmniStream/3rdparty/libockdbjni-linux64.so ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}
    cp -rvf ${WORKSPACE}/OmniStream/3rdparty/BoostKit-omnistatestore_${OmniStateStore_Version}/java/jars/flink-boost-statebackend-${OmniStateStore_Version}-SNAPSHOT-for-flink-1.16.3.jar ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}/
}

function install_OmniOperatorJIT(){
    mkdir -p ${WORKSPACE}/OmniStream/3rdparty/operator_binary
    pushd ${WORKSPACE}/OmniStream/3rdparty/ && git clone -b ${OmniOperator_branch} ${OmniOperatorJIT_url} OmniOperatorJIT && popd
    pushd ${WORKSPACE}/OmniStream/3rdparty/operator_binary
    mkdir -p ${WORKSPACE}/OmniStream/3rdparty/opt/{lib,java-binding}
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/OmniOperator/${OmniOperator_branch}/Daily.26.0.0.B002/${module}/BoostKit-omniruntime-omnioperator-${OmniOperatorJIT_Version}.zip
    unzip -o BoostKit-omniruntime-omnioperator-${OmniOperatorJIT_Version}.zip
    tar -xf ${module}/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64-*.tar.gz
    cp -rf boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/include ${WORKSPACE}/OmniStream/3rdparty/opt/lib/
    cp -rf boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/*.so ${WORKSPACE}/OmniStream/3rdparty/opt/lib
    unzip -o boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/boostkit-omniop-bindings-${OmniOperatorJIT_Version}-aarch64.jar
    cp libboostkit-omniop-java-binding-${OmniOperatorJIT_Version}-aarch64.so ${WORKSPACE}/OmniStream/3rdparty/opt/java-binding
    popd
    export LD_LIBRARY_PATH=/opt/buildtools/libboundscheck/lib:${WORKSPACE}/OmniStream/3rdparty/opt/lib/:$LD_LIBRARY_PATH
    export LIBRARY_PATH=/opt/buildtools/libboundscheck/lib:${WORKSPACE}/OmniStream/3rdparty/opt/lib/:$LIBRARY_PATH
    export C_INCLUDE_PATH=${WORKSPACE}/OmniStream/3rdparty/:${WORKSPACE}/OmniStream/3rdparty/opt/lib/include:$C_INCLUDE_PATH
    export CPLUS_INCLUDE_PATH=${WORKSPACE}/OmniStream/3rdparty/:${WORKSPACE}/OmniStream/3rdparty/opt/lib/include:$CPLUS_INCLUDE_PATH
    cp ${WORKSPACE}/OmniStream/3rdparty/operator_binary/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/*.so ${WORKSPACE}/tmpbinary/${module}/OmniStream_${Compiler_type}/
}

function compile_omnistream(){
    [ "${depends_on_ksl}" = "yes" ] && install_ksl
    [ "${depends_on_kacc_json}" = "yes" ] && install_kaccjson
    [ "${depends_on_OmniOperator}" = "yes" ] && install_OmniOperatorJIT
    [ "${depends_on_OmniStateStore}" = "yes" ] && install_BSS
    pushd ${WORKSPACE}/OmniStream/scripts && chmod 755 build_pipeline.sh && bash build_pipeline.sh -a release && popd
}

function compile_flink_java(){
    echo "start compile flink-extension"
    require_config OmniAdaptor_branch OmniAdaptor_url
    pushd ${WORKSPACE} && git clone -b ${OmniAdaptor_branch} ${OmniAdaptor_url} OmniAdaptor && popd
    pushd ${WORKSPACE}/OmniAdaptor/omnistream/omniop-flink-extension/omni-flink-bundle/
    mvn clean package -DskipTests && popd
    cp ${WORKSPACE}/OmniAdaptor/omnistream/omniop-flink-extension/java/target/boostkit-omniadaptor-flink-*.jar ${WORKSPACE}/tmpbinary/${module}/OmniStream_${Compiler_type}/
}

function ut_omnistream(){
    [ "${depends_on_ksl}" = "yes" ] && install_ksl
    [ "${depends_on_kacc_json}" = "yes" ] && install_kaccjson
    [ "${depends_on_OmniOperator}" = "yes" ] && install_OmniOperatorJIT
    [ "${depends_on_OmniStateStore}" = "yes" ] && install_BSS
    chown root:root /tmp 2>/dev/null || true
    chmod 1777 /tmp 2>/dev/null || true
    pushd ${WORKSPACE}/OmniStream/scripts && chmod 755 build_pipeline.sh && bash build_pipeline.sh -u release && popd
}

function BoostKit_OmniStream_Version_info(){
    touch version.txt
    echo "Product Name: Kunpeng BoostKit" >> version.txt
    echo "Product Version: ${Product_Version}" >> version.txt
    echo "Component Name: BoostKit-omnistream" >> version.txt
    echo "Component Version: ${OmniStream_Version}" >> version.txt
}

function write_software_info(){
    sha256sum BoostKit-omniruntime-omnistream-${OmniStream_Version}.zip > BoostKit-omniruntime-omnistream-${OmniStream_Version}.zip.sha256sum
    sha256sum Dependency_library_OmniStream.zip > Dependency_library_OmniStream.zip.sha256sum
    #########生成json文件#########################
    # 与其余组件脚本统一：走 .gitcode/scripts 下的 2 参版本（WORKSPACE + 包名，包名相对当前目录）
    python3 ${WORKSPACE}/OmniStream/.gitcode/scripts/collect_software_info.py ${WORKSPACE} BoostKit-omniruntime-omnistream-${OmniStream_Version}.zip
    python3 ${WORKSPACE}/OmniStream/.gitcode/scripts/collect_software_info.py ${WORKSPACE} Dependency_library_OmniStream.zip
    ###############end############################
}

function do_package(){
    compile_flink_java
    #拷贝交付件打包
    rm -rf ${WORKSPACE}/OmniStream/cpp/cmake_build_release/libbasictypes/lib/*.a
    rm -rf ${WORKSPACE}/OmniStream/cpp/cmake_build_release/libbasictypes/cmake_build_release
    mkdir -p ${WORKSPACE}/tmpbinary/${module}/OmniStream_${Compiler_type}/include
    cp ${WORKSPACE}/OmniStream/cpp/cmake_build_release/jni/libboostkit-omnistream.so* ${WORKSPACE}/tmpbinary/${module}/OmniStream_${Compiler_type}/
    cp /opt/buildtools/libboundscheck/lib/*.so ${WORKSPACE}/tmpbinary/${module}/OmniStream_${Compiler_type}/
    cp /opt/buildtools/libboundscheck/include/securec.h ${WORKSPACE}/tmpbinary/${module}/OmniStream_${Compiler_type}/include/
    cp /opt/buildtools/libboundscheck/include/securectype.h ${WORKSPACE}/tmpbinary/${module}/OmniStream_${Compiler_type}/include/
    cp -rf ${WORKSPACE}/OmniStream/cpp/cmake_build_release/libbasictypes ${WORKSPACE}/tmpbinary/${module}/OmniStream_${Compiler_type}/
    #拷贝依赖库
    mkdir -p ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}
    cp -rvf /usr/local/lib64/libre2.so.11.0.0 ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}/libre2.so.11
    cp -rvf /usr/local/lib/libjemalloc.so.2 ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}/
    cp -rvf /usr/local/lib/libLLVM-15.so ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}/
    cp -rvf /usr/local/lib64/libxxhash.so.0.8.2 ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}/libxxhash.so.0
    cp -rvf /usr/lib64/librocksdb.so.8.11.4 ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}/librocksdb.so.8
    cp -rvf /usr/local/lib64/libre2.so.11.0.0 ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}/libre2.so.11
    cp -rvf /usr/local/lib64/libsnappy.so.1.1.10 ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}/libsnappy.so.1
    cp -rvf /usr/local/lib/librdkafka.so.1 ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}
    cp -rvf /usr/local/lib/librdkafka++.so.1 ${WORKSPACE}/inner/${module}/Dependency_library_${Compiler_type}
    wget -q https://eur.openeuler.openatom.cn/results/cutie-deng/UNT/openeuler-22.03_LTS_SP4-aarch64/00113849-UNT/UNT-1.0-37.noarch.rpm
    zip depend.zip UNT-1.0-37.noarch.rpm  && rm -rf UNT-1.0-37.noarch.rpm
    cp -rvf depend.zip ${WORKSPACE}/inner/${module}/ && rm -rf depend.zip
    #编译产物打包
    pushd ${WORKSPACE}/tmpbinary/ && rm -f version.txt && BoostKit_OmniStream_Version_info
    zip -r BoostKit-omniruntime-omnistream-${OmniStream_Version}.zip ./* && popd
    cp ${WORKSPACE}/tmpbinary/BoostKit-omniruntime-omnistream-${OmniStream_Version}.zip ${agentpath}
    #依赖库打包
    pushd ${WORKSPACE}/inner/ && zip -r Dependency_library_OmniStream.zip ./* && cp Dependency_library_OmniStream.zip ${agentpath}/ && popd
    #完整性保护
    pushd ${agentpath}/ && write_software_info && popd

}

function OmniStream_build(){
    parameter="$1"
    case ${parameter} in
        "compile")
            compile_omnistream
            ;;
        "coverages_cpp")
            ut_omnistream
            ;;
        "package")
            compile_omnistream
            do_package
            ;;
        *)
            echo "ERROR: unknown mode '${parameter:-<empty>}', expect compile|coverages_cpp|package" >&2
            usage
            exit 1
            ;;
    esac
}

set_ccache
command -v ccache >/dev/null 2>&1 && ccache -z
OmniStream_build "$@"
command -v ccache >/dev/null 2>&1 && ccache -s
