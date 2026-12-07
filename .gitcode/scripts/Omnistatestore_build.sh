#!/bin/bash
set -ex

# ====================== HELP 函数 ======================
usage() {
cat <<EOF
Usage:
  bash Omnistatestore_build.sh [compile|package]

参数取值优先级（从高到低）：
  1. 显式环境变量 / workflow_dispatch 入参（版本构建、每日构建）
  2. build.ini 场景 section：[gate] | [version] | [nightly]（由 BUILD_SCENARIO 选择）
  3. build.ini [build] 默认值（门禁 PR 无法入参时即使用这一层）
  4. 脚本内置兜底

可覆盖参数（未传参时读 build.ini）：
  jdk_version            JDK版本，可选 8 / 17
  OmniStateStore_branch  OmniStateStore 代码分支名
  OmniStateStore_url     OmniStateStore git仓库地址
  Product_Version        产品版本号，写入version.txt
  OmniStateStore_Version OmniStateStore 版本号

Functions:
  compile      只拉取源码并编译 OmniStateStore，不打包
  package      编译源码 + 生成zip软件包、sha256sum、软件信息json

Example run:
# 门禁：全部使用 build.ini 默认值
bash Omnistatestore_build.sh compile

# 版本构建：入参覆盖
export BUILD_SCENARIO=version
export jdk_version="17" OmniStateStore_branch="master" OmniStateStore_Version="1.2.0"
bash Omnistatestore_build.sh package

Options:
  -h | --help        Show this help message and exit
EOF
}

# 帮助参数解析，放脚本最前面
if [[ $# -ge 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
    usage
    exit 0
fi

# 环境变量校验函数
check_required_env() {
    SCRIPT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
    source "${SCRIPT_ROOT}/init_env.sh"
    print_config
    require_config jdk_version Product_Version OmniStateStore_branch OmniStateStore_url OmniStateStore_Version
}
# 校验入参
check_args() {
    local arg="$1"
    if [[ "${arg}" != "compile" && "${arg}" != "package" ]];then
        echo "ERROR: unsupported parameter '${arg}'" >&2
        echo "Valid parameter: compile / package" >&2
        echo "Use -h for help" >&2
        exit 1
    fi
}

function jdk17_install(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk-17.0.18
}

function jdk8_set(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk1.8.0_342
    export JRE_HOME=/opt/buildtools/bisheng-jdk1.8.0_342/jre
    export PATH=$JRE_HOME/bin:$PATH
    export CLASSPATH=${JRE_HOME}/lib:$CLASSPATH
}
# 先校验环境变量
check_required_env

if [ "${jdk_version}" = "17" ];then
    jdk17_install
else
    jdk8_set
fi

export MAVEN_HOME=/opt/buildtools/apache-maven-3.9.9
export CMAKE_ROOT=/opt/buildtools/cmake-3.28.2-linux-aarch64/share
export PATH=${MAVEN_HOME}/bin:${JAVA_HOME}/bin:$HOME/.local/bin:/usr/local/bin:$PATH
export CLASSPATH=${JAVA_HOME}/lib:$CLASSPATH
export LD_LIBRARY_PATH=/usr/local/lib:$LD_LIBRARY_PATH
export LIBRARY_PATH=/usr/local/lib:$LIBRARY_PATH
export C_INCLUDE_PATH=/usr/local/include:$C_INCLUDE_PATH
export CPLUS_INCLUDE_PATH=/usr/local/include:$CPLUS_INCLUDE_PATH
# 产物按 attach_workspace 风格落到 ${WORKSPACE}/output/<module>，由流水线统一收集归档
[ -n "${module}" ] || { echo "ERROR: module 为空，请由 CI 显式传入 module（如 openEuler22.03_JDK8）" >&2; exit 1; }
agentpath="${WORKSPACE}/output/${module}"
if [ -d "${agentpath}" ];then rm -rf ${agentpath}; fi
mkdir -p ${agentpath}

function compile_OmniStateStore(){
    git clone -b ${OmniStateStore_branch} ${OmniStateStore_url} OmniStateStore
    pushd ${WORKSPACE}/OmniStateStore/scripts && chmod 755 build.sh && bash build.sh -t release && popd
}
function OmniStateStore_Version_info(){
    touch version.txt
    echo "Product Name: Kunpeng BoostKit" >> version.txt
    echo "Product Version: ${Product_Version}" >> version.txt
    echo "Component Name: BoostKit-OmniStateStore" >> version.txt
    echo "Component Version: ${OmniStateStore_Version}" >> version.txt
}
function do_package(){
    pushd ${WORKSPACE}/OmniStateStore/dist && mv BoostKit-omnistatestore*.tar.gz BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.tar.gz
    OmniStateStore_Version_info
    zip BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.zip BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.tar.gz version.txt
    cp ${WORKSPACE}/OmniStateStore/dist/BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.zip ${agentpath} && popd
    pushd ${agentpath}
    sha256sum BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.zip > BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.zip.sha256sum
    python3 ${WORKSPACE}/OmniStream/.gitcode/scripts/collect_software_info.py ${WORKSPACE} BoostKit-omniruntime-omnistatestore-${OmniStateStore_Version}.zip
    popd
}

function OmniStateStore_build(){
    parameter="$1"
    case ${parameter} in
        "compile")
            compile_OmniStateStore
            ;;
        "package")
            compile_OmniStateStore
            do_package
            ;;
        *)
            echo "ERROR: unsupported parameter '${parameter:-<empty>}'" >&2
            usage
            exit 1
            ;;
    esac
}

check_args "$1"
OmniStateStore_build "$@"
