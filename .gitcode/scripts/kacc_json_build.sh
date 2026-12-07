#!/bin/bash
# This script is used to compile the kaccjson from the source code
set -e

# ===================== HELP 函数 =====================
usage() {
cat << EOF
Usage:
  bash kacc_json_build.sh [compile|package]

  compile   仅拉源码编译
  package   编译 + 产出 zip/sha256sum/软件信息 json 到 ${WORKSPACE}/output/<module>/
            （脚本本身不上传；归档由流水线平台侧收集）

Parameter resolution (highest precedence first):
  1. 显式环境变量 / workflow_dispatch 入参（版本构建、每日构建）
  2. build.ini 场景 section：[gate] | [version] | [nightly]（由 BUILD_SCENARIO 选择）
  3. build.ini [build] 默认值（门禁 PR 无法入参时即使用这一层）
  4. 脚本内置兜底

Required, no default in build.ini (must be provided as CI inputs):
  user                    Gitee username
  access                  Gitee access token / password

Optional overrides (otherwise taken from build.ini):
  kacc_json_branch        Branch name for kacc_json repo
  kacc_json_version       Version used in the packaged zip name
  OmniStream_branch       Branch name for OmniStream
  OmniStream_url          Git repo url of OmniStream
  OmniOperator_branch  Branch name for OmniOperatorJIT
  OmniOperatorJIT_url     Git repo url of OmniOperatorJIT
  jdk_version             version of jdk
  module                  产物目录名，形如 openEuler22.03_JDK17；未指定时按
                          /etc/os-release + jdk_version 推导（兼容回落）

Example run:
# 门禁：全部使用 build.ini 默认值
bash kacc_json_build.sh compile

# 版本构建：workflow_dispatch 入参覆盖
export BUILD_SCENARIO=version
export user="your_gitee_user" access="your_token"
export kacc_json_branch="release/1.2" kacc_json_version="1.2.0" jdk_version="17"
export module="openEuler22.03_JDK17"
bash kacc_json_build.sh package

Options:
  -h | --help            Show this help message and exit

Description:
  1. Clone kaccjson source and dependent repositories
  2. Prepare libboundscheck, nlohmann-json, OmniStream, OmniOperatorJIT
  3. Install BoostKit-ksl rpm package
  4. Build kaccjson by build.sh
  5. Package binaries to zip, generate sha256sum and software info json
  6. Switch jdk version
EOF
}

# 解析帮助参数
if [[ $# -ge 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
    usage
    exit 0
fi

check_env() {
    SCRIPT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
    source "${SCRIPT_ROOT}/init_env.sh"
    print_config
    require_config kacc_json_branch user access \
        OmniStream_branch OmniStream_url \
        OmniOperator_branch OmniOperatorJIT_url \
        jdk_version kacc_json_version
}
check_env

# 工具路径全部自动探测（镜像里 maven/LLVM/JDK 目录名与历史硬编码不一致）
setup_buildtools

# 产物按 attach_workspace 风格落到 ${WORKSPACE}/output/<module>，由流水线统一收集归档
[ -n "${module}" ] || { echo "ERROR: module 为空，请由 CI 显式传入 module（如 openEuler22.03_JDK8）" >&2; exit 1; }
agentpath="${WORKSPACE}/output/${module}"
if [ -d "${agentpath}" ];then rm -rf ${agentpath}; fi
mkdir -p ${agentpath}

function jdk17_install(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk-17.0.18
}

function jdk8_set(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk1.8.0_342
    export JRE_HOME=/opt/buildtools/bisheng-jdk1.8.0_342/jre
    export PATH=$JRE_HOME/bin:$PATH
    export CLASSPATH=${JRE_HOME}/lib:$CLASSPATH
}
################依赖下载 && 编译#############
function kacc_json_compile(){
    if [ "${jdk_version}" = "17" ];then
        jdk17_install
    else
        jdk8_set
    fi
    export CMAKE_ROOT=/opt/buildtools/cmake-3.28.2-linux-aarch64/share
    export PATH=/opt/buildtools/cmake-3.28.2-linux-aarch64/bin:/usr/local/bin:${JAVA_HOME}/bin:$PATH
    export CLASSPATH=${JAVA_HOME}/lib:$CLASSPATH
    export C_INCLUDE_PATH=/usr/local/include:$JAVA_HOME/include:$JAVA_HOME/include/linux:$C_INCLUDE_PATH
    export CPLUS_INCLUDE_PATH=/usr/local/include:$JAVA_HOME/include:$JAVA_HOME/include/linux:$CPLUS_INCLUDE_PATH
    git clone -b ${kacc_json_branch} https://${user}:${access}@gitee.com/kunpeng_compute/kacc_json.git KACC_JSON
    mkdir -p KACC_JSON/util
    pushd KACC_JSON/util
    git clone -b ${OmniStream_branch} ${OmniStream_url} OmniStream
    git clone -b ${OmniOperator_branch} ${OmniOperatorJIT_url} OmniOperatorJIT
    git clone https://gitee.com/openeuler/libboundscheck.git && pushd libboundscheck && git checkout tags/v1.1.16 && make && ar rcs lib/libboundscheck.a obj/*.o && popd
    git clone https://gitee.com/mirrors/nlohmann-json.git nlohmannjson && pushd nlohmannjson && git checkout tags/v3.11.3 && popd
    sed -i 's/CFLAGS = -w -c/CFLAGS = -march=armv8-a+sve -w -c/' OmniStream_Java_Basictypes/Makefile
    pushd OmniOperatorJIT/core && touch config.h && popd
    popd

    wget -q https://kunpeng-repo.obs.cn-north-4.myhuaweicloud.com/Kunpeng%20BoostKit/Kunpeng%20BoostKit%2025.2.RC1/BoostKit-ksl_2.5.2.zip
    unzip BoostKit-ksl_2.5.2.zip && sudo rpm -ivh boostkit-ksl*.rpm

    pushd KACC_JSON && sh build.sh && popd
}

###############二进制打包 && 完整性校验###########
function do_package(){
    cp -rvf KACC_JSON/include ${agentpath}
    cp -rf KACC_JSON/output/* ${agentpath}
    pushd ${agentpath}
    zip -r BoostKit-kaccjson_${kacc_json_version}.zip ./*
    sha256sum BoostKit-kaccjson_${kacc_json_version}.zip > BoostKit-kaccjson_${kacc_json_version}.zip.sha256sum
    python3 ${WORKSPACE}/OmniStream/.gitcode/scripts/collect_software_info.py ${WORKSPACE} BoostKit-kaccjson_${kacc_json_version}.zip
    popd
}

function kaccjson_build(){
    parameter="$1"
    case ${parameter} in
        "compile")
            kacc_json_compile
            ;;
        "package")
            kacc_json_compile
            do_package
            ;;
        *)
            echo "ERROR: unknown mode '${parameter:-<empty>}', expect compile|package" >&2
            usage
            exit 1
            ;;
    esac
}

kaccjson_build "$@"
