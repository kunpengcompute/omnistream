#!/bin/bash
# 统一配置加载器：供门禁 / 版本构建 / 每日构建三类场景共用。
# 取值优先级：CI 显式入参(环境变量) > 场景 section > [build] 默认值 > 脚本内置兜底。
# 门禁(PR)无法手动入参，因此环境变量为空时自然回落到 build.ini 默认值。

set -e

SCRIPT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "${SCRIPT_ROOT}/../.." && pwd)
INI_FILE="${INI_FILE:-${REPO_ROOT}/build.ini}"

# 需要在三类场景间统一解析的配置项
CONFIG_KEYS="
depends_on_ksl depends_on_OmniOperator depends_on_OmniStateStore depends_on_kacc_json
kacc_json_branch kacc_json_version
OmniStream_branch OmniStream_url OmniStream_Version
OmniOperator_branch OmniOperatorJIT_url OmniOperatorJIT_Version
OmniStateStore_branch OmniStateStore_url OmniStateStore_Version
OmniAdaptor_branch OmniAdaptor_url componentVersion
jdk_version num_cpus OMNI_COMPILER_THREAD_COUNT Compiler_type
user access
"

get_ini() {
    local section="$1"
    local key="$2"
    [[ -f "${INI_FILE}" ]] || return 0
    awk -v sec="${section}" -v k="${key}" '
        /^\[.*\]/ { in_sec=($0 == "[" sec "]") }
        in_sec && match($0, "^[[:space:]]*" k "[[:space:]]*=[[:space:]]*(.*)", arr) {
            gsub(/[[:space:]]+$/, "", arr[1])
            gsub(/^["\047]|["\047]$/, "", arr[1])
            print arr[1]
            exit
        }
    ' "${INI_FILE}"
}

# 最后一层兜底：build.ini 缺键时仍可跑通最小闭环
_default_value() {
    case "$1" in
        num_cpus) echo "32" ;;
        OMNI_COMPILER_THREAD_COUNT) echo "32" ;;
        Compiler_type) echo "Default" ;;
        depends_on_ksl | depends_on_OmniOperator | depends_on_OmniStateStore | depends_on_kacc_json) echo "no" ;;
        *) echo "" ;;
    esac
}

# 敏感项：仅在使用时校验，不打印明文
_is_secret_key() {
    case "$1" in
        user | access | *token* | *password* | *secret*) return 0 ;;
        *) return 1 ;;
    esac
}

# load_build_config [gate|version|nightly]
# 未知或缺省场景只读 [build]，行为等同于纯默认值。
load_build_config() {
    local scenario="${1:-${BUILD_SCENARIO:-}}"
    case "${scenario}" in
        gate | version | nightly) ;;
        *) scenario="" ;;
    esac
    export BUILD_SCENARIO="${scenario:-build}"

    local key value origin traced
    for key in ${CONFIG_KEYS}; do
        # 调用脚本普遍开了 set -x，敏感项必须在关断 echo 后再读取/导出，否则明文进构建日志
        traced=0
        if _is_secret_key "${key}"; then
            [[ $- == *x* ]] && traced=1
            set +x
        fi
        value="${!key:-}"
        origin="env"
        if [[ -z "${value}" && -n "${scenario}" ]]; then
            value="$(get_ini "${scenario}" "${key}")"
            origin="[${scenario}]"
        fi
        if [[ -z "${value}" ]]; then
            value="$(get_ini build "${key}")"
            origin="[build]"
        fi
        if [[ -z "${value}" ]]; then
            value="$(_default_value "${key}")"
            origin="builtin"
        fi
        [[ -z "${value}" ]] && origin="unset"
        export "${key}=${value}"
        CONFIG_SOURCES["${key}"]="${origin}"
        [[ ${traced} -eq 1 ]] && set -x
    done

    compute_module

    # WORKSPACE：脚本内以 ${WORKSPACE}/OmniStream 引用源码目录（Jenkins 时代的仓库父目录约定）。
    # GitCode Action 没有 WORKSPACE，按候选目录探测，避免误用任务 cwd。
    local candidate
    for candidate in "${WORKSPACE:-}" "${REPO_ROOT%/*}" "$(pwd)"; do
        [[ -n "${candidate}" && -d "${candidate}/OmniStream" ]] && { export WORKSPACE="${candidate}"; return 0; }
    done
    echo "ERROR: 未找到 \${WORKSPACE}/OmniStream 源码目录（已尝试：${WORKSPACE:-<unset>}、${REPO_ROOT%/*}、$(pwd)）" >&2
    echo "       请把 checkout path 设置为 OmniStream" >&2
    exit 1
}

# require_config key... —— 场景必填项缺失时一次性列出并退出
require_config() {
    local missing=()
    local key restore_x=0
    [[ $- == *x* ]] && { restore_x=1; set +x; }
    for key in "$@"; do
        [[ -z "${!key:-}" ]] && missing+=("${key}")
    done
    if [[ ${#missing[@]} -gt 0 ]]; then
        echo "ERROR: required config is empty: ${missing[*]}" >&2
        echo "       pass it as an env var (CI input) or set it in build.ini ([build] as default)" >&2
        exit 1
    fi
    [[ ${restore_x} -eq 1 ]] && set -x
    return 0
}

print_config() {
    # 调用脚本普遍 set -x，取值过程本身会把敏感项明文写进日志，必须整段关断 trace
    local restore_x=0
    [[ $- == *x* ]] && { restore_x=1; set +x; }
    echo "===== build config (scenario=${BUILD_SCENARIO}) ====="
    echo "INI_FILE=${INI_FILE}"
    echo "WORKSPACE=${WORKSPACE}"
    local key shown
    for key in ${CONFIG_KEYS}; do
        shown="${!key:-}"
        _is_secret_key "${key}" && [[ -n "${shown}" ]] && shown="***"
        printf '  %-28s %-8s %s\n' "${key}" "(${CONFIG_SOURCES[$key]:-unset})" "${shown:-<empty>}"
    done
    echo "module      = ${module:-<empty>}"
    echo "==============================================="
    [[ ${restore_x} -eq 1 ]] && set -x
    return 0
}

# 编译脚本末尾会统计 ccache；镜像未装 ccache 时不应让构建失败
set_ccache() {
    mkdir -p /home/jenkins/agent/build_cache/.ccache
    sudo chown -R jenkins:jenkins /home/jenkins/agent/build_cache
    sudo chmod -R 755 /home/jenkins/agent/build_cache
    command -v ccache >/dev/null 2>&1 || return 0
    export CCACHE_DIR="/home/jenkins/agent/build_cache/.ccache"
    mkdir -p "${CCACHE_DIR}"
    ccache -M 0 >/dev/null 2>&1 || true
    export CCACHE_COMPRESS=true
    export CCACHE_HASHDIR=true
    export PATH="${CCACHE_DIR}/bin:$PATH"
    export PATH="/usr/lib64/ccache:$PATH"
}

# module 标识：openEuler22.03_JDK8 这类目录名，决定产物归档目录 output/<module>
# 版本构建工作流会显式传入；未传时由 /etc/os-release 的 PRETTY_NAME 与 jdk_version 推导作为兼容回落
compute_module() {
    local pretty os_ver=""
    # os_version 独立推导：OmniStream_build.sh 解 OmniOperator 包时按 ${os_version}_JDK* 目录名取值，
    # 不能因为 CI 显式传了 module 就跳过
    if [[ -r /etc/os-release ]]; then
        pretty=$(grep PRETTY_NAME /etc/os-release | cut -d= -f2)
        os_ver=$(printf '%s' "${pretty}" | sed -E 's/"([A-Za-z0-9]+) ([0-9]+\.[0-9]+).*/\1\2/')
        [[ "${os_ver}" == "${pretty}" || -z "${os_ver}" ]] && os_ver=$(printf '%s' "${pretty}" | tr -d '"()' | awk '{print $1 $2}')
    else
        echo "WARN: 无 /etc/os-release，os_version 置空" >&2
    fi
    export os_version="${os_ver}"
    # 允许 CI 显式传入 module（每个组合任务写死一个），否则由系统版本推导
    if [[ -z "${module:-}" && -n "${jdk_version:-}" ]]; then
        export module="${os_ver:+${os_ver}_JDK${jdk_version}}"
    fi
}

# 在候选 glob 中取版本号最大的已存在目录，避免依赖 buildtools 的固定命名
find_tool_dir() {
    local pattern hit
    for pattern in "$@"; do
        [[ -n "${pattern}" ]] || continue
        hit=$(ls -d ${pattern} 2>/dev/null | sort -V | tail -1) || hit=""
        [[ -n "${hit}" && -d "${hit}" ]] && { printf '%s' "${hit}"; return 0; }
    done
    return 1
}

# 构建工具路径自动探测：镜像里 maven/LLVM/JDK 的目录名与历史硬编码并不总一致
setup_buildtools() {
    local root="${BUILDTOOLS_ROOT:-/opt/buildtools}"
    local jdk_home maven_home llvm_home cmake_root protobuf_home

    if [[ "${jdk_version}" == "17" ]]; then
        jdk_home=$(find_tool_dir "${root}/bisheng-jdk-17*" "${root}/*jdk*17*" '/usr/local/bisheng-jdk-17*' "${JAVA_HOME:-}") || jdk_home=""
    else
        jdk_home=$(find_tool_dir "${root}/bisheng-jdk1.8*" "${root}/*jdk*1.8*" "${root}/*jdk*8*" "${JAVA_HOME:-}") || jdk_home=""
    fi
    [[ -n "${jdk_home}" ]] || { echo "ERROR: 未找到 JDK${jdk_version}（候选：${root}/*jdk*）" >&2; return 1; }
    export JAVA_HOME="${jdk_home}"
    if [[ -x "${JAVA_HOME}/jre/bin/java" ]]; then
        export JRE_HOME="${JAVA_HOME}/jre"
    else
        export JRE_HOME="${JAVA_HOME}"
    fi

    maven_home=$(find_tool_dir "${root}/apache-maven/apache-maven-*" "${root}/apache-maven-*" "${root}/*maven*") || maven_home=""
    [[ -n "${maven_home}" ]] || echo "WARN: 未找到 maven，MAVEN_HOME 留空" >&2
    export MAVEN_HOME="${maven_home}"

    # LLVM 可能装在 ${root}/LLVM-* 或 make install 到 /usr/local
    llvm_home=$(find_tool_dir "${root}/LLVM-*" "${root}/llvm-*" '/usr/lib/llvm*') || llvm_home="/usr/local"
    export LLVM_HOME="${llvm_home}"

    cmake_root=$(find_tool_dir "${root}/cmake-*-linux-aarch64" "${root}/cmake-*") || cmake_root=""
    export CMAKE_ROOT="${cmake_root:+${cmake_root}/share}"

    protobuf_home=$(find_tool_dir "${root}/Protobuf-*" "${root}/protobuf-*") || protobuf_home=""
    export PROTOBUF_HOME="${protobuf_home}"

    export PATH="${cmake_root:+${cmake_root}/bin}:${LLVM_HOME}/bin:${MAVEN_HOME:+${MAVEN_HOME}/bin}:${PROTOBUF_HOME:+${PROTOBUF_HOME}/bin}:${JAVA_HOME}/bin:${PATH}"
    export CLASSPATH="${JAVA_HOME}/lib:${JRE_HOME}/lib:${CLASSPATH:-}"
    export LD_LIBRARY_PATH="${PROTOBUF_HOME:+${PROTOBUF_HOME}/lib}:${LLVM_HOME}/lib:/usr/local/lib:/usr/local/lib64:${LD_LIBRARY_PATH:-}"
    export LIBRARY_PATH="${PROTOBUF_HOME:+${PROTOBUF_HOME}/lib}:${LLVM_HOME}/lib:/usr/local/lib:/usr/local/lib64:${LIBRARY_PATH:-}"
    export C_INCLUDE_PATH="${LLVM_HOME}/include:${JAVA_HOME}/include:${JAVA_HOME}/include/linux:/usr/local/include:${C_INCLUDE_PATH:-}"
    export CPLUS_INCLUDE_PATH="${LLVM_HOME}/include:${JAVA_HOME}/include:${JAVA_HOME}/include/linux:/usr/local/include:${CPLUS_INCLUDE_PATH:-}"

    echo "===== buildtools detected ====="
    echo "JAVA_HOME   = ${JAVA_HOME}"
    echo "MAVEN_HOME  = ${MAVEN_HOME:-<none>}"
    echo "LLVM_HOME   = ${LLVM_HOME}"
    echo "CMAKE_ROOT  = ${CMAKE_ROOT:-<none>}"
    echo "PROTOBUF_HOME = ${PROTOBUF_HOME:-<none>}"
}

declare -A CONFIG_SOURCES
# 场景只由 BUILD_SCENARIO 环境变量决定，避免误读调用脚本的位置参数
load_build_config "${BUILD_SCENARIO:-}"
