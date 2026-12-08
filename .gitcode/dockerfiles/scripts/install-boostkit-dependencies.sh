#!/bin/bash
set -euo pipefail

install_boostkit_ksl_2_5_1() {
    mkdir -p /opt/buildtools/boostkit-ksl && cd /opt/buildtools/boostkit-ksl
    wget --no-check-certificate 'https://kunpeng-repo.obs.cn-north-4.myhuaweicloud.com/Kunpeng%20BoostKit/Kunpeng%20BoostKit%2025.1.RC1/BoostKit-ksl_2.5.1.zip'
    unzip /opt/buildtools/boostkit-ksl/BoostKit-ksl_*.zip
    rpm -ivh boostkit-ksl-*.aarch64.rpm
    echo 'export C_INCLUDE_PATH=/usr/local/ksl/include:$C_INCLUDE_PATH' >> /etc/profile
    echo 'export CPLUS_INCLUDE_PATH=/usr/local/ksl/include:$CPLUS_INCLUDE_PATH' >> /etc/profile
    echo 'export LIBRARY_PATH=/usr/local/ksl/lib:$LIBRARY_PATH' >> /etc/profile
    echo 'export LD_LIBRARY_PATH=/usr/local/ksl/lib:$LD_LIBRARY_PATH' >> /etc/profile
}

install_boostkit_kaccjson_1_1_0() {
    if [[ ! -r /etc/os-release ]]; then
        echo "Unable to identify the operating system: /etc/os-release is missing." >&2
        exit 1
    fi
    . /etc/os-release
    if [[ "${ID,,}" != "openeuler" ]]; then
        echo "Unsupported operating system: ${ID:-unknown}. Only openEuler 22.03 and 24.03 are supported." >&2
        exit 1
    fi
    case "${VERSION_ID:-}" in
        22.03)
            DOWNLOAD_URL="https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/Kacc_Json/master/Daily.26.0.0.B002/openEuler22.03_JDK17/BoostKit-kaccjson_1.1.0.zip"
            ;;
        24.03)
            DOWNLOAD_URL="https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/Kacc_Json/master/Daily.26.0.0.B002/openEuler24.03_JDK8/BoostKit-kaccjson_1.1.0.zip"
            ;;
        *)
            echo "Unsupported openEuler version: ${VERSION_ID:-unknown}. Only 22.03 and 24.03 are supported." >&2
            exit 1
            ;;
    esac
    mkdir -p /opt/buildtools/boostkit-kaccjson && cd /opt/buildtools/boostkit-kaccjson
    wget --no-check-certificate "${DOWNLOAD_URL}"
    unzip /opt/buildtools/boostkit-kaccjson/BoostKit-kaccjson_1.1.0.zip
    echo 'export LIBRARY_PATH=/opt/buildtools/boostkit-kaccjson:$LIBRARY_PATH' >> /etc/profile
    echo 'export LD_LIBRARY_PATH=/opt/buildtools/boostkit-kaccjson:$LD_LIBRARY_PATH' >> /etc/profile
}

install_omnioperator_master() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone https://gitcode.com/openeuler/OmniOperator.git
    mv OmniOperator OmniOperatorJIT && cd /opt/buildtools/OmniOperatorJIT
    export OMNI_HOME=/opt/buildtools/OmniOperatorJIT
    bash /opt/buildtools/OmniOperatorJIT/build_scripts/build.sh release:java --exclude-test
    echo 'export LIBRARY_PATH=/opt/buildtools/OmniOperatorJIT/lib:$LIBRARY_PATH' >> /etc/profile
    echo 'export LD_LIBRARY_PATH=/opt/buildtools/OmniOperatorJIT/lib:$LD_LIBRARY_PATH' >> /etc/profile
}

install_omniadaptor_master() {
    mkdir -p /opt/buildtools && cd /opt/buildtools
    git clone https://atomgit.com/openeuler/OmniAdaptor.git
    cd /opt/buildtools/OmniAdaptor/omnistream/omniop-flink-extension/omni-flink-bundle/
    mvn clean package -DskipTests -Dmaven.wagon.http.ssl.insecure=true -Dmaven.wagon.http.ssl.allowall=true
}
