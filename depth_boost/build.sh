#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ ${1:-} == --help ]]; then
    echo "Usage: bash $0 [Maven options]"
    echo "Environment: JAVA_HOME, MVN (default mvn), JOBS (default 4)"
    echo "Builds and checks a Linux AArch64 Agent JAR with both native libraries."
    exit 0
fi
if [[ $(uname -s) != Linux || $(uname -m) != aarch64 ]]; then
    echo "Build on Linux AArch64 with SVE instructions." >&2
    exit 1
fi

maven=${MVN:-mvn}
jobs=${JOBS:-4}
[[ "$jobs" =~ ^[1-9][0-9]*$ ]] || { echo "JOBS must be a positive integer." >&2; exit 1; }
for tool in "$maven" cmake nm ldd flock; do
    command -v "$tool" >/dev/null || { echo "Missing build tool: $tool" >&2; exit 1; }
done

if [[ -z ${JAVA_HOME:-} ]]; then
    javac_path=$(command -v javac) || { echo "Set JAVA_HOME to a full JDK." >&2; exit 1; }
    JAVA_HOME=$(dirname -- "$(dirname -- "$(readlink -f -- "$javac_path")")")
fi
export JAVA_HOME
export PATH="$JAVA_HOME/bin:$PATH"
for tool in java javac jar; do
    [[ -x "$JAVA_HOME/bin/$tool" ]] || { echo "Missing JDK tool: $JAVA_HOME/bin/$tool" >&2; exit 1; }
done

mkdir -p "$root/build" "$root/dist"
exec 9>"$root/build/build.lock"
flock -n 9 || { echo "Another build is running in $root." >&2; exit 1; }

"$maven" -B -f "$root/java/pom.xml" -DskipTests clean package "$@"
version=$(sed -n 's/^[[:space:]]*<version>\([^<]*\)<\/version>.*/\1/p' "$root/java/pom.xml" | head -1)
agent="$root/java/target/flink-tnel-$version.jar"
headers="$root/java/target/headers"
[[ -f "$agent" ]] || { echo "Missing Agent JAR: $agent" >&2; exit 1; }

cmake -S "$root/cpp" -B "$root/build/native" -DCMAKE_BUILD_TYPE=Release \
    -DJNI_HEADERS_DIR="$headers"
cmake --build "$root/build/native" --parallel "$jobs"
regex="$root/build/native/libregex.so"
stringvalue="$root/build/native/libflink_stringvalue_sve.so"

# Check the Java-declared JNI contract against the actual shared library exports.
check_jni_exports() {
    local library=$1
    local exports=$2
    shift 2
    nm -D --defined-only "$library" | awk '{print $3}' >"$exports"
    while read -r symbol; do
        grep -Fxq "$symbol" "$exports" || {
            echo "Missing JNI entry point in $library: $symbol" >&2
            exit 1
        }
    done < <(sed -n 's/^JNIEXPORT.*JNICALL \(Java_[^( ]*\).*/\1/p' "$@")
}
check_jni_exports "$regex" "$root/build/native-exports.txt" \
    "$headers/com_huawei_boostkit_omnistream_IsBlankHelper.h" \
    "$headers/com_huawei_boostkit_omnistream_LowerCaseHelper.h"
check_jni_exports "$stringvalue" "$root/build/stringvalue-exports.txt" \
    "$headers/org_apache_flink_types_StringValueHelper.h"
{
    ldd "$regex"
    ldd "$stringvalue"
} >"$root/build/native-dependencies.txt"
if grep -q 'not found' "$root/build/native-dependencies.txt"; then
    cat "$root/build/native-dependencies.txt" >&2
    exit 1
fi

stage=$(mktemp -d "$root/build/package.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
package="boostkit-omnistream-depth-boost.jar"
metadata="META-INF/depth-boost"
stringvalue_resource="native/linux-aarch64/libflink_stringvalue_sve.so"
mkdir -p "$stage/$metadata/linux-aarch64" "$stage/native/linux-aarch64"
cp -- "$regex" "$stage/$metadata/linux-aarch64/libregex.so"
cp -- "$stringvalue" "$stage/$stringvalue_resource"
cp -- "$root/README.md" "$stage/$metadata/"
(
    cd -- "$stage"
    "$JAVA_HOME/bin/jar" xf "$agent" META-INF/MANIFEST.MF
)
grep -q '^Premain-Class: com.huawei.boostkit.omnistream.MethodReplacerAgent' "$stage/META-INF/MANIFEST.MF"

{
    date -u +%FT%TZ
    uname -sm
    "$JAVA_HOME/bin/java" -version
    cmake --version | head -1
    echo "JNI exports, native dependencies and Agent manifest checks passed."
} >"$stage/$metadata/BUILD_INFO.txt" 2>&1
cp -- "$agent" "$stage/$package"
"$JAVA_HOME/bin/jar" uf "$stage/$package" -C "$stage" "$metadata" -C "$stage" "$stringvalue_resource"
mv -f -- "$stage/$package" "$root/dist/"
echo "Package: $root/dist/$package"
