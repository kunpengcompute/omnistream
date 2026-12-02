#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ ${1:-} == --help ]]; then
    echo "Usage: bash $0 [Maven options]"
    echo "Environment: JAVA_HOME, MVN (default mvn), JOBS (default 4), PCRE2_LICENSE_FILE"
    echo "Builds and checks a Linux AArch64 Agent JAR containing libregex.so."
    exit 0
fi
if [[ $(uname -s) != Linux || $(uname -m) != aarch64 ]]; then
    echo "Build on Linux AArch64 with SVE and CRC instructions." >&2
    exit 1
fi

maven=${MVN:-mvn}
jobs=${JOBS:-4}
[[ "$jobs" =~ ^[1-9][0-9]*$ ]] || { echo "JOBS must be a positive integer." >&2; exit 1; }
for tool in "$maven" cmake nm ldd flock; do
    command -v "$tool" >/dev/null || { echo "Missing build tool: $tool" >&2; exit 1; }
done

pcre2_license=${PCRE2_LICENSE_FILE:-}
if [[ -z "$pcre2_license" ]]; then
    for candidate in /usr/share/doc/pcre2/LICENCE /usr/share/licenses/pcre2/LICENCE \
            /usr/share/doc/libpcre2-16-0/copyright; do
        if [[ -r "$candidate" ]]; then
            pcre2_license=$candidate
            break
        fi
    done
fi
[[ -f "$pcre2_license" && -r "$pcre2_license" ]] || {
    echo "Set PCRE2_LICENSE_FILE to the license of the linked PCRE2-16 library." >&2
    exit 1
}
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
native="$root/build/native/libregex.so"

# Check the Java-declared JNI contract against the actual shared library exports.
nm -D --defined-only "$native" | awk '{print $3}' >"$root/build/native-exports.txt"
while read -r symbol; do
    grep -Fxq "$symbol" "$root/build/native-exports.txt" || {
        echo "Missing JNI entry point: $symbol" >&2
        exit 1
    }
done < <(sed -n 's/^JNIEXPORT.*JNICALL \(Java_[^( ]*\).*/\1/p' "$headers/"*.h)
ldd "$native" >"$root/build/native-dependencies.txt"
if grep -q 'not found' "$root/build/native-dependencies.txt"; then
    cat "$root/build/native-dependencies.txt" >&2
    exit 1
fi
if grep -q 'libpcre2' "$root/build/native-dependencies.txt"; then
    echo "libregex.so must link PCRE2-16 statically for the single JAR." >&2
    exit 1
fi

stage=$(mktemp -d "$root/build/package.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
package="flink-tnel-$version-linux-aarch64.jar"
metadata="META-INF/depth-boost"
mkdir -p "$stage/$metadata/linux-aarch64"
cp -- "$native" "$stage/$metadata/linux-aarch64/libregex.so"
cp -- "$root/README.md" "$root/java/AGENT_CONFIG.md" "$stage/$metadata/"
cp -- "$pcre2_license" "$stage/$metadata/PCRE2-LICENSE.txt"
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
"$JAVA_HOME/bin/jar" uf "$stage/$package" -C "$stage" "$metadata"
mv -f -- "$stage/$package" "$root/dist/"
echo "Package: $root/dist/$package"
