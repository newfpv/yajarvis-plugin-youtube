#!/bin/sh
# Плагин для архитектур Станций:
#   linux  — jarvis-plugin-arm64.zip и jarvis-plugin-armv7.zip (musl, zig cc);
#   android — jarvis-plugin-android-arm64.zip (Станция Макс, NDK, bionic).
# Набор архитектур задаётся PLUGIN_ARCHES (по умолчанию: arm64 armv7).
set -eu
cd "$(dirname "$0")"
: "${ZIG:=zig}"
out="$PWD/dist"
mkdir -p "$out"

# Кросс-компилятор zig генерится лениво: он нужен только musl-таргетам (arm64/armv7),
# android-сборка работает напрямую на NDK и zig не требует.
zig_ready=0
zig_tools() {
    if [ "$zig_ready" = 1 ]; then return 0; fi
    ZIG=$(command -v "$ZIG") || { echo "build.sh: для musl-сборки нужен zig (установьте zig или задайте ZIG)" >&2; exit 1; }
    export ZIG
    tools="$PWD/target/zig-tools"
    mkdir -p "$tools"
    cat > "$tools/cc" <<'EOF'
#!/bin/sh
original=$#
while [ "$original" -gt 0 ]; do
    case "$1" in --target=*) ;; *) set -- "$@" "$1" ;; esac
    shift
    original=$((original - 1))
done
exec "$ZIG" cc -target "$JARVIS_ZIG_TARGET" ${JARVIS_ZIG_CPU:+-mcpu="$JARVIS_ZIG_CPU"} "$@"
EOF
    printf '#!/bin/sh\nexec "$ZIG" ar "$@"\n' > "$tools/ar"
    chmod +x "$tools/cc" "$tools/ar"
    cat > "$tools/toolchain.cmake" <<'EOF'
# Тот же кросс-компилятор (zig cc) для Opus, ring и Lua.
set(CMAKE_SYSTEM_NAME Linux)
set(CMAKE_TRY_COMPILE_TARGET_TYPE STATIC_LIBRARY)
set(CMAKE_SYSTEM_PROCESSOR "$ENV{JARVIS_CMAKE_CPU}")
set(CMAKE_C_COMPILER "$ENV{JARVIS_CMAKE_CC}")
set(CMAKE_CXX_COMPILER "$ENV{JARVIS_CMAKE_CC}")
set(CMAKE_ASM_COMPILER "$ENV{JARVIS_CMAKE_CC}")
set(CMAKE_AR "$ENV{JARVIS_CMAKE_AR}")
set(CMAKE_RANLIB "" CACHE FILEPATH "Zig ar writes the archive index")
EOF
    zig_ready=1
}

for arch in ${PLUGIN_ARCHES:-arm64 armv7}; do
    json_arch="$arch"
    asset="$arch"
    case "$arch" in
        arm64)
            zig_tools
            target=aarch64-unknown-linux-musl
            export JARVIS_ZIG_TARGET=aarch64-linux-musl JARVIS_ZIG_CPU= JARVIS_CMAKE_CPU=aarch64
            cc="$tools/cc"; ar="$tools/ar"; tcmake="$tools/toolchain.cmake"
            ;;
        armv7)
            zig_tools
            target=armv7-unknown-linux-musleabihf
            export JARVIS_ZIG_TARGET=arm-linux-musleabihf JARVIS_ZIG_CPU=cortex_a7 JARVIS_CMAKE_CPU=armv7
            includes=$("$tools/cc" -E -v -x c /dev/null 2>&1 | sed -n '/^#include <\.\.\.>/,/^End of search list\./s/^ \(.*\)$/-isystem "\1"/p' | tr '\n' ' ')
            export BINDGEN_EXTRA_CLANG_ARGS_armv7_unknown_linux_musleabihf="-nostdinc $includes"
            cc="$tools/cc"; ar="$tools/ar"; tcmake="$tools/toolchain.cmake"
            ;;
        android)
            # Станция Макс: Android ARM64 (bionic). Колонке важнее скорость, чем размер,
            # поэтому вместо opt-level=z/lto=fat/cgu=1 — opt-level=1, без fat-LTO, cgu=16.
            ndk="${ANDROID_NDK_HOME:-${ANDROID_NDK_ROOT:-}}"
            if [ -z "$ndk" ]; then
                echo "build.sh: android-таргет требует ANDROID_NDK_HOME (или ANDROID_NDK_ROOT)" >&2
                exit 1
            fi
            target=aarch64-linux-android
            pre=$(echo "$ndk"/toolchains/llvm/prebuilt/*)
            bin="$pre/bin"
            res=$(echo "$pre"/lib/clang/*)
            export ANDROID_NDK_HOME="$ndk" ANDROID_NDK_ROOT="$ndk"
            export ANDROID_ABI=arm64-v8a ANDROID_PLATFORM=android-26
            export CC_aarch64_linux_android="$bin/aarch64-linux-android26-clang"
            export CXX_aarch64_linux_android="$bin/aarch64-linux-android26-clang++"
            export AR_aarch64_linux_android="$bin/llvm-ar"
            export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$bin/aarch64-linux-android26-clang"
            export CARGO_TARGET_AARCH64_LINUX_ANDROID_RUSTFLAGS='-C link-arg=-Wl,-z,max-page-size=16384'
            export BINDGEN_EXTRA_CLANG_ARGS="--target=aarch64-linux-android26 --sysroot=$pre/sysroot -resource-dir=$res"
            cc="$bin/aarch64-linux-android26-clang"; ar="$bin/llvm-ar"
            tcmake="$ndk/build/cmake/android.toolchain.cmake"
            json_arch=arm64
            asset=android-arm64
            ;;
        *) echo "Unknown architecture: $arch" >&2; exit 1 ;;
    esac
    env_target=$(printf '%s' "$target" | tr - _)
    export "CC_$env_target=$cc" "AR_$env_target=$ar"
    export "CMAKE_TOOLCHAIN_FILE_$env_target=$tcmake" "CMAKE_GENERATOR_$env_target=Ninja"
    export JARVIS_CMAKE_CC="$cc" JARVIS_CMAKE_AR="$ar"
    if [ "$arch" = android ]; then
        CARGO_PROFILE_RELEASE_OPT_LEVEL=1 CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
            cargo build --locked --release --target "$target" -p plugin
    else
        cargo build --locked --release --target "$target" -p plugin
    fi
    python3 - "$json_arch" "target/$target/release/plugin" "$out/jarvis-plugin-$asset.zip" <<'EOF'
import json, sys, zipfile
json_arch, binary, path = sys.argv[1:]
manifest = json.load(open("plugin.json", encoding="utf-8"))
manifest["arch"] = json_arch
with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as package:
    package.writestr("plugin.json", json.dumps(manifest, ensure_ascii=False))
    package.write(binary, manifest["main"])
EOF
done
(cd "$out" && sha256sum jarvis-plugin-*.zip > SHA256SUMS)
