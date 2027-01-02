#!/bin/sh
# Плагин для Станций: jarvis-plugin-arm64.zip, jarvis-plugin-armv7.zip и jarvis-plugin-android-arm64.zip.
set -eu
cd "$(dirname "$0")"
tools="$PWD/target/zig-tools"
out="$PWD/dist"
arches=${PLUGIN_ARCHES:-arm64 armv7 android-arm64}
mkdir -p "$tools" "$out"
if [ "${arches#*android-arm64}" != "$arches" ]; then
    : "${ANDROID_NDK_HOME:=${ANDROID_NDK_ROOT:-}}"
    if [ -z "${ANDROID_NDK_HOME:-}" ]; then
        ANDROID_NDK_HOME=$(ls -d /usr/local/lib/android/sdk/ndk/* 2>/dev/null | sort -V | tail -n 1)
    fi
    test -n "$ANDROID_NDK_HOME" || { echo "android-arm64 требует ANDROID_NDK_HOME (NDK r25+)" >&2; exit 1; }
    ndk_bin=$(ls -d "$ANDROID_NDK_HOME"/toolchains/llvm/prebuilt/*/bin 2>/dev/null | head -n 1)
    test -x "$ndk_bin/aarch64-linux-android23-clang" || { echo "NDK clang не найден в $ANDROID_NDK_HOME" >&2; exit 1; }
fi
need_zig=0
case " $arches " in *" arm64 "*|*" armv7 "*) need_zig=1 ;; esac
if [ "$need_zig" = 1 ]; then
: "${ZIG:=zig}"
ZIG=$(command -v "$ZIG")
export ZIG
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
fi
for arch in $arches; do
    case "$arch" in
        arm64)
            target=aarch64-unknown-linux-musl
            export JARVIS_ZIG_TARGET=aarch64-linux-musl JARVIS_ZIG_CPU= JARVIS_CMAKE_CPU=aarch64
            ;;
        armv7)
            target=armv7-unknown-linux-musleabihf
            export JARVIS_ZIG_TARGET=arm-linux-musleabihf JARVIS_ZIG_CPU=cortex_a7 JARVIS_CMAKE_CPU=armv7
            includes=$("$tools/cc" -E -v -x c /dev/null 2>&1 | sed -n '/^#include <\.\.\.>/,/^End of search list\./s/^ \(.*\)$/-isystem "\1"/p' | tr '\n' ' ')
            export BINDGEN_EXTRA_CLANG_ARGS_armv7_unknown_linux_musleabihf="-nostdinc $includes"
            ;;
        android-arm64)
            target=aarch64-linux-android
            rustup target list --installed | grep -qx "$target" || rustup target add "$target"
            ;;
        *) echo "Unknown architecture: $arch" >&2; exit 1 ;;
    esac
    env_target=$(printf '%s' "$target" | tr - _)
    if [ "$arch" = android-arm64 ]; then
        export "CC_$env_target=$ndk_bin/aarch64-linux-android23-clang" "AR_$env_target=$ndk_bin/llvm-ar"
        export "CARGO_TARGET_$(printf '%s' "$env_target" | tr a-z A-Z)_LINKER=$ndk_bin/aarch64-linux-android23-clang"
        export "CMAKE_GENERATOR_$env_target=Ninja"
        export ANDROID_NDK_ROOT="$ANDROID_NDK_HOME" ANDROID_PLATFORM=android-23 LIBOPUS_ANDROID_PLATFORM=android-23
        export "BINDGEN_EXTRA_CLANG_ARGS_$env_target=--sysroot=\"$ndk_bin/../sysroot\""
    else
        export "CC_$env_target=$tools/cc" "AR_$env_target=$tools/ar"
        export "CMAKE_TOOLCHAIN_FILE_$env_target=$tools/toolchain.cmake" "CMAKE_GENERATOR_$env_target=Ninja"
        export JARVIS_CMAKE_CC="$tools/cc" JARVIS_CMAKE_AR="$tools/ar"
    fi
    cargo build --locked --release --target "$target" -p plugin
    python3 - "$arch" "target/$target/release/plugin" "$out/jarvis-plugin-$arch.zip" <<'EOF'
import json, sys, zipfile
arch, binary, path = sys.argv[1:]
manifest = json.load(open("plugin.json", encoding="utf-8"))
manifest["arch"] = arch
with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as package:
    package.writestr("plugin.json", json.dumps(manifest, ensure_ascii=False))
    package.write(binary, manifest["main"])
EOF
done
(cd "$out" && sha256sum jarvis-plugin-*.zip > SHA256SUMS)
