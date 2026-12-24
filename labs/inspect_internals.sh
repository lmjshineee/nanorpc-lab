#!/usr/bin/env bash
#
# inspect_internals.sh
# 在 macOS / Linux 上检查 C++ 对象布局、指针/引用汇编与链接重定位。
#
# 用法：bash inspect_internals.sh
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

section() {
    printf '\n========================================================================\n'
    printf '%s\n' "$1"
    printf '========================================================================\n'
}

# ----------------------------------------------------------------------------
# 1) clang 记录布局：01_vtable_inspector.cpp
# ----------------------------------------------------------------------------
section "1) 记录布局 (clang -fdump-record-layouts): 01_vtable_inspector.cpp"
layouts="$(clang++ -std=c++17 -Xclang -fdump-record-layouts -fsyntax-only 01_vtable_inspector.cpp 2>&1)"
if [[ -z "$layouts" ]]; then
    echo "(clang 未输出记录布局)"
else
    # 只展示前 60 行，避免输出过长
    awk 'NR <= 60' <<< "$layouts"
fi

# ----------------------------------------------------------------------------
# 2) 指针对比引用：-O0 汇编
# ----------------------------------------------------------------------------
section "2) 指针 vs 引用 -O0 汇编对比: 03_ptr_vs_ref_asm.cpp"
clang++ -std=c++17 -O0 -S -o /tmp/ptr_ref_O0.s 03_ptr_vs_ref_asm.cpp

# 从汇编文件提取某个符号的完整函数块（从 label 到 .cfi_endproc 或 .Lfunc_end）
extract_asm_block() {
    local file="$1"
    local symbol="$2"
    awk -v sym="$symbol" '
        $0 ~ ("^" sym ":") { in_block = 1 }
        !in_block { next }
        /^[.]Lfunc_end/ { exit }
        { print }
        /\.cfi_endproc/ { exit }
    ' "$file"
}

# macOS Mach-O 符号带下划线前缀（_add_via_ptr），Linux ELF 没有
if grep -q '^_add_via_ptr:' /tmp/ptr_ref_O0.s; then
    PREFIX="_"
else
    PREFIX=""
fi

ptr_asm="$(extract_asm_block /tmp/ptr_ref_O0.s "${PREFIX}add_via_ptr")"
ref_asm="$(extract_asm_block /tmp/ptr_ref_O0.s "${PREFIX}add_via_ref")"

if [[ -z "$ptr_asm" || -z "$ref_asm" ]]; then
    echo "(未能按符号提取汇编块，显示前 80 行汇编)"
    awk 'NR <= 80' /tmp/ptr_ref_O0.s
else
    printf '%-58s | %s\n' "${PREFIX}add_via_ptr" "${PREFIX}add_via_ref"
    printf '%-58s-+-%s\n' \
        "----------------------------------------------------------" \
        "----------------------------------------------------------"
    paste -d'|' \
        <(awk '{ printf "%-58s\n", $0 }' <<< "$ptr_asm") \
        <(printf '%s\n' "$ref_asm")
fi

# ----------------------------------------------------------------------------
# 3) 名字修饰（Name Mangling）与链接重定位
# ----------------------------------------------------------------------------
section "3) 链接与重定位: 04_link_relocation/"
clang++ -std=c++17 -c 04_link_relocation/math_provider.cpp -o /tmp/math_provider.o
clang++ -std=c++17 -c 04_link_relocation/caller_main.cpp -o /tmp/caller_main.o

for obj in /tmp/math_provider.o /tmp/caller_main.o; do
    echo
    echo "--- $obj: nm 原始符号表（符号类型：U=未定义引用，T=已定义代码，W=弱定义，w=弱引用）---"
    nm "$obj"
    echo "--- $obj: nm | c++filt（反修饰 / demangle）---"
    nm "$obj" | c++filt
done

echo
echo "--- U / T / W 关键符号汇总（已 demangle）---"
for obj in /tmp/math_provider.o /tmp/caller_main.o; do
    echo "[$obj]"
    nm "$obj" | awk '
        NF == 3 { type = $2; sym = $3 }
        NF == 2 { type = $1; sym = $2 }
        type ~ /^(U|T|W|w)$/ { printf "  %-2s %s\n", type, sym }
    ' | c++filt
done

# 链接生成可执行文件（链接器负责把目标文件中的重定位占位符改写为真实地址）
clang++ -std=c++17 /tmp/caller_main.o /tmp/math_provider.o -o /tmp/lab04_bin

# 只提取 main 函数的反汇编（兼容 GNU objdump 的 <main>: 与 Mach-O 的 _main: 标签）
show_main_disasm() {
    local file="$1"
    local full filtered
    full="$(objdump -d -r "$file")"
    filtered="$(awk '
        function is_main_header(line) {
            return line ~ /^[0-9a-fA-F]+ <_?main>:$/ || line ~ /^_?main:$/
        }
        function is_any_label(line) {
            return line ~ /^[0-9a-fA-F]+ <.*>:$/ || line ~ /^[^[:space:]#;].*:$/
        }
        !started && is_main_header($0) { started = 1; print; next }
        started && is_any_label($0) && !is_main_header($0) { exit }
        started { print }
    ' <<< "$full")"
    if [[ -n "$filtered" ]]; then
        printf '%s\n' "$filtered"
    else
        echo "(未能提取 main，显示前 60 行反汇编)"
        awk 'NR <= 60' <<< "$full"
    fi
}

echo
echo "--- 未链接目标文件 /tmp/caller_main.o 的 main: 外部符号仍是重定位占位符 (objdump -d -r) ---"
show_main_disasm /tmp/caller_main.o

echo
echo "--- 已链接可执行文件 /tmp/lab04_bin 的 main: 占位符已被链接器填成真实地址 (objdump -d -r) ---"
show_main_disasm /tmp/lab04_bin
