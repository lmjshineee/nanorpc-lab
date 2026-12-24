// math_provider.cpp
//
// 供 caller_main.cpp 链接的提供方翻译单元，用来演示：
//   - 全局变量（.data）跨翻译单元引用 -> 链接期重定位
//   - C++ 函数重载 -> Name Mangling（Itanium ABI 符号名不同）
//   - extern "C" 函数 -> 不修饰的 C ABI 符号名
//   - weak 弱符号 -> 默认实现可被同名的强定义覆盖
//
// 编译：clang++ -std=c++17 -Wall -Wextra -Wpedantic -c math_provider.cpp -o /tmp/math_provider.o

// 已初始化全局变量，位于 .data 段；caller 通过重定位（如 R_X86_64_PC32 / ARM64_ADR_GOT_PAGE）
// 引用同一份存储。
int g_shared_bias = 7;

// C++ 重载函数 1：Itanium ABI 修饰名 _Z12compute_scorei（int 参数编码为 i）
int compute_score(int x) {
    return x * 2 + g_shared_bias;
}

// C++ 重载函数 2：Itanium ABI 修饰名 _Z12compute_scored（double 参数编码为 d）
double compute_score(double x) {
    return x * 2.5 + static_cast<double>(g_shared_bias);
}

// extern "C" 禁止 Name Mangling，导出符号名就是 c_abi_func（macOS 额外前缀 _）
extern "C" int c_abi_func(int x) {
    return x + 100;
}

// weak 弱符号：如果链接时其他目标文件提供了同名的强符号，则以强符号为准；
// 否则使用本默认实现。nm 中显示为 W（弱定义符号）。
__attribute__((weak)) int plugin_hook() {
    return 10;
}
