// caller_main.cpp
//
// 链接方翻译单元：只包含外部符号声明，自己编译出的 .o 中这些符号是
// 未定义引用（nm 中显示为 U / w），重定位项留待链接器填充真实地址。
// 与 math_provider.cpp 链接后生成自包含的可执行测试程序。
//
// 编译：clang++ -std=c++17 -Wall -Wextra -Wpedantic -c caller_main.cpp -o /tmp/caller_main.o
// 链接：clang++ -std=c++17 /tmp/caller_main.o /tmp/math_provider.o -o /tmp/lab04_bin

#include <cassert>
#include <iostream>

// 来自 math_provider.cpp 的声明（链接期解析）
extern int g_shared_bias;

// 两个重载的 C++ 函数声明：编译器据此生成不同的修饰名引用
int compute_score(int x);
double compute_score(double x);

// C ABI 函数声明：符号名保持 c_abi_func
extern "C" int c_abi_func(int x);

// weak 声明：允许在未提供实现时由链接器解析为 0（此处 provider 提供了默认实现）
__attribute__((weak)) int plugin_hook();

int main() {
    std::cout << "g_shared_bias = " << g_shared_bias << " (expect 7)\n";
    assert(g_shared_bias == 7);

    const int int_score = compute_score(5);
    const double double_score = compute_score(2.5);
    const int c_result = c_abi_func(5);
    const int hook_result = plugin_hook();

    std::cout << "compute_score(5)   = " << int_score << " (expect 17)\n"
              << "compute_score(2.5) = " << double_score << " (expect 13.25)\n"
              << "c_abi_func(5)      = " << c_result << " (expect 105)\n"
              << "plugin_hook()      = " << hook_result << " (expect 10)\n";

    assert(int_score == 17);
    assert(double_score == 13.25);
    assert(c_result == 105);
    assert(hook_result == 10);

    // 验证 g_shared_bias 与 provider 共享同一份存储：
    // 修改后 provider 中的 compute_score 立即感知到新值（重定位指向同一地址）。
    g_shared_bias = 9;
    assert(compute_score(10) == 29);
    g_shared_bias = 7;
    assert(compute_score(10) == 27);

    std::cout << "\nAll linking/relocation assertions passed.\n";
    return 0;
}
