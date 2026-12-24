// 03_ptr_vs_ref_asm.cpp
//
// 目标：比较指针与引用的语义与底层实现：
//   1) sizeof(PtrBox) == sizeof(RefBox) == sizeof(void*)：引用在二进制层面通常就是指针
//   2) 用 -O0 -S 观察 add_via_ptr 与 add_via_ref 生成的汇编指令完全一致：
//      都是“从第一个参数寄存器取地址 -> load -> add -> store”
//   3) 引用与指针的差异主要在编译期语义：
//      - 引用必须初始化，且初始化后不能重新绑定（非可赋值对象）
//      - 不存在“空引用”（合法程序中引用必然绑定到对象），无需运行时判空
//      - 引用仍可能在对象生命周期结束后悬空，这与指针相同，需程序员保证
//
// 编译：clang++ -std=c++17 -Wall -Wextra -Wpedantic 03_ptr_vs_ref_asm.cpp -o lab03_ptr_ref
// 汇编：clang++ -std=c++17 -O0 -S 03_ptr_vs_ref_asm.cpp -o ptr_ref_O0.s

#include <cassert>
#include <cstdint>
#include <iostream>

// extern "C" 避免 C++ name mangling，方便在汇编中直接用符号名定位函数。
// noinline 防止在 -O0/优化级别下被内联或优化掉。
// 第一个参数 p / r 在 System V ABI（x86-64 的 rdi、arm64 的 x0）中都按地址传递。

extern "C" __attribute__((noinline)) void add_via_ptr(int* p, int delta) {
    *p += delta;
    // -O0 下典型的 x86-64 汇编：
    //   movl   (%rdi), %eax     ; 从 p 指向的内存加载 *p
    //   addl   %esi, %eax       ; 加上 delta
    //   movl   %eax, (%rdi)     ; 写回 *p
}

extern "C" __attribute__((noinline)) void add_via_ref(int& r, int delta) {
    r += delta;
    // 引用参数在 ABI 上传入的是被引用对象的地址（等价于一个不可重绑定的指针），
    // 因此 -O0 下生成的指令与 add_via_ptr 完全相同：
    //   movl   (%rdi), %eax     ; r 内部存放的地址 -> 加载对象值
    //   addl   %esi, %eax
    //   movl   %eax, (%rdi)     ; 写回同一对象
    // 编译器不会插入任何“引用是否为空”的运行时检查。
}

// 结构体包装：指针成员与引用成员占用同样大小的存储空间（机器层面都是一个地址）
struct PtrBox {
    int* p;
};

struct RefBox {
    int& r;
};

// C++17 下即可在编译期验证（无需运行）
static_assert(sizeof(PtrBox) == sizeof(RefBox), "PtrBox 与 RefBox 大小应相同");
static_assert(sizeof(RefBox) == sizeof(void*), "引用底层按指针大小存储");

int main() {
    int value = 10;

    add_via_ptr(&value, 5);
    assert(value == 15);

    add_via_ref(value, -3);
    assert(value == 12);

    PtrBox ptr_box{&value};
    RefBox ref_box{value};

    assert(ptr_box.p == &value);
    assert(&ref_box.r == &value);

    std::cout << "sizeof(PtrBox) = " << sizeof(PtrBox)
              << ", sizeof(RefBox) = " << sizeof(RefBox)
              << ", sizeof(void*) = " << sizeof(void*) << '\n';
    std::cout << "value after ptr/ref ops = " << value << " (expect 12)\n";
    std::cout << "&value = " << static_cast<const void*>(&value)
              << ", ptr_box.p = " << static_cast<const void*>(ptr_box.p)
              << ", &ref_box.r = " << static_cast<const void*>(&ref_box.r) << '\n';
    std::cout << "p == &ref_box.r ? " << (ptr_box.p == &ref_box.r ? "yes" : "no") << '\n';

    // 语义差异总结：
    //   1. PtrBox 可以默认构造、可以改为指向其他对象；RefBox 必须绑定初始化，
    //      且不存在 rebind 操作（赋值给 r 是给被引用对象赋值，而不是换绑定）。
    //   2. 指针可能为 nullptr，使用前需检查；引用必须绑定有效对象（否则 UB）。
    //   3. 一旦越过类型系统，引用和指针在内存/寄存器中没有区别，
    //      因此也都可以悬空；安全性来自编译期约束而非运行时机制。
    std::cout << "\nAll pointer/reference assertions passed.\n";
    return 0;
}
