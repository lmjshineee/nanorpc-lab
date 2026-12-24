// 02_memory_segments.cpp
//
// 目标：把进程运行时各存储区（.text / .rodata / .data / .bss / Heap / Stack）
// 的真实虚拟地址打印出来，并按从低到高排序，直观看到虚拟内存布局。
//
// 说明：不同平台（Linux ELF PIE / macOS Mach-O）对只读数据的段命名略有差异，
// 例如 macOS 可能把 vtable 放入 __DATA_CONST（重定位后只读），但其地址仍位于
// 低地址只读映射区，排序表会如实反映。
//
// 编译：clang++ -std=c++17 -Wall -Wextra -Wpedantic 02_memory_segments.cpp -o lab02_memory

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <memory>
#include <typeinfo>
#include <vector>

// 已初始化全局变量 -> .data
int g_init = 42;
// 未初始化全局变量 -> .bss（加载时由内核清零）
int g_zero;

// 文件内静态变量：分别落在 .data / .bss
static int s_init = 99;
static int s_zero;

// 静态 const 全局变量 -> .rodata（只读数据段）
static const int kConstGlobal = 12345;

// 普通函数，其机器码位于 .text 段
__attribute__((noinline)) int text_probe(int x) {
    return x + 1;
}

// 多态类型：对象首部的 vptr 指向的 vtable 位于只读段
struct PolyProbe {
    virtual ~PolyProbe() = default;
    virtual int value() const { return 7; }
};

static const uintptr_t* read_vptr(const void* obj) {
    return *reinterpret_cast<const uintptr_t* const*>(obj);
}

// 递归探测栈帧：记录每层局部变量地址，验证栈向低地址增长
static uintptr_t g_stack_addrs[4] = {0, 0, 0, 0};

__attribute__((noinline)) void probe_stack(int depth) {
    volatile int local_marker = depth;
    // 取当前栈帧中局部变量的地址作为该层栈帧的“探针”
    const uintptr_t addr =
        reinterpret_cast<uintptr_t>(const_cast<int*>(&local_marker));

    g_stack_addrs[depth] = addr;

    std::cout << "  probe_stack(depth=" << depth << "): &local_marker = 0x"
              << std::hex << addr << std::dec;
    if (depth > 1) {
        // 帧差 = 当前帧地址 - 上一层递归帧地址；栈向下增长时该值为负
        const intptr_t delta = static_cast<intptr_t>(addr) -
                               static_cast<intptr_t>(g_stack_addrs[depth - 1]);
        std::cout << ", frame delta = " << delta << " bytes";
    }
    std::cout << '\n';

    if (depth < 3) {
        probe_stack(depth + 1);
    }

    // 递归返回后再次写入局部变量，阻止编译器做尾调用优化，
    // 保证每一层递归都保留独立栈帧（否则各层局部变量地址会被复用）。
    local_marker = local_marker + 1;
    (void)local_marker;
}

struct SegmentEntry {
    uintptr_t addr;
    const char* segment;
    const char* label;
};

int main() {
    // --- 基本值检查，确保变量确实被使用/初始化符合预期 ---
    assert(g_init == 42);
    assert(g_zero == 0);
    assert(s_init == 99);
    assert(s_zero == 0);
    assert(kConstGlobal == 12345);
    assert(text_probe(1) == 2);

    // --- 多态对象：读取 vptr 指向的 vtable 地址（应位于只读段）---
    PolyProbe poly;
    const uintptr_t* poly_vptr = read_vptr(&poly);
    const uintptr_t poly_vtable = reinterpret_cast<uintptr_t>(poly_vptr);
    const std::type_info* poly_typeinfo =
        reinterpret_cast<const std::type_info*>(poly_vptr[-1]);

    std::cout << "PolyProbe: vptr = 0x" << std::hex << poly_vtable << std::dec
              << ", RTTI = " << poly_typeinfo->name()
              << ", value() = " << poly.value() << '\n';

    // --- 堆：3 次连续分配，观察 malloc/new 返回的地址区间 ---
    auto heap_int_1 = std::make_unique<int>(11);
    auto heap_int_2 = std::make_unique<int>(22);
    auto heap_chars = std::make_unique<char[]>(1024);  // 值初始化，全部清零
    assert(*heap_int_1 == 11);
    assert(*heap_int_2 == 22);
    assert(heap_chars[0] == '\0');
    heap_chars[0] = 'A';
    assert(heap_chars[0] == 'A');

    const uintptr_t heap_addr_1 = reinterpret_cast<uintptr_t>(heap_int_1.get());
    const uintptr_t heap_addr_2 = reinterpret_cast<uintptr_t>(heap_int_2.get());
    const uintptr_t heap_addr_chars = reinterpret_cast<uintptr_t>(heap_chars.get());

    std::cout << "heap #1 = 0x" << std::hex << heap_addr_1
              << ", heap #2 = 0x" << heap_addr_2
              << ", heap #3 = 0x" << heap_addr_chars << std::dec << '\n';

    // --- 栈：递归 3 层，打印每层局部变量地址与帧差，并断言向下增长 ---
    std::cout << "\n--- 递归探测栈帧 (depth 1 -> 3) ---\n";
    probe_stack(1);

    assert(g_stack_addrs[1] != 0);
    assert(g_stack_addrs[3] < g_stack_addrs[2]);
    assert(g_stack_addrs[2] < g_stack_addrs[1]);

    // --- 收集各类存储区的代表性地址 ---
    std::vector<SegmentEntry> entries{
        {reinterpret_cast<uintptr_t>(&text_probe), ".text",
         "text_probe() 函数机器码"},
        {reinterpret_cast<uintptr_t>("immutable_rodata_literal"), ".rodata",
         "字符串字面量 \"immutable_rodata_literal\""},
        {reinterpret_cast<uintptr_t>(&kConstGlobal), ".rodata",
         "static const int kConstGlobal = 12345"},
        {poly_vtable, ".rodata/vtable",
         "多态对象 vptr 指向的 vtable 地址点"},
        {reinterpret_cast<uintptr_t>(&g_init), ".data",
         "全局 int g_init = 42"},
        {reinterpret_cast<uintptr_t>(&s_init), ".data",
         "静态 int s_init = 99"},
        {reinterpret_cast<uintptr_t>(&g_zero), ".bss",
         "全局未初始化 int g_zero"},
        {reinterpret_cast<uintptr_t>(&s_zero), ".bss",
         "静态未初始化 int s_zero"},
        {heap_addr_1, "Heap", "std::make_unique<int> #1"},
        {heap_addr_2, "Heap", "std::make_unique<int> #2"},
        {heap_addr_chars, "Heap", "std::make_unique<char[]>(1024) #3"},
        {g_stack_addrs[1], "Stack", "probe_stack(depth=1) 局部变量"},
        {g_stack_addrs[2], "Stack", "probe_stack(depth=2) 局部变量"},
        {g_stack_addrs[3], "Stack", "probe_stack(depth=3) 局部变量"},
    };

    std::sort(entries.begin(), entries.end(),
              [](const SegmentEntry& lhs, const SegmentEntry& rhs) {
                  return lhs.addr < rhs.addr;
              });

    std::cout << "\n--- 运行时虚拟地址表（按地址从低到高排序）---\n";
    std::cout << "地址(hex)          段                说明\n";
    for (const SegmentEntry& e : entries) {
        std::cout << "0x" << std::hex << std::setw(16) << std::setfill('0') << e.addr
                  << std::setfill(' ') << std::dec << "  "
                  << std::left << std::setw(18) << e.segment << std::right
                  << e.label << '\n';
    }

    std::cout << "\nAll memory segment assertions passed.\n";
    return 0;
}
