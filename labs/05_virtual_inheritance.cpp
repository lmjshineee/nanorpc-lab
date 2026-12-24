// 05_virtual_inheritance.cpp
//
// 目标：在 Itanium C++ ABI（macOS / Linux 上的 clang++ / g++ 均采用）下，
// 对比普通菱形继承与虚菱形继承的内存布局，并验证：
//   Part A: 非虚菱形 vs 虚菱形：sizeof、TopBase 副本数量、成员访问歧义与子对象地址
//   Part B: 虚菱形中 Left / Right / TopBase 子对象地址关系，以及 vptr 负槽位
//           （vbase_offset / offset_to_top / RTTI）
//   Part C: 构造 / 析构期间 vptr（含 construction vtable）的演进，
//           验证虚基类 TopBase 由最派生类 Diamond 只构造一次
//
// 编译：clang++ -std=c++17 -Wall -Wextra -Wpedantic -UNDEBUG 05_virtual_inheritance.cpp -o lab05_vi
// 布局：clang++ -std=c++17 -Xclang -fdump-record-layouts -fsyntax-only 05_virtual_inheritance.cpp
//
// Itanium ABI 的 vptr 负槽位（以本文件的单虚基类层次为例）：
//   vptr[-3] = vbase_offset（有符号 ptrdiff_t：从当前子对象地址到虚基类子对象地址的偏移）
//   vptr[-2] = offset_to_top（有符号 ptrdiff_t：到完整对象起始地址的偏移）
//   vptr[-1] = RTTI（指向 std::type_info 的指针）
// 若类声明了虚析构函数，D1/D0 析构入口会占据正槽位 vptr[0]、vptr[1]，
// 使普通虚函数整体后移，但上面的负槽位布局不变。
// 若一个类有多个虚基类，每个虚基类各占一个 vbase_offset 负槽，
// 例如两个虚基类时 vbase_offset 会出现在 vptr[-4]、vptr[-3]。

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <string>
#include <typeinfo>
#include <vector>

namespace {

// 读取对象首部（偏移 0）的 vptr，即指向 vtable 地址点的指针。
// 地址点前后有固定负槽位，正槽位是虚函数地址（与 01_vtable_inspector.cpp 相同）。
const uintptr_t* read_vptr(const void* obj) {
    return *reinterpret_cast<const uintptr_t* const*>(obj);
}

// ============================================================================
// Part A: 非虚菱形继承 vs 虚菱形继承
// ============================================================================

// --- 非虚菱形继承 ---
// 每条派生路径各自保存一份完整的 TopBaseNV 子对象：
//   DiamondNV
//   ├── LeftNV  -> TopBaseNV（副本 #1，含自己的 vptr）
//   └── RightNV -> TopBaseNV（副本 #2，含自己的 vptr）
// 因此 dnv.top_val 产生歧义，必须写 dnv.LeftNV::top_val / dnv.RightNV::top_val。
struct TopBaseNV {
    long top_val = 0x1001;
    long top_extra = 0x1002;
    virtual int tag() const { return 1; }
};

struct LeftNV : TopBaseNV {
    long left_val = 0x2002;
};

struct RightNV : TopBaseNV {
    long right_val = 0x3003;
};

struct DiamondNV : LeftNV, RightNV {
    long diamond_val = 0x4004;
};

// --- 虚菱形继承 ---
// Left / Right 都通过 virtual 共享唯一的 TopBase 子对象。LP64 布局：
//   Diamond
//   ├── Left（主基类，偏移 0）：vptr_left, left_val
//   ├── Right（次基类，偏移 16）：vptr_right, right_val
//   ├── diamond_val（偏移 32）
//   └── TopBase（虚基类，放在对象尾部，偏移 40）：
//         vptr_top, top_val, top_extra
// Left* / Right* 转成 TopBase* 时，编译器读取各自 vtable 的 vbase_offset 负槽，
// 把 this 调整到共享的 TopBase 子对象。
struct TopBase {
    long top_val = 0x1001;
    long top_extra = 0x1002;
    virtual int tag() const { return 1; }
};

struct Left : virtual TopBase {
    long left_val = 0x2002;
    int tag() const override { return 2; }
    virtual int left_only() const { return 20; }
};

struct Right : virtual TopBase {
    long right_val = 0x3003;
    int tag() const override { return 3; }
    virtual int right_only() const { return 30; }
};

struct Diamond : Left, Right {
    long diamond_val = 0x4004;
    int tag() const override { return 4; }
};

void inspect_diamond_layouts() {
    std::cout << "===== Part A: 非虚菱形 vs 虚菱形 =====\n";

    // 本实验的偏移数值基于 64 位平台（指针与 long 均为 8 字节）。
    static_assert(sizeof(void*) == 8, "本实验的偏移数值基于 64 位平台");

    std::cout << "sizeof(TopBaseNV) = " << sizeof(TopBaseNV)
              << ", sizeof(TopBase) = " << sizeof(TopBase) << '\n'
              << "sizeof(LeftNV)    = " << sizeof(LeftNV)
              << ", sizeof(Left)    = " << sizeof(Left) << '\n'
              << "sizeof(RightNV)   = " << sizeof(RightNV)
              << ", sizeof(Right)   = " << sizeof(Right) << '\n'
              << "sizeof(DiamondNV) = " << sizeof(DiamondNV)
              << ", sizeof(Diamond) = " << sizeof(Diamond) << '\n';

    // 非虚菱形多存了一份 TopBase 的数据成员（2 个 long = 16 字节），
    // 但少一个独立 vptr（8 字节），因此整体比虚菱形大 8 字节（72 vs 64）。
    assert(sizeof(DiamondNV) > sizeof(Diamond));
    assert(sizeof(DiamondNV) == 72);
    assert(sizeof(Diamond) == 64);

    // --- 非虚菱形：两份 TopBaseNV 子对象 ---
    DiamondNV dnv;
    LeftNV* lnv = &dnv;
    RightNV* rnv = &dnv;
    TopBaseNV* top_left = lnv;
    TopBaseNV* top_right = rnv;

    const uintptr_t dnv_addr = reinterpret_cast<uintptr_t>(&dnv);
    const uintptr_t lnv_addr = reinterpret_cast<uintptr_t>(lnv);
    const uintptr_t rnv_addr = reinterpret_cast<uintptr_t>(rnv);
    const uintptr_t top_left_addr = reinterpret_cast<uintptr_t>(top_left);
    const uintptr_t top_right_addr = reinterpret_cast<uintptr_t>(top_right);

    std::cout << "\n[非虚菱形]\n"
              << "&dnv              = " << static_cast<const void*>(&dnv) << '\n'
              << "LeftNV*           = " << static_cast<const void*>(lnv) << '\n'
              << "RightNV*          = " << static_cast<const void*>(rnv) << '\n'
              << "TopBaseNV*(Left)  = " << static_cast<const void*>(top_left) << '\n'
              << "TopBaseNV*(Right) = " << static_cast<const void*>(top_right) << '\n'
              << "两个 TopBaseNV 地址差 = " << (top_right_addr - top_left_addr)
              << " bytes (expect sizeof(LeftNV) = " << sizeof(LeftNV) << ")\n";

    assert(lnv_addr == dnv_addr);
    assert(rnv_addr == dnv_addr + sizeof(LeftNV));
    assert(top_left_addr == lnv_addr);
    assert(top_right_addr == rnv_addr);
    assert(top_left_addr != top_right_addr);
    assert(top_right_addr - top_left_addr == sizeof(LeftNV));

    // 非虚菱形中两份副本互相独立：
    //   dnv.top_val;          // 编译错误：ambiguous
    //   dnv.LeftNV::top_val;  // 需要用基类名限定路径
    //   dnv.RightNV::top_val;
    std::cout << "dnv.LeftNV::top_val  = 0x" << std::hex << dnv.LeftNV::top_val
              << ", dnv.RightNV::top_val = 0x" << dnv.RightNV::top_val << std::dec << '\n';

    dnv.LeftNV::top_val = 0xAAAA;
    dnv.RightNV::top_val = 0xBBBB;
    assert(dnv.LeftNV::top_val == 0xAAAA);
    assert(dnv.RightNV::top_val == 0xBBBB);
    assert(top_left->top_val == 0xAAAA);
    assert(top_right->top_val == 0xBBBB);

    // --- 虚菱形：共享唯一 TopBase 子对象 ---
    Diamond d;
    Left* left = static_cast<Left*>(&d);
    Right* right = static_cast<Right*>(&d);
    TopBase* top = static_cast<TopBase*>(&d);

    const uintptr_t d_addr = reinterpret_cast<uintptr_t>(&d);
    const uintptr_t left_addr = reinterpret_cast<uintptr_t>(left);
    const uintptr_t right_addr = reinterpret_cast<uintptr_t>(right);
    const uintptr_t top_addr = reinterpret_cast<uintptr_t>(top);

    std::cout << "\n[虚菱形]\n"
              << "&d          = " << static_cast<const void*>(&d) << '\n'
              << "Left*       = " << static_cast<const void*>(left) << '\n'
              << "Right*      = " << static_cast<const void*>(right) << '\n'
              << "TopBase*    = " << static_cast<const void*>(top) << '\n'
              << "Left*-&d    = " << (left_addr - d_addr) << " bytes\n"
              << "Right*-&d   = " << (right_addr - d_addr) << " bytes\n"
              << "TopBase*-&d = " << (top_addr - d_addr) << " bytes\n";

    // Left 是主基类位于偏移 0；Right 紧随其后；共享 TopBase 位于尾部。
    assert(left_addr == d_addr);
    assert(right_addr == d_addr + 16);
    assert(top_addr == d_addr + 40);
    assert(right_addr > left_addr);
    assert(top_addr > right_addr);

    // 通过 Left* / Right* 转换到 TopBase* 都必须落到同一个共享子对象。
    assert(static_cast<TopBase*>(left) == top);
    assert(static_cast<TopBase*>(right) == top);

    // 虚基类成员不再有歧义，经任意路径访问的都是同一份数据。
    left->top_val = 0x7777;
    assert(right->top_val == 0x7777);
    assert(top->top_val == 0x7777);
    std::cout << "left->top_val = 0x" << std::hex << left->top_val
              << ", right->top_val = 0x" << right->top_val
              << ", top->top_val = 0x" << top->top_val << std::dec
              << " (同一份共享数据)\n";

    // 虚函数仍按最终派生类 Diamond 分派。
    assert(left->tag() == 4);
    assert(right->tag() == 4);
    assert(top->tag() == 4);
    assert(left->left_only() == 20);
    assert(right->right_only() == 30);
}

// ============================================================================
// Part B: 虚菱形继承的 vptr 负槽位与虚基偏移
// ============================================================================

void inspect_virtual_diamond_vtable_slots() {
    std::cout << "\n===== Part B: 虚菱形 vptr 负槽位（Itanium ABI）=====\n";

    // 注意：这里没有声明 virtual 析构函数，因此 vptr[0] 就是 tag()，
    // Left 的 vptr[1] 是 left_only()，Right 的 vptr[1] 是 right_only()。
    // 若声明虚析构，D1/D0 会占据正槽位 [0]/[1]，但负槽位布局不变。
    Diamond d;
    Left* left_ptr = static_cast<Left*>(&d);
    Right* right_ptr = static_cast<Right*>(&d);
    TopBase* top_ptr = static_cast<TopBase*>(&d);

    const uintptr_t* left_vptr = read_vptr(left_ptr);
    const uintptr_t* right_vptr = read_vptr(right_ptr);
    const uintptr_t* top_vptr = read_vptr(top_ptr);

    // Left / Right 有虚基类 TopBase，因此 vptr[-3] 是 vbase_offset；
    // TopBase 自身没有虚基类，不存在 vbase_offset 槽，只读取 [-2]/[-1]。
    const ptrdiff_t left_vbase_offset = static_cast<ptrdiff_t>(left_vptr[-3]);
    const ptrdiff_t right_vbase_offset = static_cast<ptrdiff_t>(right_vptr[-3]);
    const ptrdiff_t left_offset_to_top = static_cast<ptrdiff_t>(left_vptr[-2]);
    const ptrdiff_t right_offset_to_top = static_cast<ptrdiff_t>(right_vptr[-2]);
    const ptrdiff_t top_offset_to_top = static_cast<ptrdiff_t>(top_vptr[-2]);

    const std::type_info* left_rtti =
        reinterpret_cast<const std::type_info*>(left_vptr[-1]);
    const std::type_info* right_rtti =
        reinterpret_cast<const std::type_info*>(right_vptr[-1]);
    const std::type_info* top_rtti =
        reinterpret_cast<const std::type_info*>(top_vptr[-1]);

    const uintptr_t d_addr = reinterpret_cast<uintptr_t>(&d);
    const uintptr_t left_addr = reinterpret_cast<uintptr_t>(left_ptr);
    const uintptr_t right_addr = reinterpret_cast<uintptr_t>(right_ptr);
    const uintptr_t top_addr = reinterpret_cast<uintptr_t>(top_ptr);

    std::cout << "&d                  = " << static_cast<const void*>(&d) << '\n'
              << "Left*               = " << static_cast<const void*>(left_ptr)
              << " (offset " << (left_addr - d_addr) << ")\n"
              << "Right*              = " << static_cast<const void*>(right_ptr)
              << " (offset " << (right_addr - d_addr) << ")\n"
              << "TopBase*            = " << static_cast<const void*>(top_ptr)
              << " (offset " << (top_addr - d_addr) << ")\n";

    std::cout << "Left vptr           = " << static_cast<const void*>(left_vptr) << '\n'
              << "  vptr[-3] vbase_offset  = " << left_vbase_offset << '\n'
              << "  vptr[-2] offset_to_top = " << left_offset_to_top << '\n'
              << "  vptr[-1] RTTI          = " << left_rtti->name() << '\n'
              << "Right vptr          = " << static_cast<const void*>(right_vptr) << '\n'
              << "  vptr[-3] vbase_offset  = " << right_vbase_offset << '\n'
              << "  vptr[-2] offset_to_top = " << right_offset_to_top << '\n'
              << "  vptr[-1] RTTI          = " << right_rtti->name() << '\n'
              << "TopBase vptr        = " << static_cast<const void*>(top_vptr) << '\n'
              << "  vptr[-2] offset_to_top = " << top_offset_to_top << '\n'
              << "  vptr[-1] RTTI          = " << top_rtti->name() << '\n';

    // LP64 下的精确布局（对应 clang++ -Xclang -fdump-record-layouts：
    // Left 偏移 0，Right 偏移 16，TopBase 偏移 40，sizeof(Diamond) = 64）。
    assert(left_offset_to_top == 0);
    assert(right_offset_to_top == -16);
    assert(top_offset_to_top == -40);
    assert(left_vbase_offset == 40);
    assert(right_vbase_offset == 24);
    assert(left_rtti == &typeid(Diamond));
    assert(right_rtti == &typeid(Diamond));
    assert(top_rtti == &typeid(Diamond));

    // 核心关系：子对象地址 + vbase_offset == 共享虚基类 TopBase 的地址。
    assert(left_addr + static_cast<uintptr_t>(left_vbase_offset) == top_addr);
    assert(right_addr + static_cast<uintptr_t>(right_vbase_offset) == top_addr);

    // 由于 TopBase 放在对象尾部，两个 vbase_offset 都是正值；
    // 它们的差正好等于 Right 与 Left 子对象的地址差（40 - 24 == 16）。
    assert(left_vbase_offset - right_vbase_offset ==
           static_cast<ptrdiff_t>(right_addr - left_addr));
}

// ============================================================================
// Part C: 构造 / 析构期间 vptr（construction vtable）的演进
// ============================================================================

struct TraceEvent {
    std::string phase;
    const void* subobject;
    const uintptr_t* vptr;
    ptrdiff_t offset_to_top;
    const std::type_info* rtti;
    int dispatched_tag;
};

struct ConstructionTrace {
    std::vector<TraceEvent> events;

    void record(const char* phase, const void* obj, int dispatched_tag) {
        const uintptr_t* vptr = read_vptr(obj);
        events.push_back(TraceEvent{
            phase,
            obj,
            vptr,
            static_cast<ptrdiff_t>(vptr[-2]),
            reinterpret_cast<const std::type_info*>(vptr[-1]),
            dispatched_tag,
        });
    }
};

// 与 Part B 相同的菱形继承，但每个类通过 trace 指针记录构造 / 析构事件。
// 注意：虚基类 TracedTopBase 只由最派生类 TracedDiamond 的 mem-initializer 构造；
// TracedLeft / TracedRight 中写的 TracedTopBase(t) 在它们作为 Diamond 基类时被忽略。
// 若单独构造一个 TracedLeft，则 TracedLeft 自己就是最派生类，它的 TracedTopBase(t) 才生效。
struct TracedTopBase {
    ConstructionTrace* trace;

    explicit TracedTopBase(ConstructionTrace* t) : trace(t) {
        // 构造期间虚调用按当前构造层级分派，因此这里调用 TracedTopBase::tag()，
        // 返回 1；此时 vptr 指向 TracedTopBase 自己的 vtable（RTTI 也是 TracedTopBase）。
        trace->record("TracedTopBase::ctor", this, tag());
    }

    virtual ~TracedTopBase() {
        // 析构时 vptr 已降级回 TracedTopBase 的 vtable，虚调用同样只到本层。
        trace->record("TracedTopBase::dtor", this, tag());
    }

    virtual int tag() const { return 1; }
};

struct TracedLeft : virtual TracedTopBase {
    explicit TracedLeft(ConstructionTrace* t) : TracedTopBase(t) {
        // TracedTopBase 构造完成后，vptr 切到 Left-in-Diamond 的 construction vtable：
        // RTTI 为 TracedLeft，虚调用分派到 TracedLeft::tag()。
        trace->record("TracedLeft::ctor", this, tag());
    }

    ~TracedLeft() override {
        trace->record("TracedLeft::dtor", this, tag());
    }

    int tag() const override { return 2; }
    virtual int left_only() const { return 20; }
};

struct TracedRight : virtual TracedTopBase {
    explicit TracedRight(ConstructionTrace* t) : TracedTopBase(t) {
        trace->record("TracedRight::ctor", this, tag());
    }

    ~TracedRight() override {
        trace->record("TracedRight::dtor", this, tag());
    }

    int tag() const override { return 3; }
    virtual int right_only() const { return 30; }
};

struct TracedDiamond : TracedLeft, TracedRight {
    explicit TracedDiamond(ConstructionTrace* t)
        : TracedTopBase(t), TracedLeft(t), TracedRight(t) {
        // 进入 Diamond 构造函数体时，所有 vptr 已切换为最终 Diamond vtable。
        trace->record("TracedDiamond::ctor", this, tag());
    }

    ~TracedDiamond() override {
        trace->record("TracedDiamond::dtor", this, tag());
    }

    int tag() const override { return 4; }
};

void inspect_construction_vtable_evolution() {
    std::cout << "\n===== Part C: 构造 / 析构期间 vptr 演进 =====\n";

    ConstructionTrace trace;

    uintptr_t d_addr = 0;
    uintptr_t l_addr = 0;
    uintptr_t r_addr = 0;
    uintptr_t t_addr = 0;

    const uintptr_t* final_diamond_vptr = nullptr;
    const uintptr_t* final_left_vptr = nullptr;
    const uintptr_t* final_right_vptr = nullptr;
    const uintptr_t* final_top_vptr = nullptr;

    {
        TracedDiamond d(&trace);

        TracedLeft* left = static_cast<TracedLeft*>(&d);
        TracedRight* right = static_cast<TracedRight*>(&d);
        TracedTopBase* top = static_cast<TracedTopBase*>(&d);

        d_addr = reinterpret_cast<uintptr_t>(&d);
        l_addr = reinterpret_cast<uintptr_t>(left);
        r_addr = reinterpret_cast<uintptr_t>(right);
        t_addr = reinterpret_cast<uintptr_t>(top);

        final_diamond_vptr = read_vptr(&d);
        final_left_vptr = read_vptr(left);
        final_right_vptr = read_vptr(right);
        final_top_vptr = read_vptr(top);

        // 构造完成后，所有子对象的 vptr 都已切换到最终 Diamond vtable：
        // RTTI 均为 TracedDiamond，offset_to_top 指向完整对象起始地址。
        assert(reinterpret_cast<const std::type_info*>(final_diamond_vptr[-1]) ==
               &typeid(TracedDiamond));
        assert(reinterpret_cast<const std::type_info*>(final_left_vptr[-1]) ==
               &typeid(TracedDiamond));
        assert(reinterpret_cast<const std::type_info*>(final_right_vptr[-1]) ==
               &typeid(TracedDiamond));
        assert(reinterpret_cast<const std::type_info*>(final_top_vptr[-1]) ==
               &typeid(TracedDiamond));

        assert(static_cast<ptrdiff_t>(final_left_vptr[-2]) == 0);
        assert(static_cast<ptrdiff_t>(final_right_vptr[-2]) ==
               -static_cast<ptrdiff_t>(r_addr - d_addr));
        assert(static_cast<ptrdiff_t>(final_top_vptr[-2]) ==
               -static_cast<ptrdiff_t>(t_addr - d_addr));

        // 主基类 TracedLeft 位于偏移 0；Right 紧随其后；虚基类 TracedTopBase 位于尾部。
        assert(d_addr == l_addr);
        assert(r_addr > l_addr);
        assert(t_addr > r_addr);
        assert(static_cast<ptrdiff_t>(final_right_vptr[-2]) < 0);
        assert(static_cast<ptrdiff_t>(final_top_vptr[-2]) < 0);

        // vbase_offset 使 TracedRight* 能够定位到共享的 TracedTopBase*。
        const ptrdiff_t right_vbase_offset =
            static_cast<ptrdiff_t>(final_right_vptr[-3]);
        assert(r_addr + static_cast<uintptr_t>(right_vbase_offset) == t_addr);
    }
    // 离开作用域，TracedDiamond 逆序析构，所有事件已记录在 trace 中。

    const char* expected_phases[] = {
        "TracedTopBase::ctor",
        "TracedLeft::ctor",
        "TracedRight::ctor",
        "TracedDiamond::ctor",
        "TracedDiamond::dtor",
        "TracedRight::dtor",
        "TracedLeft::dtor",
        "TracedTopBase::dtor",
    };
    const int expected_tags[] = {1, 2, 3, 4, 4, 3, 2, 1};
    const std::type_info* expected_rtti[] = {
        &typeid(TracedTopBase),
        &typeid(TracedLeft),
        &typeid(TracedRight),
        &typeid(TracedDiamond),
        &typeid(TracedDiamond),
        &typeid(TracedRight),
        &typeid(TracedLeft),
        &typeid(TracedTopBase),
    };
    const uintptr_t expected_subobject[] = {
        t_addr, l_addr, r_addr, d_addr,
        d_addr, r_addr, l_addr, t_addr,
    };

    assert(trace.events.size() == 8);

    int topbase_ctor_count = 0;
    for (std::size_t i = 0; i < trace.events.size(); ++i) {
        const TraceEvent& e = trace.events[i];
        std::cout << i << ": " << e.phase
                  << " | subobject=" << e.subobject
                  << " | vptr=" << static_cast<const void*>(e.vptr)
                  << " | offset_to_top=" << e.offset_to_top
                  << " | RTTI=" << e.rtti->name()
                  << " | virtual tag()=" << e.dispatched_tag << '\n';

        assert(e.phase == expected_phases[i]);
        assert(e.dispatched_tag == expected_tags[i]);
        assert(e.rtti == expected_rtti[i]);
        assert(reinterpret_cast<uintptr_t>(e.subobject) == expected_subobject[i]);
        // 构造 / 析构某一层时，该层的 vtable（或 construction vtable）
        // 把自己视作完整对象，offset_to_top 为 0；
        // 而最终对象中 Right / TopBase 的 offset_to_top 为负。
        assert(e.offset_to_top == 0);
        assert(e.vptr != nullptr);
        if (e.phase == "TracedTopBase::ctor") {
            ++topbase_ctor_count;
        }
    }
    assert(topbase_ctor_count == 1);

    // 虚基类 TracedTopBase 只构造一次，且其地址就是最终 Diamond 中共享的尾部子对象；
    // 构造顺序 TopBase -> Left -> Right -> Diamond，析构严格逆序。
    assert(trace.events[0].subobject == trace.events[7].subobject);
    assert(trace.events[1].subobject == trace.events[6].subobject);
    assert(trace.events[2].subobject == trace.events[5].subobject);
    assert(trace.events[3].subobject == trace.events[4].subobject);

    // 同一层构造与析构使用同一个 vtable（vptr 相同）。
    assert(trace.events[0].vptr == trace.events[7].vptr);
    assert(trace.events[1].vptr == trace.events[6].vptr);
    assert(trace.events[2].vptr == trace.events[5].vptr);
    assert(trace.events[3].vptr == trace.events[4].vptr);

    // Diamond 构造 / 析构期间使用最终 vtable；各基类构造 / 析构期间使用
    // 各自的 construction vtable，因此地址不同于最终 vptr。
    assert(trace.events[3].vptr == final_diamond_vptr);
    assert(trace.events[4].vptr == final_diamond_vptr);
    assert(trace.events[1].vptr != final_left_vptr);
    assert(trace.events[2].vptr != final_right_vptr);
    assert(trace.events[0].vptr != final_top_vptr);
    assert(trace.events[7].vptr != final_top_vptr);
}

}  // namespace

int main() {
    inspect_diamond_layouts();
    inspect_virtual_diamond_vtable_slots();
    inspect_construction_vtable_evolution();

    std::cout << "\nAll virtual inheritance assertions passed.\n";
    return 0;
}
