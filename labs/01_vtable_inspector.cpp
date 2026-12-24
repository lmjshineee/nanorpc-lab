// 01_vtable_inspector.cpp
//
// 目标：在 Itanium C++ ABI（macOS / Linux 上的 clang++ / g++ 均采用）下，
// 通过直接读取对象内存，验证：
//   Part A: 单继承对象的 vptr / vtable 布局，并手工查表调用虚函数
//   Part B: 多继承下的次级 vtable、this 指针偏移修正（thunk）
//   Part C: 构造/析构期间 vptr 的切换，以及多态基类为何必须声明 virtual 析构函数
//
// 编译：clang++ -std=c++17 -Wall -Wextra -Wpedantic 01_vtable_inspector.cpp -o lab01_vtable

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <typeinfo>

namespace {

// 读取对象首部（偏移 0）的 vptr。
//
// Itanium ABI 下，含虚函数的对象布局开头是一个隐式指针 vptr，
// 它指向 vtable 的“地址点”（address point）。地址点前后有固定槽位：
//   vptr[-2] = offset_to_top（有符号，到完整对象起始地址的偏移；
//              主 vtable 为 0，次级 vtable 为负，例如 -16）
//   vptr[-1] = 指向该对象 RTTI（std::type_info）的指针
//   vptr[0], vptr[1], ... = 各虚函数的地址（按声明顺序排列）
const uintptr_t* read_vptr(const void* obj) {
    return *reinterpret_cast<const uintptr_t* const*>(obj);
}

// ============================================================================
// Part A: 单继承与手工 vtable 调用
// ============================================================================

// 注意：这里故意不声明 virtual ~SensorBase()。
//
// 在 Itanium C++ ABI 中，只要类声明了虚析构函数，编译器就会在 vtable 最前面
// 插入两个析构入口（它们同样是虚函数槽位）：
//   slot 0: D1 —— complete object destructor（完整对象析构函数）
//   slot 1: D0 —— deleting destructor（先调用 D1，再调用 operator delete）
// 于是普通虚函数会整体后移。此处没有虚析构，所以 slot 0 才是 id()。
struct SensorBase {
    virtual int id() const { return 1; }
    virtual int read_val() const { return 100; }
};

// 派生类 vtable 布局（按声明顺序）：
//   slot 0: id()          -> SensorBase::id
//   slot 1: read_val()    -> LidarSensor::read_val（覆盖基类实现）
//   slot 2: beam_count()  -> LidarSensor::beam_count（新增虚函数）
struct LidarSensor : SensorBase {
    int read_val() const override { return 200; }
    virtual int beam_count() const { return 16; }
};

void inspect_single_inheritance() {
    std::cout << "===== Part A: 单继承与手工 vtable 调用 =====\n";

    LidarSensor obj;
    const uintptr_t* vptr = read_vptr(&obj);

    // vptr[-2] 是无符号整数存储的二进制补码；强转为有符号 ptrdiff_t 后得到 -16/0 等偏移
    const ptrdiff_t offset_to_top = static_cast<ptrdiff_t>(vptr[-2]);
    const std::type_info* typeinfo =
        reinterpret_cast<const std::type_info*>(vptr[-1]);

    std::cout << "object address : " << static_cast<const void*>(&obj) << '\n'
              << "vptr           : " << static_cast<const void*>(vptr) << '\n'
              << "offset_to_top  : " << offset_to_top << '\n'
              << "typeinfo.name(): " << typeinfo->name() << '\n';

    assert(offset_to_top == 0);
    assert(typeinfo == &typeid(LidarSensor));

    // 手工把 vtable 槽位解释为函数指针并调用。
    // 真实虚函数签名带隐式 this 参数，ABI 上等价于 int (*)(const LidarSensor*)；
    // 这里统一用 const void* 接收 this 指针，绕过 C++ 类型系统直接调用。
    using IntFn = int (*)(const void*);
    const int id_ret = reinterpret_cast<IntFn>(vptr[0])(&obj);
    const int val_ret = reinterpret_cast<IntFn>(vptr[1])(&obj);
    const int beam_ret = reinterpret_cast<IntFn>(vptr[2])(&obj);

    std::cout << "vptr[0](&obj) -> " << id_ret << " (expect 1)\n"
              << "vptr[1](&obj) -> " << val_ret << " (expect 200)\n"
              << "vptr[2](&obj) -> " << beam_ret << " (expect 16)\n";

    assert(id_ret == 1);
    assert(val_ret == 200);
    assert(beam_ret == 16);
}

// ============================================================================
// Part B: 多继承与 this 指针调整
// ============================================================================

struct BaseA {
    long a = 0x1111;
    virtual long getA() const { return a; }
};

struct BaseB {
    long b = 0x2222;
    virtual long getB() const { return b; }
};

// MultiDerived 的内存布局（LP64，sizeof(long)=8）：
//   偏移 0  : BaseA 子对象 { vptr_a(8), a(8) }
//   偏移 16 : BaseB 子对象 { vptr_b(8), b(8) }
//   偏移 32 : d(8)
// 两个基类各有自己的 vptr：
//   - 主 vtable（挂在 BaseA 子对象处）offset_to_top = 0
//   - 次级 vtable（挂在 BaseB 子对象处）offset_to_top = -16，
//     因为通过 BaseB* 找到完整对象需要把 this 往回减 16 字节
struct MultiDerived : BaseA, BaseB {
    long d = 0x3333;
    long getB() const override { return b + d; }
};

void inspect_multiple_inheritance() {
    std::cout << "\n===== Part B: 多继承与 this 指针调整 =====\n";

    MultiDerived md;
    BaseA* pa = static_cast<BaseA*>(&md);
    BaseB* pb = static_cast<BaseB*>(&md);

    const uintptr_t md_addr = reinterpret_cast<uintptr_t>(&md);
    const uintptr_t pa_addr = reinterpret_cast<uintptr_t>(pa);
    const uintptr_t pb_addr = reinterpret_cast<uintptr_t>(pb);
    const ptrdiff_t shift = static_cast<ptrdiff_t>(pb_addr - pa_addr);

    std::cout << "&md                  = " << static_cast<const void*>(&md) << '\n'
              << "static_cast<BaseA*>  = " << static_cast<const void*>(pa) << '\n'
              << "static_cast<BaseB*>  = " << static_cast<const void*>(pb) << '\n'
              << "BaseB* - BaseA*      = " << shift
              << " bytes (expect sizeof(BaseA) = " << sizeof(BaseA) << ")\n";

    // BaseA 是主基类，位于偏移 0；BaseB 子对象被顺延 sizeof(BaseA) 字节
    assert(pa_addr == md_addr);
    assert(shift == static_cast<ptrdiff_t>(sizeof(BaseA)));
    assert(pb_addr > pa_addr);

    const uintptr_t* vptr_a = read_vptr(pa);
    const uintptr_t* vptr_b = read_vptr(pb);

    const ptrdiff_t offset_a = static_cast<ptrdiff_t>(vptr_a[-2]);
    const ptrdiff_t offset_b = static_cast<ptrdiff_t>(vptr_b[-2]);

    const std::type_info* ti_a = reinterpret_cast<const std::type_info*>(vptr_a[-1]);
    const std::type_info* ti_b = reinterpret_cast<const std::type_info*>(vptr_b[-1]);

    std::cout << "primary vptr_a       = " << static_cast<const void*>(vptr_a)
              << ", offset_to_top = " << offset_a
              << ", RTTI = " << ti_a->name() << '\n'
              << "secondary vptr_b     = " << static_cast<const void*>(vptr_b)
              << ", offset_to_top = " << offset_b
              << ", RTTI = " << ti_b->name() << '\n';

    // 64 位 LP64 下 sizeof(BaseA) == 16，因此次级 vtable 的 offset_to_top 为 -16
    assert(offset_a == 0);
    assert(offset_b == -16);
    assert(offset_b == -static_cast<ptrdiff_t>(sizeof(BaseA)));

    // 直接通过对象/基类指针调用虚函数
    assert(pa->getA() == 0x1111);
    assert(pb->getB() == 0x2222 + 0x3333);

    // 次级 vtable 的 slot 0 存放的是 non-virtual thunk：
    // 它先把传入的 BaseB* 减去 offset_to_top 的绝对值（this -= 16），
    // 得到 MultiDerived*，再跳转到 MultiDerived::getB。
    // 把 pb（BaseB*）传进去正好符合 thunk 的调用约定。
    using LongFn = long (*)(const void*);
    const long via_thunk = reinterpret_cast<LongFn>(vptr_b[0])(pb);
    std::cout << "vptr_b[0](pb) via thunk -> 0x" << std::hex << via_thunk << std::dec
              << " (expect 0x5555)\n";
    assert(via_thunk == 0x2222 + 0x3333);
}

// ============================================================================
// Part C1: 构造 / 析构过程中 vptr 的切换
// ============================================================================

struct LifetimeTrace {
    const uintptr_t* base_ctor_vptr = nullptr;
    const uintptr_t* derived_ctor_vptr = nullptr;
    const uintptr_t* derived_dtor_vptr = nullptr;
    const uintptr_t* base_dtor_vptr = nullptr;
    int base_ctor_tag = 0;
    int derived_ctor_tag = 0;
    int derived_dtor_tag = 0;
    int base_dtor_tag = 0;
};

struct TraceBase {
    LifetimeTrace* trace;

    explicit TraceBase(LifetimeTrace* t) : trace(t) {
        // 进入基类构造函数体之前，编译器已经把 vptr 设成 Base 对应的 vtable
        //（对派生类对象而言可能是单独的 construction vtable，但虚函数槽仍指向 Base 版本）
        trace->base_ctor_vptr = read_vptr(this);
        // C++ 语义规定：构造/析构期间虚调用按当前构造/析构层级分派，
        // 所以这里必然调用 TraceBase::tag() 返回 1，而不是派生类覆盖版本。
        trace->base_ctor_tag = tag();
    }

    virtual ~TraceBase() {
        // 进入基类析构函数体之前，vptr 已被“降级”回 Base 的 vtable
        trace->base_dtor_vptr = read_vptr(this);
        trace->base_dtor_tag = tag();
    }

    virtual int tag() const { return 1; }
};

struct TraceDerived : TraceBase {
    explicit TraceDerived(LifetimeTrace* t) : TraceBase(t) {
        // 基类构造完成后、派生类构造函数体执行前，vptr 被切换为 Derived 的 vtable
        trace->derived_ctor_vptr = read_vptr(this);
        trace->derived_ctor_tag = tag();
    }

    ~TraceDerived() override {
        // 派生类析构函数体执行时 still 使用 Derived 的 vtable
        trace->derived_dtor_vptr = read_vptr(this);
        trace->derived_dtor_tag = tag();
    }

    int tag() const override { return 2; }
};

void inspect_construction_destruction() {
    std::cout << "\n===== Part C1: 构造/析构期间 vptr 的切换 =====\n";

    // 先构造完全构造好的普通对象，取得稳定的 vtable 地址作参照
    LifetimeTrace probe_base_trace;
    TraceBase plain_base(&probe_base_trace);
    const uintptr_t* base_vtable = read_vptr(&plain_base);

    LifetimeTrace probe_derived_trace;
    TraceDerived plain_derived(&probe_derived_trace);
    const uintptr_t* derived_vtable = read_vptr(&plain_derived);

    std::cout << "standalone Base vptr    : " << static_cast<const void*>(base_vtable) << '\n'
              << "standalone Derived vptr : " << static_cast<const void*>(derived_vtable) << '\n';

    LifetimeTrace trace;
    {
        TraceDerived obj(&trace);
        // 构造完成后对象 vptr 应为 Derived vtable，普通虚调用分派到 Derived::tag
        assert(read_vptr(&obj) == derived_vtable);
        assert(obj.tag() == 2);
    }  // 离开作用域，逆序析构，析构期间观察值记录在 trace 中

    std::cout << "Base::Base()       vptr : " << static_cast<const void*>(trace.base_ctor_vptr)
              << ", virtual tag() = " << trace.base_ctor_tag << '\n'
              << "Derived::Derived() vptr : "
              << static_cast<const void*>(trace.derived_ctor_vptr)
              << ", virtual tag() = " << trace.derived_ctor_tag << '\n'
              << "Derived::~Derived() vptr: "
              << static_cast<const void*>(trace.derived_dtor_vptr)
              << ", virtual tag() = " << trace.derived_dtor_tag << '\n'
              << "Base::~Base()      vptr : " << static_cast<const void*>(trace.base_dtor_vptr)
              << ", virtual tag() = " << trace.base_dtor_tag << '\n';

    // vtable 槽位布局（TraceBase 声明了 virtual ~TraceBase()）：
    //   slot 0 = D1，slot 1 = D0，slot 2 = tag()
    // 构造期：Base 构造体内 vptr 的 tag 槽指向 TraceBase::tag，返回 1；
    //         进入 Derived 构造体后 vptr == Derived vtable，tag 槽指向 TraceDerived::tag。
    assert(trace.base_ctor_tag == 1);
    assert(trace.derived_ctor_tag == 2);
    assert(trace.base_ctor_vptr != trace.derived_ctor_vptr);
    assert(trace.derived_ctor_vptr == derived_vtable);
    assert(trace.base_ctor_vptr[2] == base_vtable[2]);
    assert(trace.derived_ctor_vptr[2] == derived_vtable[2]);

    // 析构期：~Derived() 中仍为 Derived vtable；
    //         到 ~Base() 时 vptr 已切回 Base vtable，避免误调已销毁派生类的虚函数。
    assert(trace.derived_dtor_tag == 2);
    assert(trace.base_dtor_tag == 1);
    assert(trace.derived_dtor_vptr == derived_vtable);
    assert(trace.base_dtor_vptr != trace.derived_dtor_vptr);
    assert(trace.base_dtor_vptr[2] == base_vtable[2]);
}

// ============================================================================
// Part C2: 虚析构 vs 非虚析构的行为差异
// ============================================================================

struct DtorCounters {
    int base = 0;
    int derived = 0;
};

// 非虚析构：通过基类指针 delete 时静态绑定到基类析构，
// 派生类析构不会执行（标准上属于 UB；这里派生类只持有计数器指针，
// 不管理额外堆资源，且两个类大小相同，保证演示不会泄漏/崩溃）。
struct NonVirtualBase {
    DtorCounters* counters;

    explicit NonVirtualBase(DtorCounters* c) : counters(c) {}
    ~NonVirtualBase() { ++counters->base; }
};

struct NonVirtualDerived : NonVirtualBase {
    explicit NonVirtualDerived(DtorCounters* c) : NonVirtualBase(c) {}
    ~NonVirtualDerived() { ++counters->derived; }
};

// 虚析构：delete 表达式通过 vtable 槽位中的 D1/D0 进行动态分派，
// 先调用派生类析构，再自动调用基类析构，资源才能完整释放。
struct VirtualBase {
    DtorCounters* counters;

    explicit VirtualBase(DtorCounters* c) : counters(c) {}
    virtual ~VirtualBase() { ++counters->base; }
};

struct VirtualDerived : VirtualBase {
    explicit VirtualDerived(DtorCounters* c) : VirtualBase(c) {}
    ~VirtualDerived() override { ++counters->derived; }
};

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdelete-non-virtual-dtor"
#elif defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdelete-non-virtual-dtor"
#endif

void inspect_destructor_dispatch() {
    std::cout << "\n===== Part C2: virtual vs non-virtual destructor =====\n";

    // --- 非虚析构 ---
    DtorCounters non_virtual_counts;
    {
        NonVirtualBase* p = new NonVirtualDerived(&non_virtual_counts);
        delete p;  // 只调用 NonVirtualBase::~NonVirtualBase()
    }
    std::cout << "non-virtual delete: base_dtor = " << non_virtual_counts.base
              << ", derived_dtor = " << non_virtual_counts.derived
              << " (派生类析构未执行!)\n";
    assert(non_virtual_counts.base == 1);
    assert(non_virtual_counts.derived == 0);

    // --- 虚析构 ---
    DtorCounters virtual_counts;
    {
        VirtualBase* p = new VirtualDerived(&virtual_counts);
        delete p;  // 经 vtable 的 D0 入口动态分派，先 ~VirtualDerived 再 ~VirtualBase
    }
    std::cout << "virtual delete    : base_dtor = " << virtual_counts.base
              << ", derived_dtor = " << virtual_counts.derived
              << " (基类与派生类析构都执行)\n";
    assert(virtual_counts.base == 1);
    assert(virtual_counts.derived == 1);
}

#if defined(__clang__)
#pragma clang diagnostic pop
#elif defined(__GNUC__)
#pragma GCC diagnostic pop
#endif

}  // namespace

int main() {
    inspect_single_inheritance();
    inspect_multiple_inheritance();
    inspect_construction_destruction();
    inspect_destructor_dispatch();

    std::cout << "\nAll vtable inspection assertions passed.\n";
    return 0;
}
