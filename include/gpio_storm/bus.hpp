#pragma once
#include <cstdint>
#include <functional>
#include <string>
#include <vector>
#include <unordered_map>
#include <atomic>

namespace gpio {

enum class Edge { RISING, FALLING, BOTH };
enum class Direction { IN, OUT };

struct Event {
    unsigned    pin;
    int         value;     // 0 or 1
    uint64_t    timestamp_ns;
    uint64_t    sequence;
};

struct PinConfig {
    Direction   dir{Direction::IN};
    Edge        edge{Edge::BOTH};
    bool        active_low{false};
    uint32_t    debounce_us{0};    // hardware debounce in microseconds
};

using Handler = std::function<void(const Event&)>;

// ---------------------------------------------------------------------------
// Bus — multiplexes many GPIO pins over a single epoll fd
// ---------------------------------------------------------------------------
class Bus {
public:
    explicit Bus(const std::string& chip = "/dev/gpiochip0");
    ~Bus();

    /// Configure a pin and subscribe a handler. Thread-safe.
    bool Subscribe(unsigned pin, PinConfig cfg, Handler handler);

    /// Write a value to an output pin
    bool Write(unsigned pin, int value);

    /// Read current value from an input pin
    int  Read(unsigned pin);

    /// Block and dispatch events. Call from a dedicated thread.
    void Run();

    /// Signal Run() to stop.
    void Stop();

    struct Stats {
        uint64_t events_dispatched;
        uint64_t events_dropped;
        uint64_t wakeups;
        double   avg_latency_us;
    };
    Stats GetStats() const;

private:
    struct LineCtx;
    int                                     chip_fd_{-1};
    int                                     epoll_fd_{-1};
    std::atomic<bool>                       running_{false};
    std::unordered_map<int, LineCtx*>       fd_map_;
    mutable Stats                           stats_{};

    bool OpenChip(const std::string& path);
    bool RequestLine(unsigned pin, const PinConfig& cfg, LineCtx* ctx);
    void DispatchEvent(LineCtx* ctx);
};

// ---------------------------------------------------------------------------
// RingBuffer — ISR → userspace lock-free SPSC queue
// ---------------------------------------------------------------------------
template<size_t N = 1024>
class EventRing {
    static_assert((N & (N-1)) == 0, "N must be a power of two");
public:
    bool Push(const Event& e) {
        size_t w = write_.load(std::memory_order_relaxed);
        size_t next = (w + 1) & (N - 1);
        if (next == read_.load(std::memory_order_acquire)) return false; // full
        buf_[w] = e;
        write_.store(next, std::memory_order_release);
        return true;
    }
    bool Pop(Event& out) {
        size_t r = read_.load(std::memory_order_relaxed);
        if (r == write_.load(std::memory_order_acquire)) return false;  // empty
        out = buf_[r];
        read_.store((r + 1) & (N - 1), std::memory_order_release);
        return true;
    }
private:
    Event                   buf_[N]{};
    std::atomic<size_t>     write_{0};
    std::atomic<size_t>     read_{0};
};

} // namespace gpio
