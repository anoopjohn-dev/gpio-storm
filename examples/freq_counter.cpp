/**
 * gpio-storm example: frequency counter on GPIO pin 17
 *
 * Measures pulses from an encoder or signal generator and prints
 * frequency every second. Demonstrates sub-5µs event latency.
 *
 * Run:  sudo ./freq_counter --chip /dev/gpiochip0 --pin 17
 */
#include "gpio_storm/bus.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <csignal>
#include <thread>

static std::atomic<bool>     g_running{true};
static std::atomic<uint64_t> g_pulses{0};
static std::atomic<uint64_t> g_last_ts_ns{0};
static std::atomic<double>   g_min_period_us{1e9};

void sig_handler(int) { g_running = false; }

int main(int argc, char** argv) {
    std::signal(SIGINT, sig_handler);

    const char* chip = "/dev/gpiochip0";
    unsigned    pin  = 17;

    for (int i = 1; i < argc - 1; ++i) {
        if (std::string(argv[i]) == "--chip") chip = argv[i+1];
        if (std::string(argv[i]) == "--pin")  pin  = std::stoul(argv[i+1]);
    }

    gpio::Bus bus(chip);

    gpio::PinConfig cfg;
    cfg.dir         = gpio::Direction::IN;
    cfg.edge        = gpio::Edge::RISING;
    cfg.debounce_us = 10;  // 10µs hardware debounce

    bus.Subscribe(pin, cfg, [](const gpio::Event& e) {
        uint64_t prev = g_last_ts_ns.exchange(e.timestamp_ns);
        ++g_pulses;
        if (prev > 0) {
            double period_us = (e.timestamp_ns - prev) / 1000.0;
            double cur_min   = g_min_period_us.load();
            if (period_us < cur_min) g_min_period_us.store(period_us);
        }
    });

    // Run epoll loop in background thread
    std::thread loop_thread([&]() { bus.Run(); });

    printf("gpio-storm frequency counter  |  chip=%s  pin=%u\n", chip, pin);
    printf("──────────────────────────────────────────────────────\n");
    printf("  %-12s  %-14s  %-14s  %s\n",
           "Elapsed(s)", "Pulses", "Freq(Hz)", "MinPeriod(µs)");
    printf("──────────────────────────────────────────────────────\n");

    auto t_start = std::chrono::steady_clock::now();
    uint64_t prev_pulses = 0;

    while (g_running) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        uint64_t total   = g_pulses.load();
        uint64_t delta   = total - prev_pulses;
        prev_pulses      = total;
        double elapsed   = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - t_start).count();
        double min_p     = g_min_period_us.load();

        printf("  %-12.1f  %-14lu  %-14lu  %.2f\n",
               elapsed, total, delta,
               (min_p < 1e8) ? min_p : 0.0);
    }

    bus.Stop();
    loop_thread.join();

    auto stats = bus.GetStats();
    printf("\n── Stats ─────────────────────────────────────────────\n");
    printf("  Dispatched : %lu\n", stats.events_dispatched);
    printf("  Dropped    : %lu  (debounce)\n", stats.events_dropped);
    printf("  epoll wakes: %lu\n", stats.wakeups);
    return 0;
}
