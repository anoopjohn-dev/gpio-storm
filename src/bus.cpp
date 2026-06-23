#include "gpio_storm/bus.hpp"

#include <sys/epoll.h>
#include <sys/ioctl.h>
#include <linux/gpio.h>
#include <fcntl.h>
#include <unistd.h>
#include <cstring>
#include <ctime>
#include <stdexcept>
#include <cstdio>

namespace gpio {

struct Bus::LineCtx {
    unsigned  pin;
    int       line_fd{-1};
    Handler   handler;
    PinConfig cfg;
    uint64_t  last_event_ns{0};
    uint64_t  sequence{0};
};

static uint64_t NowNs() {
    struct timespec ts{};
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL + ts.tv_nsec;
}

Bus::Bus(const std::string& chip) {
    epoll_fd_ = epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ < 0)
        throw std::runtime_error("epoll_create1 failed");

    if (!OpenChip(chip))
        throw std::runtime_error("Cannot open GPIO chip: " + chip);
}

Bus::~Bus() {
    Stop();
    for (auto& [fd, ctx] : fd_map_) {
        if (ctx->line_fd >= 0) close(ctx->line_fd);
        delete ctx;
    }
    if (chip_fd_ >= 0) close(chip_fd_);
    if (epoll_fd_ >= 0) close(epoll_fd_);
}

bool Bus::OpenChip(const std::string& path) {
    chip_fd_ = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    return chip_fd_ >= 0;
}

bool Bus::Subscribe(unsigned pin, PinConfig cfg, Handler handler) {
    // Request line event (libgpiod v1 style via ioctl)
    struct gpioevent_request req{};
    req.lineoffset = pin;

    if (cfg.dir == Direction::IN) {
        req.handleflags = cfg.active_low ? GPIOHANDLE_REQUEST_ACTIVE_LOW
                                         : GPIOHANDLE_REQUEST_INPUT;
        switch (cfg.edge) {
            case Edge::RISING:  req.eventflags = GPIOEVENT_REQUEST_RISING_EDGE;  break;
            case Edge::FALLING: req.eventflags = GPIOEVENT_REQUEST_FALLING_EDGE; break;
            case Edge::BOTH:    req.eventflags = GPIOEVENT_REQUEST_BOTH_EDGES;   break;
        }
    } else {
        req.handleflags = GPIOHANDLE_REQUEST_OUTPUT;
    }

    if (ioctl(chip_fd_, GPIO_GET_LINEEVENT_IOCTL, &req) < 0) {
        perror("[gpio-storm] GPIO_GET_LINEEVENT_IOCTL");
        return false;
    }

    auto* ctx       = new LineCtx{};
    ctx->pin        = pin;
    ctx->line_fd    = req.fd;
    ctx->cfg        = cfg;
    ctx->handler    = std::move(handler);
    fd_map_[req.fd] = ctx;

    struct epoll_event ev{};
    ev.events  = EPOLLIN | EPOLLET;
    ev.data.fd = req.fd;
    epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, req.fd, &ev);
    return true;
}

bool Bus::Write(unsigned pin, int value) {
    struct gpiohandle_request req{};
    req.lineoffsets[0]  = pin;
    req.lines           = 1;
    req.flags           = GPIOHANDLE_REQUEST_OUTPUT;
    req.default_values[0] = value ? 1 : 0;
    if (ioctl(chip_fd_, GPIO_GET_LINEHANDLE_IOCTL, &req) < 0) return false;
    close(req.fd);
    return true;
}

int Bus::Read(unsigned pin) {
    struct gpiohandle_request req{};
    req.lineoffsets[0] = pin;
    req.lines          = 1;
    req.flags          = GPIOHANDLE_REQUEST_INPUT;
    if (ioctl(chip_fd_, GPIO_GET_LINEHANDLE_IOCTL, &req) < 0) return -1;

    struct gpiohandle_data data{};
    ioctl(req.fd, GPIOHANDLE_GET_LINE_VALUES_IOCTL, &data);
    close(req.fd);
    return data.values[0];
}

void Bus::DispatchEvent(LineCtx* ctx) {
    struct gpioevent_data ev_data{};
    if (read(ctx->line_fd, &ev_data, sizeof(ev_data)) != sizeof(ev_data)) return;

    uint64_t now = NowNs();

    // Software debounce
    if (ctx->cfg.debounce_us > 0) {
        uint64_t delta_us = (now - ctx->last_event_ns) / 1000;
        if (delta_us < ctx->cfg.debounce_us) {
            ++stats_.events_dropped;
            return;
        }
    }
    ctx->last_event_ns = now;

    Event e{};
    e.pin          = ctx->pin;
    e.value        = (ev_data.id == GPIOEVENT_EVENT_RISING_EDGE) ? 1 : 0;
    e.timestamp_ns = ev_data.timestamp;
    e.sequence     = ctx->sequence++;

    ++stats_.events_dispatched;

    if (ctx->handler) ctx->handler(e);
}

void Bus::Run() {
    running_.store(true);
    constexpr int kMaxEvents = 32;
    struct epoll_event events[kMaxEvents];

    while (running_.load(std::memory_order_relaxed)) {
        int n = epoll_wait(epoll_fd_, events, kMaxEvents, 100 /*ms timeout*/);
        ++stats_.wakeups;
        for (int i = 0; i < n; ++i) {
            auto it = fd_map_.find(events[i].data.fd);
            if (it != fd_map_.end()) DispatchEvent(it->second);
        }
    }
}

void Bus::Stop() { running_.store(false); }

Bus::Stats Bus::GetStats() const { return stats_; }

} // namespace gpio
