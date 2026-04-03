
/**
 * @file bbr.hpp
 * @brief Simple header-only BBR-like congestion controller (lightweight, approximate)
 *
 * This file defines a basic BBR-like congestion controller that can be plugged
 * into the client pacer. It estimates bandwidth and RTT to adjust the sending rate.
 * The implementation is simplified for demonstration purposes and may not
 * include all features of a full BBR implementation.
 *
 * @copyright Copyright (c) 2025 WinUDPShardedEcho Contributors
 * SPDX-License-Identifier: MIT
 */

#pragma once

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <deque>

#include "congestion_controller.hpp"

/**
 * @class bbr_congestion_controller
 * @brief Lightweight, header-only BBR-like congestion controller.
 *
 * This class provides a simplified BBR-inspired rate estimator intended for
 * use by the client pacer. It maintains a short history of sent sequence
 * numbers and ACK timestamps to estimate delivered bandwidth (packets per
 * second) and a smoothed RTT estimate. The controller exposes a target
 * sending rate in packets-per-second which callers should respect when
 * scheduling sends.
 */
class bbr_congestion_controller {
   public:
    /**
     * @brief Default-construct a controller with default parameters.
     *
     * The controller starts with a conservative target rate (1000 pps by
     * default in the atomic `target_rate_`). Call `set_initial_rate` to
     * constrain the controller to a target ceiling derived from the caller's
     * configured rate.
     */
    bbr_congestion_controller() = default;

    /**
     * @brief Set an initial upper-bound rate for the controller.
     *
     * This method records the externally requested initial rate (in
     * packets-per-second) and updates the internal target and bandwidth
     * estimates to match that value. The controller will not increase its
     * computed target above this initial value.
     *
     * @param pps Initial packets-per-second rate to use as an upper bound.
     */
    void set_initial_rate(double pps) {
        original_rate_pps_ = pps;
        if (pps > 0.0) {
            initial_rate_pps_ = pps;
            bandwidth_pps_ = pps;
            target_rate_.store(pps);
        } else {
            // Discovery mode: start at a conservative rate, probe upward.
            initial_rate_pps_ = startup_rate_;
            bandwidth_pps_ = startup_rate_;
            target_rate_.store(startup_rate_);
        }
    }

    /**
     * @brief Notify the controller that a packet was sent.
     *
     * The controller records the sequence number and send timestamp so that
     * delivered rate can later be estimated when ACKs arrive. Implementations
     * should call this for each transmitted packet that they expect to be
     * ACKed.
     *
     * @param now_ns Current time in nanoseconds.
     * @param seq Packet sequence number associated with the send.
     */
    void on_send(uint64_t now_ns, uint64_t seq) {
        sent_history_.emplace_back(seq, now_ns);
        while (sent_history_.size() > max_history_) sent_history_.pop_front();
    }

    /**
     * @brief Handle an incoming ACK and update bandwidth / RTT estimates.
     *
     * Updates a smoothed RTT estimate, appends the ACK timestamp into a
     * sliding window used to compute delivered packets-per-second, and
     * computes a new target sending rate. The target is smoothed and never
     * exceeds the value set by `set_initial_rate`.
     *
     * @param now_ns Current time in nanoseconds (ACK receive time).
     * @param seq Sequence number acknowledged by this ACK.
     * @param rtt_ns Measured RTT for the acknowledged packet, in
     *               nanoseconds.
     */
    void on_ack(uint64_t now_ns, uint64_t seq, uint64_t rtt_ns) {
        if (rtt_est_ns_ == 0)
            rtt_est_ns_ = rtt_ns;
        else
            rtt_est_ns_ = static_cast<uint64_t>(rtt_est_ns_ * 0.875 + rtt_ns * 0.125);

        // Look up the send timestamp for this sequence from sent_history_
        uint64_t send_time_ns = 0;
        for (auto it = sent_history_.begin(); it != sent_history_.end(); ++it) {
            if (it->first == seq) {
                send_time_ns = it->second;
                sent_history_.erase(it);
                break;
            }
        }
        if (send_time_ns == 0) return;  // unknown seq, skip

        // Add delivery sample keyed by send-time, evict old entries
        delivery_history_.push_back({send_time_ns});
        while (!delivery_history_.empty() &&
               delivery_history_.front().send_time_ns + delivery_window_ns_ < send_time_ns)
            delivery_history_.pop_front();

        // Compute delivery rate: delivered_packets / send_time_span
        double sample_pps = 0.0;
        if (delivery_history_.size() >= 2) {
            uint64_t span_ns = delivery_history_.back().send_time_ns -
                               delivery_history_.front().send_time_ns;
            if (span_ns > 0) {
                double span_s = static_cast<double>(span_ns) * 1e-9;
                sample_pps = static_cast<double>(delivery_history_.size()) / span_s;
            }
        }

        if (sample_pps > 0.0) {
            if (bandwidth_pps_ == 0.0)
                bandwidth_pps_ = sample_pps;
            else
                bandwidth_pps_ = bandwidth_pps_ * 0.9 + sample_pps * 0.1;
        }

        // Compute new target but never exceed the initially requested rate
        double new_target = std::max(bandwidth_pps_ * pacing_gain_, min_pps_);
        if (initial_rate_pps_ > 0.0) new_target = std::min(new_target, initial_rate_pps_);
        target_rate_.store(new_target);
    }

    /**
     * @brief Periodic poll hook called by the pacer/driver.
     *
     * This allows the controller to apply time-based decay to its bandwidth
     * estimate when no recent ACKs have been seen. Callers should call this
     * with a regularly advancing time value (nanoseconds) from their main
     * loop.
     *
     * @param now_ns Current time in nanoseconds.
     */
    void on_poll(uint64_t now_ns) {
        if (last_poll_ns_ == 0) {
            last_poll_ns_ = now_ns;
            return;
        }
        if (now_ns <= last_poll_ns_) return;

        uint64_t delta_ns = now_ns - last_poll_ns_;
        if (delta_ns <= decay_interval_ns_) return;

        // Only advance the timer when the interval has elapsed, so that
        // frequent on_poll calls don't prevent the timer from accumulating.
        last_poll_ns_ = now_ns;

        // Decay bandwidth estimate when no recent ACKs are pulling it up
        if (bandwidth_pps_ > 0.0) {
            bandwidth_pps_ *= 0.95;
        }

        // RTT trend-based congestion detection for multi-client fairness.
        // Detects whether smoothed RTT is *sustained growing* (queue buildup)
        // rather than just momentarily high (jitter). Requires consecutive
        // growth polls to avoid false positives from single-poll noise.
        // Reduces the rate ceiling (initial_rate_pps_) rather than just the
        // bandwidth estimate, because on_ack constantly refreshes bandwidth_pps_.
        if (prev_poll_rtt_ns_ > 0 && rtt_est_ns_ > 0) {
            double rtt_ratio =
                static_cast<double>(rtt_est_ns_) / static_cast<double>(prev_poll_rtt_ns_);
            if (rtt_ratio > rtt_growth_threshold_) {
                consecutive_rtt_growth_++;
                if (consecutive_rtt_growth_ >= rtt_growth_count_) {
                    // Sustained RTT growth → queue buildup → reduce ceiling
                    initial_rate_pps_ *= rtt_backoff_factor_;
                    initial_rate_pps_ = std::max(initial_rate_pps_, min_pps_);
                    bandwidth_pps_ = std::min(bandwidth_pps_, initial_rate_pps_);
                }
            } else {
                consecutive_rtt_growth_ = 0;
                if (rtt_ratio <= 1.0 && original_rate_pps_ > 0.0 &&
                    initial_rate_pps_ < original_rate_pps_) {
                    // Fixed-rate mode: probe toward original ceiling
                    initial_rate_pps_ *= 1.05;
                    initial_rate_pps_ = std::min(initial_rate_pps_, original_rate_pps_);
                }
            }
        }
        prev_poll_rtt_ns_ = rtt_est_ns_;

        // Absolute RTT ceiling: if smoothed RTT exceeds the hard limit, reduce
        // the rate ceiling immediately regardless of trend.  This prevents the
        // controller from sustaining a rate that keeps latency unacceptably high
        // even when RTT is stable (not growing).
        if (rtt_est_ns_ > rtt_ceiling_ns_) {
            initial_rate_pps_ *= rtt_backoff_factor_;
            initial_rate_pps_ = std::max(initial_rate_pps_, min_pps_);
            bandwidth_pps_ = std::min(bandwidth_pps_, initial_rate_pps_);
        }

        // Discovery mode ceiling growth: separate from RTT gate so it works
        // even before the first ACK sets rtt_est. Only grow when not in active
        // congestion backoff and RTT is below the ceiling.
        if (original_rate_pps_ == 0.0 && consecutive_rtt_growth_ < rtt_growth_count_ &&
            rtt_est_ns_ <= rtt_ceiling_ns_) {
            double natural_target = bandwidth_pps_ * pacing_gain_;
            if (natural_target > initial_rate_pps_) {
                initial_rate_pps_ = natural_target;
            }
        }

        double new_target = std::max(bandwidth_pps_ * pacing_gain_, min_pps_);
        if (initial_rate_pps_ > 0.0) new_target = std::min(new_target, initial_rate_pps_);
        target_rate_.store(new_target);
    }

    /**
     * @brief Get the current target sending rate in packets-per-second.
     *
     * This returns the controller's smoothed target rate which callers should
     * respect when scheduling packet transmissions.
     *
     * @returns Target packets-per-second.
     */
    double target_rate_pps() const { return target_rate_.load(); }

   private:
    /**
     * @brief Atomic target rate (packets per second) exposed to callers.
     */
    std::atomic<double> target_rate_{1000.0};

    /**
     * @brief Smoothed estimated delivered bandwidth in packets-per-second.
     */
    double bandwidth_pps_ = 0.0;

    /**
     * @brief Smoothed RTT estimate in nanoseconds.
     */
    uint64_t rtt_est_ns_ = 0;

    /**
     * @brief Timestamp of the last `on_poll` call (nanoseconds).
     */
    uint64_t last_poll_ns_ = 0;

    /**
     * @brief Multiplicative pacing gain applied to the bandwidth estimate.
     */
    const double pacing_gain_ = 1.25;

    /**
     * @brief Minimum allowed target sending rate (pps).
     */
    const double min_pps_ = 100.0;

    /**
     * @brief Starting rate (pps) for discovery mode (rate=0).
     */
    static constexpr double startup_rate_ = 1000.0;

    /**
     * @brief Interval (ns) after which the bandwidth estimate decays.
     */
    const uint64_t decay_interval_ns_ = 200000000;  // 200ms

    /**
     * @brief Maximum number of recent sends to remember.
     */
    const size_t max_history_ = 1024;

    /**
     * @brief Recent sent packet records: pair<sequence, send_time_ns>.
     */
    std::deque<std::pair<uint64_t, uint64_t>> sent_history_;  // pair<seq, send_ns>

    /**
     * @brief Delivery sample recording the send timestamp of an ACKed packet.
     */
    struct delivery_sample {
        uint64_t send_time_ns;
    };

    /**
     * @brief Sliding window of delivery samples keyed by send-time,
     * used to compute delivered bandwidth immune to ACK batching.
     */
    std::deque<delivery_sample> delivery_history_;

    /**
     * @brief Duration (ns) of the delivery-rate sliding window.
     */
    const uint64_t delivery_window_ns_ = 200000000;  // 200ms

    /**
     * @brief Current rate ceiling (pps). Reduced by RTT inflation detection,
     * probed upward when RTT recovers. Bounded by [min_pps_, original_rate_pps_].
     */
    double initial_rate_pps_ = 0.0;

    /**
     * @brief Original rate ceiling as set by the caller. Used as upper bound
     * when probing upward after congestion clears.
     */
    double original_rate_pps_ = 0.0;

    /**
     * @brief Smoothed RTT at the previous poll interval, used to detect
     * whether RTT is growing (congestion) vs stable (normal).
     */
    uint64_t prev_poll_rtt_ns_ = 0;

    /**
     * @brief Counter for consecutive poll intervals with RTT growth.
     */
    uint32_t consecutive_rtt_growth_ = 0;

    /**
     * @brief Number of consecutive RTT-growth polls required before backoff.
     * Filters single-poll noise (e.g., 3 × 200ms = 600ms sustained growth).
     */
    static constexpr uint32_t rtt_growth_count_ = 3;

    /**
     * @brief RTT growth ratio threshold per poll interval to count as growth.
     */
    static constexpr double rtt_growth_threshold_ = 1.05;

    /**
     * @brief Multiplicative backoff applied to rate ceiling when RTT is growing.
     */
    static constexpr double rtt_backoff_factor_ = 0.85;

    /**
     * @brief Absolute smoothed-RTT ceiling (nanoseconds). When rtt_est
     * exceeds this value the controller reduces the rate regardless of
     * trend.  50 ms keeps p99 latency well under 150 ms in practice.
     */
    static constexpr uint64_t rtt_ceiling_ns_ = 50'000'000ULL;  // 50ms

};

static_assert(CongestionControllerConcept<bbr_congestion_controller>,
              "bbr_congestion_controller does not meet "
              "CongestionControllerConcept requirements");