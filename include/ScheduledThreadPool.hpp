#ifndef SCHEDULED_THREAD_POOL_H
#define SCHEDULED_THREAD_POOL_H

#include <vector>
#include <queue>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <future>
#include <atomic>
#include <chrono>
#include <stdexcept>

class ScheduledThreadPool {
public:
    explicit ScheduledThreadPool(size_t min_threads = 2,
                                 size_t max_threads = 8,
                                 std::chrono::seconds idle_timeout = std::chrono::seconds(3));
    ~ScheduledThreadPool();

    ScheduledThreadPool(const ScheduledThreadPool&) = delete;
    ScheduledThreadPool& operator=(const ScheduledThreadPool&) = delete;
    ScheduledThreadPool(ScheduledThreadPool&&) = delete;
    ScheduledThreadPool& operator=(ScheduledThreadPool&&) = delete;

    template<class F, class... Args>
    auto schedule(size_t delay_ms, F&& f, Args&&... args)
        -> std::future<typename std::result_of<F(Args...)>::type>
    {
        using ReturnType = typename std::result_of<F(Args...)>::type;

        auto task = std::make_shared<std::packaged_task<ReturnType()>>(
            std::bind(std::forward<F>(f), std::forward<Args>(args)...)
        );

        std::future<ReturnType> res = task->get_future();

        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            if (stop_flag) {
                throw std::runtime_error("Cannot schedule task on stopped thread pool");
            }

            auto next_run = std::chrono::steady_clock::now() 
                          + std::chrono::milliseconds(delay_ms);

            tasks.emplace(ScheduledTask{
                next_run,
                std::chrono::milliseconds(0),
                false,
                [task]() { (*task)(); }
            });

            total_tasks++;
        }

        condition.notify_one();
        return res;
    }

    template<class F, class... Args>
    void scheduleAtFixedRate(size_t initial_delay_ms, size_t interval_ms, F&& f, Args&&... args)
    {
        if (interval_ms == 0) {
            throw std::invalid_argument("Interval cannot be zero");
        }

        auto bound_task = std::bind(std::forward<F>(f), std::forward<Args>(args)...);

        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            if (stop_flag) {
                throw std::runtime_error("Cannot schedule task on stopped thread pool");
            }

            auto next_run = std::chrono::steady_clock::now() 
                          + std::chrono::milliseconds(initial_delay_ms);

            tasks.emplace(ScheduledTask{
                next_run,
                std::chrono::milliseconds(interval_ms),
                true,
                bound_task
            });

            total_tasks++;
        }

        condition.notify_one();
    }

    void waitAll();
    void stop(bool wait_for_tasks = true);

    size_t getTaskCount() const { return total_tasks.load(); }
    size_t getActiveThreads() const { return active_threads.load(); }
    size_t getTotalThreads() const { 
        std::lock_guard<std::mutex> lock(queue_mutex);
        return workers.size(); 
    }
    bool isStopped() const { return stop_flag; }

private:
    struct ScheduledTask {
        std::chrono::steady_clock::time_point next_run_time;
        std::chrono::milliseconds interval;
        bool is_periodic;
        std::function<void()> task;

        bool operator<(const ScheduledTask& other) const {
            return next_run_time > other.next_run_time; // 小顶堆，时间早的先出
        }
    };

    void addWorker();
    void worker();

    std::vector<std::thread> workers;
    std::priority_queue<ScheduledTask> tasks;

    mutable std::mutex queue_mutex;
    std::condition_variable condition;
    std::condition_variable all_done_cv;
    std::atomic<bool> stop_flag{false};

    std::atomic<size_t> total_tasks{0};
    std::atomic<size_t> active_threads{0};

    size_t min_threads;
    size_t max_threads;
    std::chrono::seconds idle_timeout;
};

#endif