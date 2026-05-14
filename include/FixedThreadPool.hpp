#ifndef FIXED_THREAD_POOL_H
#define FIXED_THREAD_POOL_H

#include <vector>
#include <queue>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <future>
#include <atomic>
#include <stdexcept>
#include <type_traits>

class FixedThreadPool {
public:
    explicit FixedThreadPool(size_t thread_num = std::thread::hardware_concurrency());
    ~FixedThreadPool();

    FixedThreadPool(const FixedThreadPool&) = delete;
    FixedThreadPool& operator=(const FixedThreadPool&) = delete;
    FixedThreadPool(FixedThreadPool&&) = delete;
    FixedThreadPool& operator=(FixedThreadPool&&) = delete;

    template<class F, class... Args>
    auto enqueue(F&& f, Args&&... args)
        -> std::future<typename std::result_of<F(Args...)>::type>
    {
        using ReturnType = typename std::result_of<F(Args...)>::type;

        auto task = std::make_shared<std::packaged_task<ReturnType()>>(
            std::bind(std::forward<F>(f), std::forward<Args>(args)...)
        );

        std::future<ReturnType> res = task->get_future();

        {
            std::lock_guard<std::mutex> lock(queue_mutex);
            if (stop_flag) {
                throw std::runtime_error("Cannot enqueue task on stopped thread pool");
            }
            tasks.emplace([task]() { (*task)(); });
        }

        condition.notify_one();
        return res;
    }

    void waitAll();
    void stop(bool wait_for_tasks = true);

    size_t getTaskCount() const { return total_tasks.load(); }
    size_t getActiveThreads() const { return active_threads.load(); }
    size_t getTotalThreads() const { return workers.size(); }
    bool isStopped() const { return stop_flag; }

private:
    void worker();

    std::vector<std::thread> workers;
    std::queue<std::function<void()>> tasks;

    std::mutex queue_mutex;
    std::condition_variable condition;
    std::condition_variable all_done_cv;
    std::atomic<bool> stop_flag{false};

    std::atomic<size_t> total_tasks{0};
    std::atomic<size_t> active_threads{0};
};

#endif