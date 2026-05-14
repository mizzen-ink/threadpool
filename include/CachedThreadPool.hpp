#ifndef CACHED_THREAD_POOL_H
#define CACHED_THREAD_POOL_H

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

class CachedThreadPool {
    private:
    void addWorker();
    void worker();

    std::vector<std::thread> workers;
    std::queue<std::function<void()>> tasks;

    mutable std:: mutex queue_mutex;
    std::condition_variable condition;
    std::condition_variable all_done_cv;
    std::atomic<bool> stop_flag{false};

    std::atomic<size_t> total_tasks{0};
    std::atomic<size_t> active_threads{0};

    size_t min_threads;
    size_t max_threads;
    std::chrono::seconds idle_timeout;
public:
    explicit CachedThreadPool(size_t min_threads = 2,
                              size_t max_threads = 10,
                              std::chrono::seconds idle_timeout = std::chrono::seconds(3));
    ~CachedThreadPool();

    CachedThreadPool(const CachedThreadPool&) = delete;
    CachedThreadPool& operator=(const CachedThreadPool&) = delete;
    CachedThreadPool(CachedThreadPool&&) = delete;
    CachedThreadPool& operator=(CachedThreadPool&&) = delete;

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
            total_tasks++;

            // 如果有空闲线程，直接唤醒；否则如果没到最大线程数，新建线程
            if (active_threads < workers.size()) {
                condition.notify_one();
            } else if (workers.size() < max_threads) {
                addWorker();
            }
        }

        return res;
    }

    void waitAll();
    void stop(bool wait_for_tasks = true);

    size_t getTaskCount() const { return total_tasks.load(); }
    size_t getActiveThreads() const { return active_threads.load(); }
    size_t getTotalThreads() const { 
        std:: lock_guard<std::mutex>  lock(queue_mutex);
        return workers.size(); 
    }
    bool isStopped() const { return stop_flag; }


};

#endif