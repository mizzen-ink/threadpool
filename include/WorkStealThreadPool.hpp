#ifndef WORK_STEAL_THREAD_POOL_H
#define WORK_STEAL_THREAD_POOL_H

#include <vector>
#include <deque>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <future>
#include <atomic>
#include <random>
#include <stdexcept>

class WorkStealThreadPool {
public:
    explicit WorkStealThreadPool(int thread_num = -1);
    ~WorkStealThreadPool();

    WorkStealThreadPool(const WorkStealThreadPool&) = delete;
    WorkStealThreadPool& operator=(const WorkStealThreadPool&) = delete;
    WorkStealThreadPool(WorkStealThreadPool&&) = delete;
    WorkStealThreadPool& operator=(WorkStealThreadPool&&) = delete;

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
            std::lock_guard<std::mutex> lock(global_mutex);
            if (stop_flag) {
                throw std::runtime_error("Cannot enqueue task on stopped thread pool");
            }

            if (current_thread_pool_idx != -1) {
                auto& self_queue = *thread_pools[current_thread_pool_idx];
                std::lock_guard<std::mutex> queue_lock(self_queue.mtx);
                self_queue.tasks.emplace_back([task]() { (*task)(); });
                self_queue.cv.notify_one();
            } else {
                size_t idx = next_pool_idx++;
                auto& target_queue = *thread_pools[idx % thread_pools.size()];
                std::lock_guard<std::mutex> queue_lock(target_queue.mtx);
                target_queue.tasks.emplace_back([task]() { (*task)(); });
                target_queue.cv.notify_one();
            }

            total_tasks++;
        }

        return res;
    }

    void waitAll();
    void stop(bool wait_for_tasks = true);

    size_t getTotalTasks() const { return total_tasks.load(); }
    size_t getActiveThreads() const { return active_threads.load(); }
    size_t getTotalThreads() const { return workers.size(); }
    bool isStopped() const { return stop_flag; }

private:
    struct TaskQueue {
        std::deque<std::function<void()>> tasks;
        mutable std::mutex mtx;
        std::condition_variable cv;
        bool is_stopped = false;
    };

    void worker(int id);
    bool trySteal(int self_id, std::function<void()>& task);
    int getRandomThreadId();

    static thread_local int current_thread_pool_idx;

    std::vector<std::thread> workers;
    std::vector<std::unique_ptr<TaskQueue>> thread_pools;

    std::mutex global_mutex;
    std::condition_variable global_cv;
    std::atomic<bool> stop_flag{false};

    std::atomic<size_t> total_tasks{0};
    std::atomic<size_t> active_threads{0};
    std::atomic<size_t> next_pool_idx{0};

    std::mt19937 rng{std::random_device{}()};
};

#endif