#include "PriorityThreadPool.hpp"
#include <iostream>

PriorityThreadPool::PriorityThreadPool(size_t thread_num) {
    if (thread_num == 0) thread_num = 4;

    for (size_t i = 0; i < thread_num; ++i) {
        workers.emplace_back(&PriorityThreadPool::worker, this);
    }
}

PriorityThreadPool::~PriorityThreadPool() {
    if (!stop_flag) stop(true);
}

void PriorityThreadPool::worker() {
    while (true) {
        PriorityTask task;

        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            condition.wait(lock, [this]() {
                return !tasks.empty() || stop_flag;
            });

            if (stop_flag && tasks.empty()) return;

            task = std::move(tasks.top());
            tasks.pop();
        }

        active_threads++;
        try {
            task.func();
        } catch (...) {}
        active_threads--;
        total_tasks--;
        all_done_cv.notify_one();
    }
}

void PriorityThreadPool::waitAll() {
    std::unique_lock<std::mutex> lock(queue_mutex);
    all_done_cv.wait(lock, [this]() { return total_tasks == 0; });
}

void PriorityThreadPool::stop(bool wait_for_tasks) {
    {
        std::lock_guard<std::mutex> lock(queue_mutex);
        if (stop_flag) return;
        stop_flag = true;
    }

    condition.notify_all();
    if (wait_for_tasks) waitAll();

    for (auto& t : workers) {
        if (t.joinable()) t.join();
    }
}