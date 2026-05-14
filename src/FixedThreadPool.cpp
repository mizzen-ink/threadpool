#include "FixedThreadPool.hpp"
#include <iostream>

FixedThreadPool::FixedThreadPool(size_t thread_num) {
    if (thread_num == 0) thread_num = 4;

    for (size_t i = 0; i < thread_num; ++i) {
        workers.emplace_back(&FixedThreadPool::worker, this);
    }

    std::cout << "FixedThreadPool initialized with " << thread_num << " threads" << std::endl;
}

FixedThreadPool::~FixedThreadPool() {
    if (!stop_flag) {
        stop(true);
    }
}

void FixedThreadPool::worker() {
    while (true) {
        std::function<void()> task;

        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            condition.wait(lock, [this]() {
                return !tasks.empty() || stop_flag;
            });

            if (stop_flag && tasks.empty()) {
                return;
            }

            task = std::move(tasks.front());
            tasks.pop();
        }

        active_threads++;
        try {
            task();
        } catch (const std::exception& e) {
            std::cerr << "Task execution exception: " << e.what() << std::endl;
        } catch (...) {
            std::cerr << "Task execution unknown exception" << std::endl;
        }
        active_threads--;
        total_tasks--;
        all_done_cv.notify_one();
    }
}

void FixedThreadPool::waitAll() {
    std::unique_lock<std::mutex> lock(queue_mutex);
    all_done_cv.wait(lock, [this]() {
        return total_tasks == 0;
    });
}

void FixedThreadPool::stop(bool wait_for_tasks) {
    {
        std::lock_guard<std::mutex> lock(queue_mutex);
        if (stop_flag) return;
        stop_flag = true;
    }

    condition.notify_all();

    if (wait_for_tasks) {
        waitAll();
    }

    for (auto& t : workers) {
        if (t.joinable()) {
            t.join();
        }
    }

    std::cout << "FixedThreadPool stopped successfully" << std::endl;
}