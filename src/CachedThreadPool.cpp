#include "CachedThreadPool.hpp"
#include <iostream>

CachedThreadPool::CachedThreadPool(size_t min_th, size_t max_th, std::chrono::seconds idle)
    : min_threads(min_th), max_threads(max_th), idle_timeout(idle)
{
    if (min_threads == 0) min_threads = 2;
    if (max_threads < min_threads) max_threads = min_threads;

    for (size_t i = 0; i < min_threads; ++i) {
        addWorker();
    }

    std::cout << "CachedThreadPool initialized with " 
              << min_threads << " core threads, max " 
              << max_threads << " threads" << std::endl;
}

CachedThreadPool::~CachedThreadPool() {
    if (!stop_flag) {
        stop(true);
    }
}

void CachedThreadPool::addWorker() {
    workers.emplace_back(&CachedThreadPool::worker, this);
    std::cout << "New worker thread added, total threads: " << workers.size() << std::endl;
}

void CachedThreadPool::worker() {
    while (true) {
        std::function<void()> task;

        {
            std::unique_lock<std::mutex> lock(queue_mutex);

            // 空闲等待，超时则销毁线程
            while (!stop_flag && tasks.empty()) {
                if (condition.wait_for(lock, idle_timeout) == std::cv_status::timeout) {
                    if (workers.size() > min_threads) {
                        std::cout << "Worker thread idle timeout, exiting. Remaining threads: " 
                                  << workers.size() - 1 << std::endl;
                        return;
                    }
                }
            }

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

void CachedThreadPool::waitAll() {
    std::unique_lock<std::mutex> lock(queue_mutex);
    all_done_cv.wait(lock, [this]() {
        return total_tasks == 0;
    });
}

void CachedThreadPool::stop(bool wait_for_tasks) {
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

    std::cout << "CachedThreadPool stopped successfully" << std::endl;
}