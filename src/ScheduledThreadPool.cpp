#include "ScheduledThreadPool.hpp"
#include <iostream>

ScheduledThreadPool::ScheduledThreadPool(size_t min_th, size_t max_th, std::chrono::seconds idle)
    : min_threads(min_th), max_threads(max_th), idle_timeout(idle)
{
    if (min_threads == 0) min_threads = 2;
    if (max_threads < min_threads) max_threads = min_threads;

    for (size_t i = 0; i < min_threads; ++i) {
        addWorker();
    }

    std::cout << "ScheduledThreadPool initialized with " 
              << min_threads << " core threads, max " 
              << max_threads << " threads" << std::endl;
}

ScheduledThreadPool::~ScheduledThreadPool() {
    if (!stop_flag) {
        stop(true);
    }
}

void ScheduledThreadPool::addWorker() {
    workers.emplace_back(&ScheduledThreadPool::worker, this);
}

void ScheduledThreadPool::worker() {
    while (true) {
        std::unique_lock<std::mutex> lock(queue_mutex);

        // 空闲等待
        while (!stop_flag && tasks.empty()) {
            if (condition.wait_for(lock, idle_timeout) == std::cv_status::timeout) {
                if (workers.size() > min_threads) {
                    std::cout << "Worker thread idle timeout, exiting" << std::endl;
                    return;
                }
            }
        }

        if (stop_flag && tasks.empty()) {
            return;
        }

        // 获取最早要执行的任务
        ScheduledTask scheduled_task = tasks.top();
        tasks.pop();

        // 等待到任务执行时间
        auto now = std::chrono::steady_clock::now();
        if (scheduled_task.next_run_time > now) {
            condition.wait_until(lock, scheduled_task.next_run_time);
            
            if (stop_flag) {
                return;
            }
        }

        // 执行任务
        active_threads++;
        lock.unlock();

        try {
            scheduled_task.task();
        } catch (const std::exception& e) {
            std::cerr << "Task execution exception: " << e.what() << std::endl;
        } catch (...) {
            std::cerr << "Task execution unknown exception" << std::endl;
        }

        lock.lock();
        active_threads--;
        total_tasks--;

        // 周期性任务重新入队
        if (scheduled_task.is_periodic && !stop_flag) {
            scheduled_task.next_run_time = std::chrono::steady_clock::now() 
                                          + scheduled_task.interval;
            tasks.emplace(scheduled_task);
            total_tasks++;
        }

        all_done_cv.notify_one();
    }
}

void ScheduledThreadPool::waitAll() {
    std::unique_lock<std::mutex> lock(queue_mutex);
    all_done_cv.wait(lock, [this]() {
        return total_tasks == 0;
    });
}

void ScheduledThreadPool::stop(bool wait_for_tasks) {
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

    std::cout << "ScheduledThreadPool stopped successfully" << std::endl;
}