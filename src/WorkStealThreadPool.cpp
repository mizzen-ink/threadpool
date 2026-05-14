#include "WorkStealThreadPool.hpp"
#include <iostream>

thread_local int WorkStealThreadPool::current_thread_pool_idx = -1;

WorkStealThreadPool::WorkStealThreadPool(int thread_num) {
    if (thread_num <= 0) {
        thread_num = static_cast<int>(std::thread::hardware_concurrency());
        if (thread_num <= 0) {
            thread_num = 4;
        }
    }

    for (int i = 0; i < thread_num; ++i) {
        thread_pools.emplace_back(std::make_unique<TaskQueue>());
    }

    for (int i = 0; i < thread_num; ++i) {
        workers.emplace_back(&WorkStealThreadPool::worker, this, i);
    }

    std::cout << "WorkStealThreadPool initialized with " << thread_num << " threads" << std::endl;
}

WorkStealThreadPool::~WorkStealThreadPool() {
    if (!stop_flag) {
        stop(true);
    }
}

void WorkStealThreadPool::worker(int id) {
    current_thread_pool_idx = id;
    auto& self_queue = *thread_pools[id];

    while (true) {
        std::function<void()> task;
        bool has_task = false;

        {
            std::unique_lock<std::mutex> lock(self_queue.mtx);
            
            self_queue.cv.wait(lock, [&]() {
                return !self_queue.tasks.empty() || stop_flag;
            });

            if (stop_flag && self_queue.tasks.empty()) {
                break;
            }

            task = std::move(self_queue.tasks.back());
            self_queue.tasks.pop_back();
            has_task = true;
        }

        if (has_task && task) {
            active_threads++;
            try {
                task();
            } catch (const std::exception& e) {
                std::cerr << "Thread " << id << " task exception: " << e.what() << std::endl;
            } catch (...) {
                std::cerr << "Thread " << id << " task unknown exception" << std::endl;
            }
            active_threads--;
            total_tasks--;
            global_cv.notify_one();
        }

        while (!stop_flag) {
            std::function<void()> stolen_task;
            if (trySteal(id, stolen_task)) {
                active_threads++;
                try {
                    stolen_task();
                } catch (const std::exception& e) {
                    std::cerr << "Thread " << id << " stolen task exception: " << e.what() << std::endl;
                } catch (...) {
                    std::cerr << "Thread " << id << " stolen task unknown exception" << std::endl;
                }
                active_threads--;
                total_tasks--;
                global_cv.notify_one();
            } else {
                std::this_thread::yield();
                break;
            }
        }
    }

    std::cout << "Worker thread " << id << " exited" << std::endl;
}

bool WorkStealThreadPool::trySteal(int self_id, std::function<void()>& task) {
    int start = getRandomThreadId();
    int num_threads = static_cast<int>(thread_pools.size());

    for (int i = 0; i < num_threads; ++i) {
        int target_id = (start + i) % num_threads;
        
        if (target_id == self_id) {
            continue;
        }

        auto& target_queue = *thread_pools[target_id];
        
        std::unique_lock<std::mutex> lock(target_queue.mtx, std::try_to_lock);
        if (!lock) {
            continue;
        }

        if (target_queue.tasks.empty()) {
            continue;
        }

        task = std::move(target_queue.tasks.front());
        target_queue.tasks.pop_front();
        
        return true;
    }

    return false;
}

int WorkStealThreadPool::getRandomThreadId() {
    std::uniform_int_distribution<int> dist(0, static_cast<int>(thread_pools.size()) - 1);
    return dist(rng);
}

void WorkStealThreadPool::waitAll() {
    std::unique_lock<std::mutex> lock(global_mutex);
    global_cv.wait(lock, [this]() {
        return total_tasks == 0;
    });
}

void WorkStealThreadPool::stop(bool wait_for_tasks) {
    {
        std::lock_guard<std::mutex> lock(global_mutex);
        if (stop_flag) return;
        stop_flag = true;
    }

    for (auto& queue : thread_pools) {
        std::lock_guard<std::mutex> lock(queue->mtx);
        queue->is_stopped = true;
        queue->cv.notify_all();
    }

    if (wait_for_tasks) {
        waitAll();
    }

    for (auto& thread : workers) {
        if (thread.joinable()) {
            thread.join();
        }
    }

    std::cout << "WorkStealThreadPool stopped successfully" << std::endl;
}