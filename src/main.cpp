
#include <iostream>
#include <chrono>
#include <vector>
#include "FixedThreadPool.hpp"
#include "CachedThreadPool.hpp"
#include "PriorityThreadPool.hpp"
#include "ScheduledThreadPool.hpp"
#include "WorkStealThreadPool.hpp"

using namespace std;

void testFixedThreadPool() {
    cout << "\n=== Testing FixedThreadPool ===" << endl;
    FixedThreadPool pool(4);

    vector<future<int>> futures;
    for (int i = 0; i < 10; ++i) {
        futures.emplace_back(pool.enqueue([i]() {
            cout << "Fixed task " << i << " running on thread " << this_thread::get_id() << endl;
            this_thread::sleep_for(chrono::milliseconds(100));
            return i * i;
        }));
    }

    for (auto& f : futures) {
        cout << "Fixed task result: " << f.get() << endl;
    }

    pool.stop();
}

void testCachedThreadPool() {
    cout << "\n=== Testing CachedThreadPool ===" << endl;
    CachedThreadPool pool(2, 8, chrono::seconds(2));

    // 提交大量任务，测试动态扩容
    for (int i = 0; i < 20; ++i) {
        pool.enqueue([i]() {
            cout << "Cached task " << i << " running on thread " << this_thread::get_id() << endl;
            this_thread::sleep_for(chrono::milliseconds(200));
        });
    }

    pool.waitAll();
    cout << "All cached tasks completed" << endl;

    // 等待空闲线程超时回收
    this_thread::sleep_for(chrono::seconds(3));
    cout << "Current threads: " << pool.getTotalThreads() << endl;

    pool.stop();
}

void testPriorityThreadPool() {
    cout << "\n=== Testing PriorityThreadPool ===" << endl;
    PriorityThreadPool pool(2);

    // 提交不同优先级的任务
    pool.enqueue(1, []() { cout << "Low priority task (1)" << endl; });
    pool.enqueue(5, []() { cout << "High priority task (5)" << endl; });
    pool.enqueue(3, []() { cout << "Medium priority task (3)" << endl; });
    pool.enqueue(10, []() { cout << "Highest priority task (10)" << endl; });

    pool.waitAll();
    pool.stop();
}



void testScheduledThreadPool() {
    cout << "\n=== Testing ScheduledThreadPool ===" << endl;
    ScheduledThreadPool pool(2, 4);

    // 延迟执行任务
    auto future = pool.schedule(1000, []() {
        cout << "Delayed task executed after 1 second" << endl;
        return 42;
    });
    cout << "Delayed task result: " << future.get() << endl;

    // 周期性执行任务
    pool.scheduleAtFixedRate(2000, 1000, []() {
        static int count = 0;
        cout << "Periodic task executed " << ++count << " times" << endl;
    });

    // 运行5秒
    this_thread::sleep_for(chrono::seconds(5));
    pool.stop();
}

void testWorkStealThreadPool() {
    cout << "\n=== Testing WorkStealThreadPool ===" << endl;
    WorkStealThreadPool pool;

    vector<future<int>> futures;
    for (int i = 0; i < 20; ++i) {
        futures.emplace_back(pool.enqueue([i]() {
            cout << "WorkSteal task " << i << " running on thread " << this_thread::get_id() << endl;
            this_thread::sleep_for(chrono::milliseconds(50));
            return i;
        }));
    }

    for (auto& f : futures) {
        f.get();
    }

    cout << "All work steal tasks completed" << endl;
    pool.stop();
}

int main() {
    try {
        // 取消注释测试对应的线程池
        testFixedThreadPool();
        // testCachedThreadPool();
        // testPriorityThreadPool();
        // testSingleThreadPool();
        // testScheduledThreadPool();
        // testWorkStealThreadPool();
    } catch (const exception& e) {
        cerr << "Error: " << e.what() << endl;
        return 1;
    }

    return 0;
}