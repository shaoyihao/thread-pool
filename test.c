#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <stdatomic.h>
#include <pthread.h>
#include "threadpool.h"

#define  NUM_THREADS  8            // 工作线程数（建议设置为 CPU 核心数）
#define  QUEUE_SIZE   65536        // 任务队列容量
#define  NUM_TASKS    5000000      // 投递的总任务数

atomic_int completed_tasks = 0;
void dummy_task(void* arg) 
{
    atomic_fetch_add_explicit(&completed_tasks, 1, memory_order_relaxed);
}

double get_current_time() 
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1000000000.0;
}

int main() 
{
    printf("工作线程数 : %d\n", NUM_THREADS);
    printf("队列容量   : %d\n", QUEUE_SIZE);
    printf("投递任务数 : %d\n", NUM_TASKS);
    printf("------------------------------------------\n");

    threadpool_t* pool = threadpool_create(NUM_THREADS, QUEUE_SIZE);
    if (pool == NULL) 
    {
        fprintf(stderr, "错误: 无法创建线程池。\n");
        return 1;
    }

    printf("线程池创建成功，开始投递任务...\n");

    double start_time = get_current_time();
    for (int i = 0; i < NUM_TASKS; i++)   // Main Thread 作为生产者线程，不断调用 threadpool_add() 投递任务，队列满时，主线程会被阻塞
    {
        if (threadpool_add(pool, dummy_task, NULL) != 0) 
        {
            fprintf(stderr, "错误: 添加任务失败 (第 %d 个)。\n", i);
            break;
        }
    }
    double add_done_time = get_current_time();

    printf("所有任务已成功入队！耗时: %.4f 秒\n", add_done_time - start_time);
    printf("正在等待工作线程处理完毕并销毁线程池...\n");
    threadpool_destroy(pool);  // 优雅销毁线程池（会阻塞等待队列中所有任务执行完毕）
    double end_time = get_current_time();

    double total_time = end_time - start_time;
    int final_count = atomic_load(&completed_tasks);
    printf("------------------------------------------\n");
    printf("测试结果:\n");
    printf("期望完成任务 : %d\n", NUM_TASKS);
    printf("实际完成任务 : %d %s\n", final_count, (final_count == NUM_TASKS) ? "✅" : "❌");
    printf("总耗时      : %.4f 秒\n", total_time);
    printf("吞吐量      : %.0f 任务/秒\n", NUM_TASKS / total_time);
    printf("==========================================\n");

    return 0;
}