#include "threadpool.h"
#include <pthread.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <stddef.h>

typedef enum {
    TP_RUNNING            = 0,
    TP_SHUTDOWN_GRACEFUL  = 1,
    TP_SHUTDOWN_IMMEDIATE = 2
} threadpool_status_t;

typedef struct {
    void (*function)(void*); 
    void* argument;           
} task_t;  // 任务即 1 次函数调用

struct threadpool_t {
    pthread_mutex_t lock;               // 互斥锁：保护整个结构体的并发访问
    pthread_cond_t  queue_not_empty;    // 条件变量：通知消费者（工作线程）有新任务，可以去处理了
    pthread_cond_t  queue_not_full;     // 条件变量：通知生产者（添加任务的线程）队列有空隙，可以添加新任务了
    
    pthread_t* threads;       // 线程数组
    int thread_count;         // 线程总数

    task_t* queue;            // 任务队列
    int queue_size;           // 队列容量
    int head, tail;           // 队列头尾指针
    int count;                // 当前未处理的任务数
    
    int status;               // 线程池状态标志：0=运行中, 1=优雅关闭, 2=立即关闭

    pthread_cond_t  producers_done;     // 通知销毁者：所有阻塞的生产者已安全退出
    int adders_inflight;                // 正在往队列中添加任务的生产者数量
};

static void __cleanup(threadpool_t* pool)
{
    if (!pool) return;

    free(pool->threads);
    free(pool->queue);
    pthread_mutex_destroy(&(pool->lock));
    pthread_cond_destroy(&(pool->queue_not_empty));
    pthread_cond_destroy(&(pool->queue_not_full));
    pthread_cond_destroy(&(pool->producers_done));

    free(pool); // 最后释放线程池本身
}

static void* __worker(void* threadpool) 
{
    threadpool_t* pool = (threadpool_t*)threadpool;

    while (1) 
    {
        task_t task = {NULL, NULL};

        {
            pthread_mutex_lock(&(pool->lock));

            // 如果没有任务，且线程池处于正常运行状态，就阻塞等待
            while ((pool->count == 0) && (pool->status == TP_RUNNING))   //（这里必须用 while 而不是 if，以避免虚假唤醒）
            {
                pthread_cond_wait(&(pool->queue_not_empty), &(pool->lock));
            }

            // 线程退出条件：
            // 1. 收到"立即关闭"指令 (status == TP_SHUTDOWN_IMMEDIATE)
            // 2. 收到"优雅关闭"指令且队列已空 (status == TP_SHUTDOWN_GRACEFUL && count == 0)
            if ((pool->status == TP_SHUTDOWN_IMMEDIATE) || ((pool->status == TP_SHUTDOWN_GRACEFUL) && (pool->count == 0)))
            {
                pthread_mutex_unlock(&(pool->lock));
                break; // 退出线程循环，线程即将结束
            }

            // 取出任务
            task.function = pool->queue[pool->head].function;
            task.argument = pool->queue[pool->head].argument;
            pool->head = (pool->head + 1) % pool->queue_size;
            pool->count--;                          

            pthread_mutex_unlock(&(pool->lock));
        }

        pthread_cond_signal(&(pool->queue_not_full));  // 消费了一个任务，队列腾出空间了，唤醒可能在等待的生产者（如果有的话）

        // 线程执行该任务（在锁外部执行，保证并发性）
        if (task.function) (*(task.function))(task.argument);
    }

    return NULL;
}


threadpool_t* threadpool_create(int thread_count, int queue_size) 
{
    if (thread_count <= 0 || queue_size <= 0) return NULL;

    threadpool_t* pool = (threadpool_t*)malloc(sizeof(threadpool_t));
    if (pool == NULL) return NULL;

    pool->thread_count    = thread_count;
    pool->queue_size      = queue_size;
    pool->head            = 0;
    pool->tail            = 0;
    pool->count           = 0;
    pool->status          = TP_RUNNING;
    pool->adders_inflight = 0;
    
    pool->threads = (pthread_t*)malloc(sizeof(pthread_t) * thread_count);
    if (!pool->threads) goto err_free_pool; 

    pool->queue = (task_t*)malloc(sizeof(task_t) * queue_size);
    if (!pool->queue) goto err_free_threads;

    if (pthread_mutex_init(&(pool->lock), NULL) != 0)           goto err_free_queue;
    if (pthread_cond_init(&(pool->queue_not_empty), NULL) != 0) goto err_destroy_lock;
    if (pthread_cond_init(&(pool->queue_not_full), NULL) != 0)  goto err_destroy_cond_empty;
    if (pthread_cond_init(&(pool->producers_done), NULL) != 0)  goto err_destroy_cond_full;

    for (int i = 0; i < thread_count; i++)   // 启动所有工作线程
        if (pthread_create(&(pool->threads[i]), NULL, __worker, (void*)pool) != 0)   // 创建线程，让它们去执行 worker 函数
        {
            pthread_mutex_lock(&(pool->lock));
            pool->status = TP_SHUTDOWN_IMMEDIATE; // 创建失败，强制立即关闭
            pthread_mutex_unlock(&(pool->lock));

            pthread_cond_broadcast(&(pool->queue_not_empty)); // 唤醒已创建的线程让它们退出

            for (int j = 0; j < i; j++) pthread_join(pool->threads[j], NULL);
            __cleanup(pool);
            return NULL; 
        }

    return pool;

err_destroy_cond_full:
    pthread_cond_destroy(&(pool->queue_not_full));
err_destroy_cond_empty:
    pthread_cond_destroy(&(pool->queue_not_empty));
err_destroy_lock:
    pthread_mutex_destroy(&(pool->lock));
err_free_queue:
    free(pool->queue);
err_free_threads:
    free(pool->threads);
err_free_pool:
    free(pool);
    return NULL;   // 返回失败
}

int threadpool_add(threadpool_t* pool, void (*function)(void*), void* argument) 
{
    if (pool == NULL || function == NULL) return -1;
    task_t task = {function, argument}; // 先构造好任务

    {
        pthread_mutex_lock(&(pool->lock));

        if (pool->status != TP_RUNNING)     // 只要不是正常运行状态 (status != TP_RUNNING)，就拒绝接单
        {
            pthread_mutex_unlock(&(pool->lock)); 
            return -1; 
        }

        pool->adders_inflight++;    // 生产者进入了阻塞区

        // 如果队列满了，且线程池正常运行，则阻塞生产者（而不是直接丢弃任务）  （Backpressure）
        while ((pool->count == pool->queue_size) && (pool->status == TP_RUNNING))
        {
            pthread_cond_wait(&(pool->queue_not_full), &(pool->lock));
        }

        // 如果唤醒后发现线程池正在销毁，必须执行安全撤退
        if (pool->status != TP_RUNNING)  
        {
            pool->adders_inflight--;
            if (pool->adders_inflight == 0) 
                pthread_cond_signal(&(pool->producers_done)); // 通知销毁线程可以继续了
            pthread_mutex_unlock(&(pool->lock)); 
            return -1; 
        }

        // 将新任务添加到队列尾部
        pool->queue[pool->tail] = task;
        pool->tail = (pool->tail + 1) % pool->queue_size; 
        pool->count++;                  
        
        pool->adders_inflight--;  // 生产者离开了阻塞区

        pthread_cond_signal(&(pool->queue_not_empty));  // 唤醒 1 个线程
        pthread_mutex_unlock(&(pool->lock));
    }

    return 0; 
}

static int __is_worker_thread(threadpool_t* pool) 
{
    pthread_t self = pthread_self();
    for (int i = 0; i < pool->thread_count; ++i) 
        if (pthread_equal(self, pool->threads[i])) return 1;
    return 0;
}

static int __threadpool_destroy(threadpool_t* pool, int shutdown_mode, void (*free_arg_fn)(void*)) 
{
    if (pool == NULL) return -1;
    if (__is_worker_thread(pool)) return -1;  // 工作线程自己不能调用销毁函数

    {
        pthread_mutex_lock(&(pool->lock));

        if (pool->status != TP_RUNNING)   // 如果已经在关闭中，防止重复销毁
        {
            pthread_mutex_unlock(&(pool->lock));
            return -1;
        }

        pool->status = shutdown_mode;

        // 唤醒所有阻塞在条件变量上的线程
        pthread_cond_broadcast(&(pool->queue_not_empty));   // 唤醒所有等待任务的工作线程
        pthread_cond_broadcast(&(pool->queue_not_full));    // 唤醒所有因队列满而阻塞的生产者线程

        while (pool->adders_inflight > 0)   // 等待所有陷入阻塞的生产者安全撤离
            pthread_cond_wait(&(pool->producers_done), &(pool->lock));

        if (shutdown_mode == TP_SHUTDOWN_IMMEDIATE && free_arg_fn != NULL)   // 如果是立即关闭，并且用户提供了清理函数，则清理队列中剩余未执行的任务参数
        {
            while (pool->count > 0) 
            {
                void* arg = pool->queue[pool->head].argument;
                if (arg != NULL) free_arg_fn(arg); // 释放未执行任务占用的堆内存
                pool->head = (pool->head + 1) % pool->queue_size;
                pool->count--;
            }
        }

        pthread_mutex_unlock(&(pool->lock));
    }    

    for (int i = 0; i < pool->thread_count; i++)   // 等待所有 worker 线程完成工作并退出
        pthread_join(pool->threads[i], NULL); 

    __cleanup(pool); // 释放资源
    return 0;
}

int threadpool_destroy(threadpool_t *pool) 
{
    return __threadpool_destroy(pool, 1, NULL); // 1 代表优雅关闭（队列里的任务会被执行完）
}
int threadpool_destroy_immediate(threadpool_t* pool, void (*free_arg_fn)(void*)) 
{
    return __threadpool_destroy(pool, 2, free_arg_fn); // 2 代表立即关闭
}