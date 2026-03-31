#pragma once

#ifdef __cplusplus
extern "C" {
#endif

typedef struct threadpool_t threadpool_t;

/**
 * @brief 创建线程池
 * @param thread_count 工作线程数量
 * @param queue_size 任务队列的容量
 * @return 成功返回线程池指针，失败返回 NULL
 */
threadpool_t* threadpool_create(int thread_count, int queue_size);                 


/**
 * @brief 向线程池添加任务
 * @param pool 线程池指针
 * @param function 任务函数指针
 * @param argument 任务函数的参数
 * @return 成功返回 0，失败（如线程池正在关闭）返回 -1
 * * @note 提交给线程池执行的函数必须是能够正常返回的普通函数。绝对不要在任务函数内部调用 pthread_exit() 或者写死循环，否则执行该任务的工作线程将永远无法回到线程池中，导致线程池容量永久枯竭。
 * * @warning 调用者必须保证在调用 destroy 之后，没有任何线程再试图调用 add。
 * * @warning threadpool_destroy() 和 threadpool_destroy_immediate() 只能由线程池外部线程调用，不能由线程池自身的 worker 线程调用。
 */
int threadpool_add(threadpool_t* pool, void (*function)(void*), void* argument);  


/**
 * @brief 优雅销毁线程池（等待队列中的所有任务全部执行完毕后再销毁）
 * @param pool 线程池指针
 * @return 成功返回 0，失败返回 -1
 */
int threadpool_destroy(threadpool_t* pool);                                        


/**
 * @brief 立即销毁线程池（丢弃队列中尚未执行的任务，正在执行的任务会执行完）
 * @param pool 线程池指针
 * @param free_arg_fn 清理回调函数：如果 argument 涉及堆内存分配，提供 free 函数释放未执行任务的参数内存，传 NULL 表示不需要清理。
 * @return 成功返回 0，失败返回 -1
 */
int threadpool_destroy_immediate(threadpool_t* pool, void (*free_arg_fn)(void*)); 

#ifdef __cplusplus
}
#endif