# Thread Pool

A lightweight, high-performance thread pool written in C using POSIX threads (`pthreads`).

## 🚀 Quick Start

This project includes a high-intensity stress test (`test.c`) that submits 5000000 tasks to verify throughput and stability.

```bash
git clone https://github.com/shaoyihao/thread-pool.git
cd thread-pool
gcc -O3 test.c threadpool.c -o threadpool_test -lpthread   # Compile the code (requires pthread library)
./threadpool_test                                          # Run the test
```


## License

This project is licensed under the MIT License. Pull requests and issues are welcome!