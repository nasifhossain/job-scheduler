// light_task: a fast, low-resource workload for exercising the scheduler's
// command+image execution path (or binary_uri, once compiled — see below).
// Counts primes up to N via a Sieve of Eratosthenes; N defaults small enough
// to finish in well under a second.
//
// Build for the command+image path (run inside any image with a compiler,
// or precompile and bake into a custom image):
//   g++ -O2 -o light_task light_task.cpp
//
// Build a static binary suitable for the binary_uri artifact path (runs in
// a minimal/scratch image with no libc dependency):
//   g++ -O2 -static -o light_task light_task.cpp
//
// Usage: light_task [N]   (default N = 100000)

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <vector>

int main(int argc, char** argv) {
    long n = 100000;
    if (argc > 1) {
        n = std::strtol(argv[1], nullptr, 10);
        if (n < 2) n = 100000;
    }

    auto start = std::chrono::steady_clock::now();

    std::vector<bool> composite(n + 1, false);
    long count = 0;
    for (long i = 2; i <= n; ++i) {
        if (composite[i]) continue;
        ++count;
        for (long j = i * i; j <= n; j += i) {
            composite[j] = true;
        }
    }

    auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

    std::cout << "light_task: found " << count << " primes up to " << n
              << " in " << elapsed << "s" << std::endl;
    return 0;
}
