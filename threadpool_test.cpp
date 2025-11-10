#include <iostream>
#include "threadPool.h"
#include <chrono>
#include <thread>
#include <future>
using namespace std;
using uLong = unsigned long long;

int run(int v1,int v2)
{
    uLong sum = 0;
    for(int i = v1; i <= v2; i++)
        sum += i;
    std::this_thread::sleep_for(std::chrono::seconds(5));
    return sum;
}

int main(int argc,char*argv[])
{
    {
        threadPool pool;
        pool.setMode(threadMode::MODE_CACHED);
        pool.start(2);
        future<int> r = pool.submitTask(run,1,100);
        pool.submitTask(run,1,100);
        pool.submitTask(run,1,100);
        pool.submitTask(run,1,100);
        pool.submitTask(run,1,100);
        cout << r.get() << endl;
    }
    return 0;
}