#ifndef _THREADPOOL_H
#define _THREADPOOL_H

#include <vector>
#include <queue>
#include <memory>
#include <atomic>
#include <thread>
#include <functional>
#include <condition_variable>
#include <mutex>
#include <functional>
#include <atomic>
#include <unordered_map>
#include <future>

/*
example:
    threadPool pool;
    //pool.setMode(threadMode::MODE_CACHED);
    pool.start(4);
    future<int> r = pool.submitTask(task,arg...);
    r.get();//result
*/
const int TASK_MAX_THRESHHOLD = INT32_MAX;
const int THREAD_MAX_THRESHHOLD = 500;
const int THREAD_MAX_TIMEOUT = 60;


/*线程池的模式*/
enum class threadMode
{
    MODE_FIXED,     /*固定数量*/
    MODE_CACHED     /*动态增长*/
};


class Thread
{
public:
    using threadFunc = std::function<void(int)>;
    Thread(threadFunc func);

    ~Thread();
    /*启动线程*/
    void start();

    int getID() const;

private:
    threadFunc func_;
    static int generateId_;  /*线程ID生成器*/
    int threadId_;           /*线程ID*/

};


class threadPool
{
public:
    threadPool();

    ~threadPool();

    /*设置线程池的模式*/
    void setMode(threadMode mode);

    /*设置任务队列阈值*/
    void setTaskQueMaxThreshHold(int threshHold);

    /*设置最大任务上限*/
    void setThreadQueMaxThreshHold(int threshHold);

    /*向任务队列提交任务*/
    template <typename Func,typename... Args>
    auto submitTask(Func&& func,Args&&... args)-> std::future<decltype(func(args...))>
    {
        using Rtype = decltype(func(args...));
        auto task = std::make_shared<std::packaged_task<Rtype()>>(
            std::bind(std::forward<Func>(func),std::forward<Args>(args)...)
        );
        std::future<Rtype> result = task->get_future();

        /*获取锁*/
        std::unique_lock<std::mutex> lock(taskQueMtx_);
        
        /*等待任务队列不满的时候或者超时*/
        if(!notFull_.wait_for(lock,std::chrono::seconds(1),
            [this](){return taskQue_.size() < taskQueMaxThreshHold_;}))
        {
            // throw "thread taskQue is full,timeout!!!";
            auto task = std::make_shared<std::packaged_task<Rtype()>>(
                [](){return Rtype();});
            (*task)();
            return task->get_future();
        }

        /*任务入队*/
        taskQue_.emplace([task]()
        {
            (*task)();
        });
        taskSize_++;
        /*通知其他线程任务队列里面有任务了*/
        notEmpty_.notify_all();

        /*如果是动态线程池，那么如果没有空闲线程就需要创建线程并且没有空闲线程*/
        if(poolMode_ == threadMode::MODE_CACHED && taskSize_ > idleThreadSize_ 
            && curThreadSize_ < threadMaxThreshHold_)
        {
            auto ptr = std::make_unique<Thread>(std::bind(&threadPool::threadFunc,this,std::placeholders::_1));
            int threadId = ptr->getID();
            threads_.emplace(threadId,std::move(ptr));;
            threads_[threadId]->start();
            curThreadSize_++;
            idleThreadSize_++;
        }

        return result;

    }

    /*开始线程池*/
    void start(size_t initThreadSize = std::thread::hardware_concurrency());

    /*禁止拷贝构造*/
    threadPool(const threadPool&) = delete;

    threadPool& operator=(const threadPool&) = delete;

private:
    //线程函数
    void threadFunc(int threadId);
    //检车线程池的状态
    bool checkRunningStatus() const;
private:
    // std::vector<std::unique_ptr<Thread>> threads_;          /*线程容器*/
    std::unordered_map<int,std::unique_ptr<Thread>>threads_;/*线程容器*/
    size_t initThreadSize_;                                 /*线程个数*/
    std::atomic_bool isPoolRunning_;                        /*当前线程池状态*/
    std::atomic_int idleThreadSize_;                        /*空闲线程*/
    std::atomic_int curThreadSize_;                         /*当前线程个数*/
    int threadMaxThreshHold_;                               /*线程上限阈值*/

    using Task = std::function<void()>;
    std::queue<Task> taskQue_;             /*任务队列*/   
    std::atomic_int taskSize_;                              /*任务数量*/
    int taskQueMaxThreshHold_;                              /*最大任务数量*/

    std::mutex  taskQueMtx_;                                /*任务队列锁*/
    std::condition_variable notFull_;                       /*任务队列不满*/
    std::condition_variable notEmpty_;                      /*任务队列不空*/
    std::condition_variable exit_;                          /*退出通知*/

    threadMode poolMode_;                                   /*当前线程池模式*/
};



#endif // !_THREADPOOL_H
