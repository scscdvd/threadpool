#include "threadpool.h"
#include <functional>
#include <thread>
#include <iostream>
#include <chrono>


threadPool::threadPool():initThreadSize_(0),taskSize_(0),
                        poolMode_(threadMode::MODE_FIXED),
                        taskQueMaxThreshHold_(TASK_MAX_THRESHHOLD) ,
                        isPoolRunning_(false),idleThreadSize_(0),
                        curThreadSize_(0),
                        threadMaxThreshHold_(THREAD_MAX_THRESHHOLD)
{

}

threadPool::~threadPool()
{
    /*释放所有的资源*/
    isPoolRunning_ = false;

    std::unique_lock<std::mutex> lock(taskQueMtx_);
    
    notEmpty_.notify_all(); /*通知所有线程退出*/

    exit_.wait(lock,[this](){return threads_.empty();});//等待线程容器为空

}

/*设置线程池的模式*/
void threadPool::setMode(threadMode mode)
{
    if(checkRunningStatus())
        return;
    poolMode_ = mode;
}

/*设置任务队列阈值*/
void threadPool::setTaskQueMaxThreshHold(int threshHold)
{
    if(checkRunningStatus())
        return;
    taskQueMaxThreshHold_ = threshHold;
}

void threadPool::setThreadQueMaxThreshHold(int threshHold)
{
    if(checkRunningStatus() || poolMode_ == threadMode::MODE_FIXED)
        return;
    threadMaxThreshHold_ = threshHold;
}


/*开始线程池*/
void threadPool::start(size_t initThreadSize)
{
    isPoolRunning_ = true;
    /*记录线程数量*/
    initThreadSize_ = initThreadSize;
    curThreadSize_ = initThreadSize;
    /*创建线程放入容器*/
    for(int i = 0; i < initThreadSize_; i++)
    {
        auto ptr = std::make_unique<Thread>(std::bind(&threadPool::threadFunc,this,std::placeholders::_1));
        int threadId = ptr->getID();
        threads_.emplace(threadId,std::move(ptr));
    }
    /*启动线程*/
    for(int i = 0; i < initThreadSize_; i++)
    {
        threads_[i]->start();
        idleThreadSize_++;
    }
}

void threadPool::threadFunc(int threadId)
{
    auto lastTime = std::chrono::high_resolution_clock().now();
    while(1)
    {
        Task task;
        {
            /*上锁*/
            std::unique_lock<std::mutex> lock(taskQueMtx_);

            
            while(taskQue_.empty())
            {
                if(!checkRunningStatus())/*线程池退出*/
                {
                    threads_.erase(threadId);
                    exit_.notify_all();
                    return;
                }
                
                if(threadMode::MODE_CACHED == poolMode_)
                {
                    if(std::cv_status::timeout == 
                    notEmpty_.wait_for(lock,std::chrono::seconds(1)))
                    {
                        auto now = std::chrono::high_resolution_clock().now();
                        auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
                        if(dur.count() >= THREAD_MAX_TIMEOUT
                            && curThreadSize_ > initThreadSize_)
                        {
                            threads_.erase(threadId);
                            idleThreadSize_--;
                            curThreadSize_--;
                            return;
                        }
                    }
                }
                else
                {
                    /*等待队列不为空*/
                    notEmpty_.wait(lock);
                }
            }
            
            /*从队列取出任务*/
            task = taskQue_.front();
            taskQue_.pop();
            taskSize_--;
            idleThreadSize_--;
            /*如果还有任务在队列中就通知其他任务*/
            if(!taskQue_.empty())
            {
                notEmpty_.notify_all();
            }
            /*取出任务后，任务队列一定不满，通知可以向任务队列中放入任务了*/
            notFull_.notify_all();
        }
        /*运行任务*/
        if(task != nullptr)
            task();
        lastTime = std::chrono::high_resolution_clock().now();//执行完任务更新一下使用到的时间
        idleThreadSize_++;

    }

}

bool threadPool::checkRunningStatus() const
{
    return isPoolRunning_;
}
/***********************************线程实现************************************************/
int Thread::generateId_ = 0;
Thread::Thread(threadFunc func):func_(func),threadId_(generateId_++)
{}

Thread::~Thread()
{}

/*启动线程*/
void Thread::start()
{
    std::thread t(func_,threadId_);
    t.detach();
}

int Thread::getID() const
{
    return threadId_;
}
