#pragma once

#include <condition_variable>
#include <cstddef>
#include <future>
#include <mutex>
#include <vector>

namespace mooncake {

// SDK workers publish staging buffers in completion order. Only the calling
// thread touches the user's CUDA context. Run joins the reader on every exit.
class KvcsReadPipeline {
   public:
    explicit KvcsReadPipeline(size_t count) { ready_.reserve(count); }

    void Ready(size_t index) {
        {
            std::lock_guard lock(mutex_);
            ready_.push_back(index);
        }
        changed_.notify_one();
    }

    template <typename Read, typename Copy>
    void Run(Read read, Copy copy) {
        std::future<void> reader;
        try {
            reader = std::async(std::launch::async, [&] {
                struct Finish {
                    KvcsReadPipeline& pipeline;
                    ~Finish() { pipeline.Close(); }
                } finish{*this};
                read();
            });
        } catch (const std::system_error&) {
            read();
            Close();
        }
        size_t next = 0;
        for (;;) {
            std::unique_lock lock(mutex_);
            changed_.wait(lock, [&] { return next < ready_.size() || done_; });
            if (next == ready_.size()) break;
            const size_t index = ready_[next++];
            lock.unlock();
            copy(index);
        }
        if (reader.valid()) reader.get();
    }

   private:
    void Close() {
        {
            std::lock_guard lock(mutex_);
            done_ = true;
        }
        changed_.notify_one();
    }

    std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<size_t> ready_;
    bool done_ = false;
};

}  // namespace mooncake
