#pragma once

#include <cerrno>
#include <functional>

#include <sys/wait.h>
#include <unistd.h>

#include "tests/assert.h"

namespace tests {

void ForkTest(std::function<void()> parent_work, std::function<void(pid_t)> child_work) {
    ASSERT(parent_work);
    ASSERT(child_work);

    int pid = fork();
    ASSERT(pid >= 0);
    if (pid > 0) {
        parent_work();

        int status;
        pid_t result;
        do {
            result = waitpid(pid, &status, 0);
        } while (result == -1 && errno == EINTR);
        ASSERT(result == pid);
        ASSERT(WIFEXITED(status));
        ASSERT(WEXITSTATUS(status) == 0);
    } else {
        child_work(getppid());
        _exit(0);
    }
}
}  // namespace tests
