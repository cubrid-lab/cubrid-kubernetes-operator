/* Disposable #1139 Kind diagnostic. Never merge this fixture into main. */
#include <fcntl.h>
#include <signal.h>
#include <unistd.h>

static void __attribute__((constructor)) stop_one_heartbeat(void)
{
    char executable[4096];
    ssize_t len = readlink("/proc/self/exe", executable, sizeof(executable));
    if (len <= 0 || len >= (ssize_t)sizeof(executable))
        return;
    int fd = open("/tmp/s10-role-deadline-fired", O_CREAT | O_EXCL | O_WRONLY, 0600);
    if (fd < 0)
        return;
    ssize_t written = write(fd, executable, (size_t)len);
    close(fd);
    if (written == len)
        raise(SIGSTOP);
}
