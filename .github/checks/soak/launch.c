// Linux loopback only. Called through ctypes.CDLL with the GIL released.
// Each contender owns its timestamps. Only the winner ever touches a socket.
#define _GNU_SOURCE
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdint.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define LIMIT_NS 100000000LL
struct stamps {
    int64_t entered, awake, claimed, call, connect, connected, gate, written;
    int64_t attempted, error, first, failed;
};

int64_t launch_limit(void) { return LIMIT_NS; }
size_t stamps_size(void) { return sizeof(struct stamps); }

// stop is a shared ctypes.c_int. 1 reserves the first failure for the
// native winner, 2 means Python requested a stop. Neither can be cleared.
int state(const int *flag) { return __atomic_load_n(flag, __ATOMIC_SEQ_CST); }

static int take(int *flag, int value) {
    int expected = 0;
    return __atomic_compare_exchange_n(flag, &expected, value, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST);
}

static int trip(int *flag) { return take(flag, 1); }

int cancel(int *flag) {
    take(flag, 2);
    return state(flag);
}

static int64_t now(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) return -1;
    return t.tv_sec * 1000000000LL + t.tv_nsec;
}

static int timely(int64_t t, int64_t due) {
    if (t < due) return EINVAL;
    return t - due > LIMIT_NS ? ETIMEDOUT : 0;
}

static int guard(int *stop, int64_t due, int64_t *stamp) {
    struct stat st;
    if (!lstat("STOP", &st)) return ECANCELED;
    if (errno != ENOENT) return errno;
    *stamp = now();
    if (state(stop)) return ECANCELED;
    return timely(*stamp, due);
}

static int connected(int fd, unsigned short port, int64_t due) {
    const int yes = 1;
    if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes))) return errno;
    struct sockaddr_in addr = {.sin_family = AF_INET, .sin_port = htons(port),
                               .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    if (!connect(fd, (struct sockaddr *)&addr, sizeof(addr))) return 0;
    if (errno != EINPROGRESS) return errno;
    struct pollfd p = {.fd = fd, .events = POLLOUT};
    for (;;) {
        int64_t t = now(), left = due + LIMIT_NS - t;
        if (t < 0 || left <= 0) return ETIMEDOUT;
        struct timespec timeout = {.tv_nsec = left};
        int n = ppoll(&p, 1, &timeout, NULL);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return errno;
        if (!n) return ETIMEDOUT;
        int error;
        socklen_t size = sizeof(error);
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &size)) return errno;
        return error;
    }
}

static int complete(struct stamps *s, ssize_t sent, size_t len, int64_t due, int64_t end) {
    if ((size_t)sent != len) return EIO;
    s->written = end;
    return timely(end, due);
}

// -2 means another contender owns the slot. -1 is the single terminal
// error. A nonnegative return transfers the connected socket to Python.
int launch(int *stop, int *claim, int64_t due, unsigned short port,
           const char *request, size_t len, struct stamps *s) {
    struct timespec ts = {.tv_sec = due / 1000000000, .tv_nsec = due % 1000000000};
    int fd = -1, err = 0;
    s->entered = now();
    if (s->entered < due && !state(stop)) {
        do {
            err = clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL);
        } while (err == EINTR && !state(stop));
    }
    s->awake = now();
    if (!take(claim, 1)) return -2;
    s->claimed = now();
    if (err) goto failed;
    err = guard(stop, due, &s->call);
    if (err) goto failed;
    s->connect = now();
    fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) { err = errno; goto failed; }
    err = connected(fd, port, due);
    if (err) goto failed;
    s->connected = now();
    err = guard(stop, due, &s->gate);
    if (err) goto failed;
    s->attempted = 1;
    ssize_t sent = send(fd, request, len, MSG_NOSIGNAL);
    err = sent < 0 ? errno : complete(s, sent, len, due, now());
    if (!err) return fd;
failed:
    s->first = trip(stop);
    s->failed = now();
    s->error = err;
    if (fd >= 0) close(fd);
    return -1;
}
