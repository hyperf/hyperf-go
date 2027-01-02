// Test the budget and partial-write branches without contacting any endpoint.
#include "launch.c"
#include <assert.h>

int main(void) {
    const int64_t due = 1000000000;
    assert(timely(due, due) == 0);
    assert(timely(due - 1, due) != 0);
    assert(timely(due + LIMIT_NS, due) == 0);
    assert(timely(due + LIMIT_NS + 1, due) == ETIMEDOUT);
    int stop = 0;
    struct stamps s = {0};
    assert(complete(&s, 3, 8, due, due) == EIO && !s.written);
    assert(complete(&s, 8, 8, due, due + LIMIT_NS + 1) == ETIMEDOUT && s.written);
    assert(cancel(&stop) == 2);
    assert(!trip(&stop) && state(&stop) == 2);
    stop = 0;
    assert(trip(&stop) && !trip(&stop));
    assert(cancel(&stop) == 1);
    return 0;
}
