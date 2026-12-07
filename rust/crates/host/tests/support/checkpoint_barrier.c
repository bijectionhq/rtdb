#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/param.h>
#include <unistd.h>

#define STRINGIFY_INNER(number) #number
#define STRINGIFY(number) STRINGIFY_INNER(number)

__attribute__((used, noinline))
static int checkpoint_barrier(int fd, int operation) {
    const char *scratch = getenv("RTDB_TEST_CHECKPOINT_SCRATCH");
    const char *receipt = getenv("RTDB_TEST_CHECKPOINT_RECEIPT");
    char path[MAXPATHLEN];
    if (scratch == NULL || receipt == NULL || fcntl(fd, F_GETPATH, path) != 0 ||
        strncmp(scratch, path, strlen(scratch)) != 0 ||
        path[strlen(scratch)] != '/' || strchr(path + strlen(scratch) + 1, '/') != NULL) {
        return fcntl(fd, operation);
    }

    FILE *marker = fopen(receipt, "wx");
    if (marker == NULL || fprintf(marker, "%s\n", path) < 0 || fclose(marker) != 0) {
        abort();
    }
    for (;;) pause();
}

// Darwin arm64 passes variadic arguments on the stack, so forwarding must preserve it.
__attribute__((naked))
static int fixture_fcntl(int fd, int operation, ...) {
    __asm__("cmp w1, #" STRINGIFY(F_BARRIERFSYNC) "\n"
            "b.eq 1f\n"
            "b _fcntl\n"
            "1: b _checkpoint_barrier\n");
}

__attribute__((used, section("__DATA,__interpose")))
static const struct { const void *replacement, *original; } interpose_fcntl = {
    (const void *)&fixture_fcntl, (const void *)&fcntl
};
