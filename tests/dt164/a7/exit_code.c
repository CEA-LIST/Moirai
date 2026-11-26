/*
 * DT.164a7 (spec: cea-cdrt-knowledge/spec/items/DT.164a7.md): preloaded beside EC.03c2's
 * loopback_bind.so into the nodes node_diff.sh starts. A node that ends through exit()
 * (std::process::exit) writes its code to $DT164_EXIT_FILE first; nothing else changes.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>

void exit(int code)
{
    const char *path = getenv("DT164_EXIT_FILE");
    if (path != NULL && *path != '\0') {
        FILE *f = fopen(path, "w");
        if (f != NULL) {
            fprintf(f, "%d\n", code);
            fclose(f);
        }
    }
    void (*real_exit)(int) = (void (*)(int))dlsym(RTLD_NEXT, "exit");
    real_exit(code);
    __builtin_unreachable();
}
