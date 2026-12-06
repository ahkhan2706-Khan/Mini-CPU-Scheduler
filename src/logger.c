/*
 * logger.c - the logger process.
 *
 * Started by the scheduler with fork() + exec(). Before exec, the scheduler
 * used dup2() so that our STANDARD INPUT is the read end of a pipe.
 * So we simply read lines from stdin and append them to schedule.log.
 * When the scheduler closes its write end, fgets() returns NULL (EOF) and we exit.
 */
#include <stdio.h>

int main(void)
{
    FILE *out = fopen("schedule.log", "a");
    if (!out) { perror("schedule.log"); return 1; }

    char line[512];
    while (fgets(line, sizeof line, stdin)) {   /* stdin == pipe read end */
        fputs(line, out);
        fflush(out);
    }
    fclose(out);
    return 0;
}
