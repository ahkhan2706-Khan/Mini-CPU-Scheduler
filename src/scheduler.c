/*
 * scheduler.c - Mini CPU Scheduler (main program)
 *
 *   ./scheduler <input_file> <fcfs|sjf|srtf|rr|all> [quantum]
 *
 * Threads inside this process:
 *   - main thread   = the DISPATCHER (decides who gets the CPU)
 *   - arrival thread = puts jobs in the ready queue at their arrival time
 *   - one job thread per job (runs only when the dispatcher posts its semaphore)
 *
 * Child processes:
 *   - logger : fork() + dup2() + exec("logger"), reads events from a pipe
 *   - report : fork() + exec("report"), reads final metrics from shared memory
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include "common.h"

#define UNIT_MS    200     /* one time unit = 200 ms of real time */
#define MAX_TIME   10000   /* longest schedule we support (time units) */

enum { FCFS, SJF, SRTF, RR };
static const char *ALGO_NAME[] = { "FCFS", "SJF", "SRTF", "Round Robin" };

/* ------------------------------------------------------------------ */
/* Part 1: job table                                                   */
/* ------------------------------------------------------------------ */
typedef struct {
    char id[MAX_ID];
    int  arrival, burst;
    int  remaining;      /* time still needed                      */
    int  first_start;    /* time of first CPU allocation, -1 = never */
    int  completion;     /* time it finished, -1 = not yet          */
} Job;

static Job jobs[MAX_JOBS];
static int njobs = 0;

/* Compare ids so that P2 < P10 (shorter id first, then alphabetical). */
static int id_cmp(const char *a, const char *b)
{
    size_t la = strlen(a), lb = strlen(b);
    if (la != lb) return la < lb ? -1 : 1;
    return strcmp(a, b);
}

/* Sort by arrival time, then by id. After sorting, a smaller index
 * always means "arrived earlier, or same time with smaller id", which
 * is exactly the tie-break rule from the brief. */
static int job_cmp(const void *x, const void *y)
{
    const Job *a = x, *b = y;
    if (a->arrival != b->arrival) return a->arrival - b->arrival;
    return id_cmp(a->id, b->id);
}

static int load_jobs(const char *path)
{
    FILE *f = fopen(path, "r");
    if (!f) { perror(path); return -1; }

    char line[256];
    int lineno = 0;
    long total = 0;
    while (fgets(line, sizeof line, f)) {
        lineno++;
        char *p = line;
        while (*p == ' ' || *p == '\t') p++;
        if (*p == '#' || *p == '\n' || *p == '\r' || *p == '\0') continue; /* comment/blank */

        char id[64], extra[2];
        int arrival, burst;
        int k = sscanf(p, "%63s %d %d %1s", id, &arrival, &burst, extra);
        if (k != 3) {
            fprintf(stderr, "%s:%d: expected 'job_id arrival burst'\n", path, lineno);
            goto bad;
        }
        if (arrival < 0 || burst <= 0) {
            fprintf(stderr, "%s:%d: arrival must be >= 0 and burst must be > 0\n", path, lineno);
            goto bad;
        }
        if (strlen(id) >= MAX_ID) {
            fprintf(stderr, "%s:%d: job id too long\n", path, lineno);
            goto bad;
        }
        for (int i = 0; i < njobs; i++)
            if (strcmp(jobs[i].id, id) == 0) {
                fprintf(stderr, "%s:%d: duplicate job id %s\n", path, lineno, id);
                goto bad;
            }
        if (njobs == MAX_JOBS) {
            fprintf(stderr, "%s: too many jobs (max %d)\n", path, MAX_JOBS);
            goto bad;
        }
        strcpy(jobs[njobs].id, id);
        jobs[njobs].arrival = arrival;
        jobs[njobs].burst   = burst;
        njobs++;
        total += burst;
        if (arrival + total >= MAX_TIME) {
            fprintf(stderr, "%s: schedule too long (max %d units)\n", path, MAX_TIME);
            goto bad;
        }
    }
    fclose(f);
    if (njobs == 0) { fprintf(stderr, "%s: no jobs in file\n", path); return -1; }
    qsort(jobs, njobs, sizeof(Job), job_cmp);
    return 0;
bad:
    fclose(f);
    return -1;
}

/* ------------------------------------------------------------------ */
/* Shared state of one scheduling run. ALL of it is protected by `lock`. */
/* ------------------------------------------------------------------ */
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

static int now;                    /* current time                        */
static int ready_q[MAX_JOBS];      /* ready queue (job indexes), FIFO order */
static int q_len;
static int released;               /* how many jobs the arrival thread added */
static int gantt[MAX_TIME];        /* who ran in [t, t+1): job index or -1 (IDLE) */
static int gantt_len;
static int log_fd = -1;            /* write end of the pipe to the logger  */

/* Semaphores (all start at 0):
 *   run_sem[i] : dispatcher -> job i  "you may run one time unit"
 *   done_sem   : job -> dispatcher    "I finished my time unit"
 *   tick_sem   : dispatcher -> arrival thread "time `now` has started, add arrivals"
 *   arr_sem    : arrival thread -> dispatcher "arrivals for `now` are in the queue" */
static sem_t run_sem[MAX_JOBS];
static sem_t done_sem, tick_sem, arr_sem;

/* Send one event line to the logger. Caller must hold `lock`. */
static void log_event(const char *job, const char *what)
{
    if (log_fd >= 0) dprintf(log_fd, "[t=%3d] %-4s %s\n", now, job, what);
}

/* --- ready queue helpers (caller holds `lock`) --- */
static void q_push(int j) { ready_q[q_len++] = j; }

static int q_take(int pos)
{
    int j = ready_q[pos];
    for (int k = pos; k < q_len - 1; k++) ready_q[k] = ready_q[k + 1];
    q_len--;
    return j;
}

/* Position in the queue of the best job for SJF / SRTF / FCFS.
 * Ties: smaller index wins (= earlier arrival, then smaller id). */
static int q_best(int algo)
{
    int best = 0;
    for (int k = 1; k < q_len; k++) {
        int a = ready_q[k], b = ready_q[best];
        int ka, kb;
        if (algo == SJF)       { ka = jobs[a].burst;     kb = jobs[b].burst; }
        else if (algo == SRTF) { ka = jobs[a].remaining; kb = jobs[b].remaining; }
        else                   { ka = jobs[a].arrival;   kb = jobs[b].arrival; }
        if (ka < kb || (ka == kb && a < b)) best = k;
    }
    return best;
}

/* ------------------------------------------------------------------ */
/* Part 3: threads                                                     */
/* ------------------------------------------------------------------ */

/* Arrival thread: every time the dispatcher starts a new time unit it
 * posts tick_sem; we add every job whose arrival time == now. */
static void *arrival_thread(void *arg)
{
    (void)arg;
    int next = 0;                      /* jobs[] is sorted by arrival */
    while (next < njobs) {
        sem_wait(&tick_sem);
        pthread_mutex_lock(&lock);
        while (next < njobs && jobs[next].arrival == now) {
            q_push(next);
            printf("[t=%2d] %s arrived\n", now, jobs[next].id);
            log_event(jobs[next].id, "arrived");
            next++;
        }
        released = next;
        pthread_mutex_unlock(&lock);
        sem_post(&arr_sem);
    }
    return NULL;
}

/* Job thread: blocks on its own semaphore; each post = one time unit. */
static void *job_thread(void *arg)
{
    int i = (int)(intptr_t)arg;
    int left;
    do {
        sem_wait(&run_sem[i]);                 /* wait until dispatcher gives us the CPU */

        pthread_mutex_lock(&lock);
        printf("[t=%2d] %s running (remaining %d)\n", now, jobs[i].id, jobs[i].remaining);
        pthread_mutex_unlock(&lock);

        usleep(UNIT_MS * 1000);                /* simulate one unit of work */

        pthread_mutex_lock(&lock);
        left = --jobs[i].remaining;
        pthread_mutex_unlock(&lock);

        sem_post(&done_sem);                   /* tell dispatcher: unit finished */
    } while (left > 0);
    return NULL;
}

/* Dispatcher helper: let the arrival thread add jobs arriving at `now`,
 * and wait until it is done (so the decision below sees them). */
static void release_arrivals(void)
{
    pthread_mutex_lock(&lock);
    int all_in = (released == njobs);
    pthread_mutex_unlock(&lock);
    if (all_in) return;                        /* arrival thread already exited */
    sem_post(&tick_sem);
    sem_wait(&arr_sem);
}

/* ------------------------------------------------------------------ */
/* Part 4: output                                                      */
/* ------------------------------------------------------------------ */
static void print_gantt(void)
{
    printf("\nGantt chart:\n");
    for (int t = 0; t < gantt_len; t++)
        if (t == 0 || gantt[t] != gantt[t - 1])
            printf("| %-4s", gantt[t] < 0 ? "IDLE" : jobs[gantt[t]].id);
    printf("|\n");
    for (int t = 0; t < gantt_len; t++)
        if (t == 0 || gantt[t] != gantt[t - 1])
            printf("%-6d", t);
    printf("%d\n", gantt_len);
}

static void print_table(const AlgoResult *r)
{
    printf("\n%-6s %8s %6s %11s %11s %8s %9s\n",
           "Job", "Arrival", "Burst", "Completion", "Turnaround", "Waiting", "Response");
    for (int i = 0; i < r->njobs; i++) {
        const JobResult *j = &r->jobs[i];
        printf("%-6s %8d %6d %11d %11d %8d %9d\n", j->id, j->arrival, j->burst,
               j->completion, j->turnaround, j->waiting, j->response);
    }
    printf("%-6s %8s %6s %11s %11.2f %8.2f %9.2f\n", "Average", "", "", "",
           r->avg_turnaround, r->avg_waiting, r->avg_response);
    printf("Context switches: %d\n", r->context_switches);
}

/* ------------------------------------------------------------------ */
/* Part 2 + 3: run one algorithm live (this is the dispatcher)         */
/* ------------------------------------------------------------------ */
static void run_algorithm(int algo, int quantum, AlgoResult *out)
{
    /* reset per-run state */
    for (int i = 0; i < njobs; i++) {
        jobs[i].remaining   = jobs[i].burst;
        jobs[i].first_start = -1;
        jobs[i].completion  = -1;
    }
    now = 0; q_len = 0; released = 0; gantt_len = 0;

    if (algo == RR) snprintf(out->name, sizeof out->name, "Round Robin (q = %d)", quantum);
    else            snprintf(out->name, sizeof out->name, "%s", ALGO_NAME[algo]);

    printf("\n==================== %s ====================\n", out->name);
    dprintf(log_fd, "---- %s ----\n", out->name);

    sem_init(&done_sem, 0, 0);
    sem_init(&tick_sem, 0, 0);
    sem_init(&arr_sem, 0, 0);
    pthread_t tid[MAX_JOBS], arr_tid;
    for (int i = 0; i < njobs; i++) {
        sem_init(&run_sem[i], 0, 0);
        pthread_create(&tid[i], NULL, job_thread, (void *)(intptr_t)i);
    }
    pthread_create(&arr_tid, NULL, arrival_thread, NULL);

    int cur = -1;        /* job that currently holds the CPU (-1 = none) */
    int slice = 0;       /* units used in the current RR quantum         */
    int prev = -1;       /* who ran in the previous time unit (-1 = idle/none) */
    int finished = 0, switches = 0;

    release_arrivals();                                  /* jobs arriving at t = 0 */

    while (finished < njobs) {
        pthread_mutex_lock(&lock);

        /* 1. Preemption checks (only if somebody is running). */
        if (cur != -1 && q_len > 0) {
            if (algo == SRTF && jobs[ready_q[q_best(SRTF)]].remaining < jobs[cur].remaining) {
                log_event(jobs[cur].id, "preempted");
                q_push(cur);
                cur = -1;
            } else if (algo == RR && slice == quantum) {
                log_event(jobs[cur].id, "preempted");
                q_push(cur);                             /* back of the queue, AFTER new arrivals */
                cur = -1;
            }
        }
        if (algo == RR && slice == quantum) slice = 0;   /* queue was empty: keep running */

        /* 2. CPU free? pick the next job with the chosen algorithm. */
        if (cur == -1 && q_len > 0) {
            cur = q_take(algo == RR ? 0 : q_best(algo));
            slice = 0;
            if (jobs[cur].first_start == -1) {
                jobs[cur].first_start = now;
                log_event(jobs[cur].id, "started");
            } else {
                log_event(jobs[cur].id, "resumed");
            }
        }

        /* 3. Context switch = job -> different job (idle doesn't count). */
        if (prev != -1 && cur != -1 && prev != cur) {
            switches++;
            printf("[t=%2d] ---- context switch: %s -> %s ----\n", now, jobs[prev].id, jobs[cur].id);
        }
        gantt[gantt_len++] = cur;
        int run = cur;
        if (run == -1) printf("[t=%2d] CPU idle\n", now);
        pthread_mutex_unlock(&lock);

        /* 4. Give the CPU to the job for one time unit (or stay idle). */
        if (run == -1) {
            usleep(UNIT_MS * 1000);
        } else {
            sem_post(&run_sem[run]);
            sem_wait(&done_sem);
        }

        /* 5. Time moves on; book-keeping. */
        pthread_mutex_lock(&lock);
        now++;
        if (run != -1) {
            slice++;
            if (jobs[run].remaining == 0) {
                jobs[run].completion = now;
                log_event(jobs[run].id, "finished");
                finished++;
                cur = -1;
            }
        }
        prev = run;
        pthread_mutex_unlock(&lock);

        release_arrivals();                              /* jobs arriving at the new `now` */
    }

    for (int i = 0; i < njobs; i++) pthread_join(tid[i], NULL);
    pthread_join(arr_tid, NULL);
    for (int i = 0; i < njobs; i++) sem_destroy(&run_sem[i]);
    sem_destroy(&done_sem);
    sem_destroy(&tick_sem);
    sem_destroy(&arr_sem);

    /* metrics */
    double sw = 0, st = 0, sr = 0;
    out->njobs = njobs;
    for (int i = 0; i < njobs; i++) {
        JobResult *r = &out->jobs[i];
        strcpy(r->id, jobs[i].id);
        r->arrival    = jobs[i].arrival;
        r->burst      = jobs[i].burst;
        r->completion = jobs[i].completion;
        r->turnaround = r->completion - r->arrival;
        r->waiting    = r->turnaround - r->burst;
        r->response   = jobs[i].first_start - r->arrival;
        sw += r->waiting; st += r->turnaround; sr += r->response;
    }
    out->avg_waiting    = sw / njobs;
    out->avg_turnaround = st / njobs;
    out->avg_response   = sr / njobs;
    out->context_switches = switches;

    print_gantt();
    print_table(out);
}

/* ------------------------------------------------------------------ */
/* main                                                                */
/* ------------------------------------------------------------------ */
static void usage(const char *p)
{
    fprintf(stderr, "usage: %s <input_file> <fcfs|sjf|srtf|rr|all> [quantum]\n", p);
    exit(1);
}

int main(int argc, char *argv[])
{
    if (argc < 3 || argc > 4) usage(argv[0]);

    int algos[MAX_ALGOS], nalgos = 0;
    const char *a = argv[2];
    if      (!strcmp(a, "fcfs")) algos[nalgos++] = FCFS;
    else if (!strcmp(a, "sjf"))  algos[nalgos++] = SJF;
    else if (!strcmp(a, "srtf")) algos[nalgos++] = SRTF;
    else if (!strcmp(a, "rr"))   algos[nalgos++] = RR;
    else if (!strcmp(a, "all"))  { for (int i = 0; i < MAX_ALGOS; i++) algos[nalgos++] = i; }
    else usage(argv[0]);

    int quantum = 2;                                     /* default if not given */
    if (argc == 4) {
        char *end;
        quantum = (int)strtol(argv[3], &end, 10);
        if (*end != '\0' || quantum <= 0) { fprintf(stderr, "quantum must be a positive integer\n"); return 1; }
    }

    if (load_jobs(argv[1]) != 0) return 1;

    /* The logger and report programs live next to this executable. */
    char dir[512] = ".", logger_path[600], report_path[600];
    const char *slash = strrchr(argv[0], '/');
    if (slash) snprintf(dir, sizeof dir, "%.*s", (int)(slash - argv[0]), argv[0]);
    snprintf(logger_path, sizeof logger_path, "%s/logger", dir);
    snprintf(report_path, sizeof report_path, "%s/report", dir);

    /* ---------- Part 5: logger process (pipe + fork + dup2 + exec) ---------- */
    int pfd[2];
    if (pipe(pfd) == -1) { perror("pipe"); return 1; }
    fflush(stdout);
    pid_t logger_pid = fork();
    if (logger_pid == -1) { perror("fork"); return 1; }
    if (logger_pid == 0) {                               /* child = logger */
        close(pfd[1]);                                   /* logger never writes */
        dup2(pfd[0], STDIN_FILENO);                      /* pipe read end becomes stdin */
        close(pfd[0]);
        execl(logger_path, "logger", (char *)NULL);
        perror("exec logger");
        _exit(1);
    }
    close(pfd[0]);                                       /* scheduler never reads */
    log_fd = pfd[1];
    dprintf(log_fd, "======== %s %s (quantum %d) ========\n", argv[1], a, quantum);

    /* ---------- run the algorithm(s) ---------- */
    AlgoResult results[MAX_ALGOS];
    for (int i = 0; i < nalgos; i++)
        run_algorithm(algos[i], quantum, &results[i]);

    if (nalgos > 1) {
        printf("\n==================== COMPARISON ====================\n");
        printf("%-22s %12s %15s %13s %17s\n", "Algorithm", "Avg waiting",
               "Avg turnaround", "Avg response", "Context switches");
        for (int i = 0; i < nalgos; i++)
            printf("%-22s %12.2f %15.2f %13.2f %17d\n", results[i].name,
                   results[i].avg_waiting, results[i].avg_turnaround,
                   results[i].avg_response, results[i].context_switches);
        printf("\n");
    }

    /* ---------- Part 6: shared memory + report process (fork + exec) ---------- */
    char shm_name[64];
    snprintf(shm_name, sizeof shm_name, "/sched_report_%d", (int)getpid());
    int shm_fd = shm_open(shm_name, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (shm_fd == -1) { perror("shm_open"); return 1; }
    if (ftruncate(shm_fd, sizeof(SharedReport)) == -1) { perror("ftruncate"); return 1; }
    SharedReport *shm = mmap(NULL, sizeof(SharedReport), PROT_READ | PROT_WRITE,
                             MAP_SHARED, shm_fd, 0);
    if (shm == MAP_FAILED) { perror("mmap"); return 1; }
    close(shm_fd);
    sem_init(&shm->ready, 1, 0);                         /* pshared = 1, value 0 */

    fflush(stdout);
    pid_t report_pid = fork();
    if (report_pid == -1) { perror("fork"); return 1; }
    if (report_pid == 0) {                               /* child = report */
        close(log_fd);                                   /* so the logger still gets EOF */
        execl(report_path, "report", shm_name, (char *)NULL);
        perror("exec report");
        _exit(1);
    }

    /* The report is already running and blocked on shm->ready. Write, then post. */
    shm->count = nalgos;
    for (int i = 0; i < nalgos; i++) shm->results[i] = results[i];
    sem_post(&shm->ready);
    waitpid(report_pid, NULL, 0);

    sem_destroy(&shm->ready);
    munmap(shm, sizeof(SharedReport));
    shm_unlink(shm_name);

    /* ---------- shut down the logger: close write end -> logger sees EOF ---------- */
    close(log_fd);
    waitpid(logger_pid, NULL, 0);
    printf("Events written to schedule.log\n");
    return 0;
}
