
// Each row in the process table is backed by a real thread that waits
// to be scheduled, executes its CPU burst, then marks itself TERMINATED.
// Process threads   -- one per process; block on a condition variable
//                      until the scheduler sets their state to RUNNING
// Scheduler threads -- exclusive writers; drive state transitions and
// signal process threads when it is their turn
// Reader threads    -- observe the table concurrently

// Compile: gcc process_execution.c -o process_execution -lpthread
// Run:     ./process_execution processes.txt


#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>

#define NUM_READERS    3
#define NUM_SCHEDULERS 2
#define MAX_TABLE_SIZE 64

// Process struct
typedef struct {
    int  pid, arrival_time, burst_time, priority;
    char state[16];  // "NEW", "READY", "RUNNING", "WAITING", "SUSPENDED", or "TERMINATED"

    pthread_t thread; // the OS thread that backs this process
    pthread_mutex_t mtx; // pairs with cond; guards the CV predicate
    pthread_cond_t cond; // process thread sleeps here until RUNNING
} Process;

static Process table[MAX_TABLE_SIZE];
static int table_size = 0;


// Readers-writers lock (whole-table access control)
static pthread_mutex_t rw_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t write_lock = PTHREAD_MUTEX_INITIALIZER;
static int reader_count = 0;

static volatile int simulation_done = 0;
static time_t       start_time      = 0;  // set in main before threads start

static void reader_enter(void) {
    pthread_mutex_lock(&rw_mutex);
    reader_count++;
    if (reader_count == 1)
        pthread_mutex_lock(&write_lock);
    pthread_mutex_unlock(&rw_mutex);
}

static void reader_exit(void) {
    pthread_mutex_lock(&rw_mutex);
    reader_count--;
    if (reader_count == 0)
        pthread_mutex_unlock(&write_lock);
    pthread_mutex_unlock(&rw_mutex);
}

// Load processes from the specified file into the global table. The file should
// have the following format (with a header line):
// PID Arrival Burst Priority
static void load_processes(const char *filename) {
    FILE *f = fopen(filename, "r");
    if (!f) {
        fprintf(stderr, "Error: cannot open '%s'\n", filename);
        exit(1);
    }

    char line[128];
    fgets(line, sizeof(line), f);  // skips header line

    while (table_size < MAX_TABLE_SIZE &&
           fscanf(f, "%d %d %d %d",
                  &table[table_size].pid,
                  &table[table_size].arrival_time,
                  &table[table_size].burst_time,
                  &table[table_size].priority) == 4) {
        snprintf(table[table_size].state, sizeof(table[table_size].state), "NEW");
        pthread_mutex_init(&table[table_size].mtx, NULL);
        pthread_cond_init(&table[table_size].cond, NULL);
        table_size++;
    }
    fclose(f);

    if (table_size == 0) {
        fprintf(stderr, "Error: no valid entries in '%s'\n", filename);
        exit(1);
    }
}

//  Process thread                                                       
                                                                  
//  Blocks on p->cond until the scheduler sets state to RUNNING, then
//  sleeps for burst_time (simulating CPU work), then marks itself
//  TERMINATED under write_lock so readers always see a consistent state.
void *process_thread(void *arg) {
    Process *p = (Process *)arg;
    printf("Process PID=%-4d  started     (NEW)\n", p->pid);

    /* Step through each state the scheduler assigns, logging every transition.
       The loop only exits when the scheduler finally grants the CPU (RUNNING)
       or cancels the process (TERMINATED). */
    pthread_mutex_lock(&p->mtx);
    while (strcmp(p->state, "RUNNING")    != 0 &&
           strcmp(p->state, "TERMINATED") != 0) {
        pthread_cond_wait(&p->cond, &p->mtx);
        // Log every intermediate state (READY, WAITING, SUSPENDED) as it arrives.
        if (strcmp(p->state, "RUNNING")    != 0 &&
            strcmp(p->state, "TERMINATED") != 0)
            printf("Process PID=%-4d  state=%-10s (waiting for CPU)\n",
                   p->pid, p->state);
    }
    pthread_mutex_unlock(&p->mtx);

    if (strcmp(p->state, "TERMINATED") != 0) {
        /* Simulate CPU execution for burst_time units (1 unit = 100 ms).
           Mid-burst, the process may block on I/O (WAITING) or get
           preempted (SUSPENDED) -- both come from RUNNING, never from READY. */
        printf("Process PID=%-4d  executing   (burst=%d)\n", p->pid, p->burst_time);
        usleep((useconds_t)p->burst_time * 100000UL / 2);  // first half of burst

        // Randomly decide whether to interrupt the process mid-burst.
        // 30% chance of an interrupt, with WAITING more likely than SUSPENDED.
        int roll = rand() % 10;
        if (roll < 3) {
            // I/O request mid-burst: RUNNING -> WAITING
            const char *interrupt = (roll < 2) ? "WAITING" : "SUSPENDED";
            printf("Process PID=%-4d  interrupt (RUNNING -> %s)\n", p->pid, interrupt);

            pthread_mutex_lock(&write_lock);
            pthread_mutex_lock(&p->mtx);
            snprintf(p->state, sizeof(p->state), "%s", interrupt);
            pthread_mutex_unlock(&p->mtx);
            pthread_mutex_unlock(&write_lock);

            // Block until the scheduler moves us back to RUNNING.
            pthread_mutex_lock(&p->mtx);
            while (strcmp(p->state, "RUNNING")    != 0 &&
                   strcmp(p->state, "TERMINATED") != 0) {
                pthread_cond_wait(&p->cond, &p->mtx);
                if (strcmp(p->state, "RUNNING")    != 0 &&
                    strcmp(p->state, "TERMINATED") != 0)
                    printf("Process PID=%-4d  state=%-10s (waiting for CPU)\n",
                           p->pid, p->state);
            }
            pthread_mutex_unlock(&p->mtx);
            if (strcmp(p->state, "TERMINATED") == 0) goto done;

            printf("Process PID=%-4d resumed\n", p->pid);
        }

        usleep((useconds_t)p->burst_time * 100000UL / 2);  // second half of burst
        printf("Process PID=%-4d  burst done\n", p->pid);

        done:
        pthread_mutex_lock(&write_lock);
        pthread_mutex_lock(&p->mtx);
        snprintf(p->state, sizeof(p->state), "TERMINATED");
        pthread_mutex_unlock(&p->mtx);
        pthread_mutex_unlock(&write_lock);
    }

    printf("Process PID=%-4d terminated\n", p->pid);
    return NULL;
}

// Reader threads can read the process table concurrently, but they must acquire the
// write_lock to ensure they see a consistent snapshot of the table (i.e., not while the scheduler is modifying it).
void *reader(void *arg) {
    int id = *(int *)arg;
    printf("Reader: %d started\n", id);

    while (!simulation_done) {
        sleep(1);
        printf("Reader: %d waiting (want read lock)\n", id);
        reader_enter();

        printf("Reader: %d acquired [active readers: %d]\n", id, reader_count);
        for (int i = 0; i < table_size; i++) {
            printf("Reader: %d PID=%-4d burst=%-3d priority=%-2d state=%s\n",
                   id, table[i].pid, table[i].burst_time,
                   table[i].priority, table[i].state);
        }
        printf("Reader: %d released\n", id);
        reader_exit();
    }

    printf("Reader: %d finished\n", id);
    return NULL;
}


// Scheduler thread (writer)
// Drives state transitions. When promoting a process to RUNNING it
// signals that process's condition variable so its thread wakes up.
void *scheduler(void *arg) {
    int id = *(int *)arg;
    printf("Scheduler: %d started\n", id);

    while (!simulation_done) {
        sleep(1);
        printf("Scheduler: %d waiting\n", id);
        pthread_mutex_lock(&write_lock);
        printf("Scheduler: %d acquired [EXCLUSIVE - readers blocked]\n", id);
        
        /* Helper transition: update one process state and wake its thread. */
        #define TRANSITION(i, to_state) do {                              \
            printf("Scheduler %d  PID=%-4d  %s -> %s\n",                 \
                   id, table[i].pid, table[i].state, (to_state));         \
            pthread_mutex_lock(&table[i].mtx);                            \
            snprintf(table[i].state, sizeof(table[i].state), "%s",        \
                     (to_state));                                          \
            pthread_cond_signal(&table[i].cond);                          \
            pthread_mutex_unlock(&table[i].mtx);                          \
        } while (0)

        /*
        Step 1 — Unblock ALL WAITING/SUSPENDED processes.
        I/O completion is driven by hardware interrupts in a real OS and
        is independent of CPU scheduling.  Doing it separately (and for
        every blocked process, not just one) fixes the starvation bug
        where a WAITING process could never be selected while READY ones
        existed.
         */
        for (int i = 0; i < table_size; i++) {
            if (strcmp(table[i].state, "WAITING") == 0 ||
                strcmp(table[i].state, "SUSPENDED") == 0)
                TRANSITION(i, "READY");
        }

        /*
        Step 2 — Admit every NEW process whose arrival_time has been reached.
        elapsed is compared against each process's arrival_time so processes
        enter the READY queue at the right moment.
         */
        int elapsed = (int)(time(NULL) - start_time);
        for (int i = 0; i < table_size; i++) {
            if (strcmp(table[i].state, "NEW") == 0 &&
                table[i].arrival_time <= elapsed)
                TRANSITION(i, "READY");
        }

        /*
        Step 3 — Schedule the highest-priority READY process.
        Only one process runs per tick (single-CPU model).
         */
        int idx = -1;
        for (int i = 0; i < table_size; i++) {
            if (strcmp(table[i].state, "READY") == 0)
                if (idx == -1 || table[i].priority < table[idx].priority)
                    idx = i;
        }
        if (idx != -1)
            TRANSITION(idx, "RUNNING");

        // Check if every process has finished.
        int all_done = 1;
        for (int i = 0; i < table_size; i++) {
            if (strcmp(table[i].state, "TERMINATED") != 0) { all_done = 0; break; }
        }
        if (all_done) simulation_done = 1;

        printf("Scheduler: %d released\n", id);
        pthread_mutex_unlock(&write_lock);
    }

    printf("Scheduler: %d finished\n", id);
    return NULL;
}


int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Usage: %s processes.txt\n", argv[0]);
        return 1;
    }
    srand(42);
    load_processes(argv[1]);
    start_time = time(NULL);

    printf("Readers-Writers Simulation (processes as threads)\n");
    printf("Loaded %d processes from '%s'\n", table_size, argv[1]);
    printf("Readers: %d  Schedulers: %d\n\n", NUM_READERS, NUM_SCHEDULERS);

    // Create one thread per process (they start in NEW and wait on cond).
    for (int i = 0; i < table_size; i++)
        pthread_create(&table[i].thread, NULL, process_thread, &table[i]);

    pthread_t r_threads[NUM_READERS];
    pthread_t s_threads[NUM_SCHEDULERS];
    int r_ids[NUM_READERS];
    int s_ids[NUM_SCHEDULERS];

    for (int i = 0; i < NUM_READERS; i++) {
        r_ids[i] = i + 1;
        pthread_create(&r_threads[i], NULL, reader, &r_ids[i]);
    }
    for (int i = 0; i < NUM_SCHEDULERS; i++) {
        s_ids[i] = i + 1;
        pthread_create(&s_threads[i], NULL, scheduler, &s_ids[i]);
    }

    for (int i = 0; i < NUM_SCHEDULERS; i++) pthread_join(s_threads[i], NULL);
    for (int i = 0; i < NUM_READERS; i++) pthread_join(r_threads[i], NULL);
    for (int i = 0; i < table_size; i++) pthread_join(table[i].thread, NULL);

    printf("\nFinal Process Table\n");
    printf("%-6s %-10s %-8s %-10s %-12s\n",
           "PID", "Arrival", "Burst", "Priority", "State");
    for (int i = 0; i < table_size; i++)
        printf("%-6d %-10d %-8d %-10d %-12s\n",
               table[i].pid, table[i].arrival_time,
               table[i].burst_time, table[i].priority, table[i].state);

    for (int i = 0; i < table_size; i++) {
        pthread_mutex_destroy(&table[i].mtx);
        pthread_cond_destroy(&table[i].cond);
    }

    printf("\nDone.\n");
    return 0;
}
