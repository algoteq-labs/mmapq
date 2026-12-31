/*
 * runtime_rounds.h — wait until the runtime thread has served every request.
 *
 * A test that looks at what the runtime thread did, or did not do, has to know
 * that it is done. A fixed pause does not say so: on a busy machine the thread
 * can be off the processor for longer. This counts the rounds of the thread
 * and waits for a whole one that began after the call.
 */
#ifndef MMAPQ_TEST_RUNTIME_ROUNDS_H
#define MMAPQ_TEST_RUNTIME_ROUNDS_H

#include "unity.h"
#include "runtime.h"
#include <stdatomic.h>
#include <unistd.h>

static atomic_int rounds;
static int  round_execute(MmapqExecutable *self) { (void)self; atomic_fetch_add(&rounds, 1); return 0; }
static void round_close(MmapqExecutable *self)   { (void)self; }
static MmapqExecutable round_counter = { round_execute, round_close, NULL };

/* Call count_rounds() once and stop_counting() before the test lets go of the
 * runtime: mmapq_runtime_region_mapper() gives every test the same one, and a
 * counter left behind would count each round twice from the next test on. */
__attribute__((unused)) static void count_rounds(MmapqRuntime *rt)
{
    TEST_ASSERT_EQUAL_INT(1, mmapq_runtime_register(rt, &round_counter));
}

__attribute__((unused)) static void stop_counting(MmapqRuntime *rt)
{
    mmapq_runtime_unregister_and_wait(rt, &round_counter);
}

/* The counter runs once a round. When it has run twice since the call, the
 * thread has gone through its whole list in between. This does not cover a
 * queue or participant created just before the call: the thread may still be
 * going through the list from before it. */
__attribute__((unused)) static void served(void)
{
    int from = atomic_load(&rounds);
    for (int i = 0; i < 50000 && atomic_load(&rounds) - from < 2; i++) usleep(100);
    TEST_ASSERT_GREATER_OR_EQUAL_INT_MESSAGE(2, atomic_load(&rounds) - from, "the runtime thread does not run");
}

#endif
