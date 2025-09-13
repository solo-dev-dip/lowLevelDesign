package jobScheduler;

import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class JobScheduler {

    private final DelayQueue<ScheduledJob> queue = new DelayQueue<ScheduledJob>();
    private final ExecutorService workers;
    private final AtomicBoolean running = new AtomicBoolean(false);
    // Index to support cancellation/inspection
    private final ConcurrentHashMap<UUID, ScheduledJob> allJobs = new ConcurrentHashMap<>();
    // (Optional) track running tasks if you want to attempt interruption
    private final ConcurrentHashMap<UUID, Future<?>> runningJobs = new ConcurrentHashMap<>();

    public JobScheduler(int workerThread) {
        this.workers = Executors.newFixedThreadPool(workerThread);
    }


    public void start() {
        if (!running.compareAndSet(false, true)) return;
        Thread schedularThread = new Thread(() -> {
            while (running.get()) {
                try {
                    ScheduledJob sj = queue.take();
                    if (sj.cancelled.get()){
                        allJobs.remove(sj.id);
                        continue;
                    }
                    // submit to workers
                    Future<?> f = workers.submit(() -> {
                        if (sj.cancelled.get()) return; // last-moment check
                        try {
                            sj.job.execute();
                        } catch (Throwable t) {
                            // In interviews: log/metric; maybe retry with backoff as a follow-up
                            // System.err.println("Job " + sj.id + " failed: " + t);
                        }
                    });
                    runningJobs.put(sj.id, f);

                    // reschedule recurring jobs
                    if (sj.isRecurring() && !sj.cancelled.get()) {
                        ScheduledJob next = sj.nextJob();
                        allJobs.put(next.id, next);
                        queue.put(next);
                    } else {
                        allJobs.remove(sj.id);
                    }
                    runningJobs.remove(sj.id);

                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt(); // graceful shutdown
                }
            }
        },"scheduler-thread");
        schedularThread.setDaemon(true);
        schedularThread.start();
    }



    public void stop() {
        running.set(false);
        workers.shutdownNow();
    }

    // ------ API: schedule one-time after delay ------
    public UUID scheduleOnce(Job job, long delayMillis, Priority p) {
        long when = System.currentTimeMillis() + Math.max(0, delayMillis);
        return putJob(new ScheduledJob(job, when, 0, p));
    }

    // ------ API: schedule at absolute time ------
    public UUID scheduleAt(Job job, long epochMillis, Priority p) {
        return putJob(new ScheduledJob(job, epochMillis, 0, p));
    }

    // ------ API: schedule recurring ------
    public UUID scheduleRecurring(Job job, long firstDelayMillis, long intervalMillis, Priority p) {
        long when = System.currentTimeMillis() + Math.max(0, firstDelayMillis);
        return putJob(new ScheduledJob(job, when, intervalMillis, p));
    }

    private UUID putJob(ScheduledJob sj) {
        allJobs.put(sj.id, sj);
        queue.put(sj); // automatically wakes the scheduler if this is earlier than head
        return sj.id;
    }

    // ------ API: cancel ------
    public boolean cancel(UUID jobId) {
        ScheduledJob sj = allJobs.get(jobId);
        if (sj == null) return false; // not found or already executed
        sj.cancelled.set(true);
        // best-effort removal if it's still in the queue
        boolean removed = queue.remove(sj);
        // If already running, try to interrupt (optional)
        Future<?> f = runningJobs.get(jobId);
        if (f != null) f.cancel(true); // cooperative if the job checks interrupts
        allJobs.remove(jobId);
        runningJobs.remove(jobId);
        return removed || f != null; // true if we prevented execution or interrupted
    }
}
