package jobScheduler;

import java.util.UUID;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ScheduledJob implements Delayed {
    final UUID id;
    final Priority priority;
    final AtomicBoolean cancelled = new AtomicBoolean(false);
    Job job;
    long executeAtMillis;
    long intervalMillis; // 0 for one-time, >0 for recurring

    public ScheduledJob(Job job, long executeAt, long interval, Priority priority) {
        this.id = UUID.randomUUID();
        this.job = job;
        this.executeAtMillis = executeAt;
        this.intervalMillis = interval;
        this.priority = priority;
    }

    @Override
    public long getDelay(TimeUnit unit) {
        return executeAtMillis - System.currentTimeMillis();
    }

    @Override
    public int compareTo(Delayed other) {
        ScheduledJob o = (ScheduledJob) other;
        int byTime = Long.compare(this.executeAtMillis, o.executeAtMillis);
        if (byTime != 0) {
            return byTime;
        }
        return Integer.compare(this.priority.weight, o.priority.weight);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (!(obj instanceof ScheduledJob)) return false;
        return id.equals(((ScheduledJob) obj).id);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }

    public void run() {
        job.execute();
    }

    public boolean isRecurring() {
        return intervalMillis > 0;
    }

    public ScheduledJob nextJob() {
        return new ScheduledJob(job, executeAtMillis + intervalMillis, intervalMillis, priority);
    }
}
