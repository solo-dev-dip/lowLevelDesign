package jobScheduler;

public enum Priority {
    HIGH(3), MEDIUM(2), LOW(1);
    final int weight;

    Priority(int w) {
        this.weight = w;
    }
}
