package messageQueue;

import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;

class ReliableMessageQueue {
    private final BlockingQueue<Message> mainQueue = new LinkedBlockingQueue<>();
    private final BlockingQueue<Message> deadLetterQueue = new LinkedBlockingQueue<>();
    private final Map<String, Integer> retryCount = new ConcurrentHashMap<>();
    private final ScheduledExecutorService reaper = Executors.newScheduledThreadPool(1);

    public ReliableMessageQueue() {
        // Reaper thread: periodically checks for unacked messages
        reaper.scheduleAtFixedRate(this::requeueUnacked, 1, 1, TimeUnit.SECONDS);
    }

    // Track unacked messages
    private final ConcurrentMap<String, Message> inFlight = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Long> deliveryTime = new ConcurrentHashMap<>();
    private static final long ACK_TIMEOUT_MS = 3000;
    private static final int MAX_RETRIES = 3;

    public void publish(Message msg) {
        mainQueue.offer(msg);
    }

    public Message consume() throws InterruptedException {
        Message msg = mainQueue.take();
        inFlight.put(msg.id, msg);
        deliveryTime.put(msg.id, System.currentTimeMillis());
        return msg;
    }

    public void ack(String msgId) {
        inFlight.remove(msgId);
        deliveryTime.remove(msgId);
        retryCount.remove(msgId);
    }

    private void requeueUnacked() {
        long now = System.currentTimeMillis();
        for (String id : new ArrayList<>(inFlight.keySet())) {
            long deliveredAt = deliveryTime.get(id);
            if (now - deliveredAt > ACK_TIMEOUT_MS) {
                Message msg = inFlight.remove(id);
                deliveryTime.remove(id);
                int count = retryCount.getOrDefault(id, 0) + 1;
                retryCount.put(id, count);

                if (count > MAX_RETRIES) {
                    System.out.println("Moving to DLQ: " + msg.payload);
                    deadLetterQueue.offer(msg);
                } else {
                    System.out.println("Retrying: " + msg.payload);
                    mainQueue.offer(msg);
                }
            }
        }
    }

    public Message pollDLQ() {
        return deadLetterQueue.poll();
    }


    class Message {
        final String id;
        final String payload;

        Message(String payload) {
            this.id = UUID.randomUUID().toString();
            this.payload = payload;
        }
    }
}

