package org.livecoding;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;

public class Main {
    public static void main(String[] args) {

        var ps = new PubSub();

        var subscriber1 = new Subscriber(1);
        var subscriber2 = new Subscriber(2);

        ps.subscribe(subscriber1);
        ps.subscribe(subscriber2);

        ps.start();

        ps.publishMessage(new Message("msg 1"));
        ps.publishMessage(new Message("msg 2"));
        ps.publishMessage(new Message("msg 3"));

    }
}

class Message {
    String data;

    Message(String data) {
        this.data = data;
    }
}

class PubSub {

    private final List<Subscriber> subscribers = new ArrayList<>();
    private final Queue<Message> queue = new ConcurrentLinkedQueue<>();

    void subscribe(Subscriber sub) {
        subscribers.add(sub);
    }

    void publishMessage(Message msg) {
        queue.add(msg);
    }

    void start() {
        var pool = Executors.newFixedThreadPool(4);
        Thread.ofPlatform().start(() -> {
            while (true) {
                var msg = queue.poll();
                if (msg != null) {
                    subscribers.forEach((s) -> pool.submit(() -> s.processMessage(msg)));
                }
            }
        });
    }
}
class Subscriber {
    private final int id;

    Subscriber(int id) {
        this.id = id;
    }

    int getId() {
        return id;
    }

    void processMessage(Message msg) {
        if (id == 1) {
            try {
                Thread.sleep(10000);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        try {
            Thread.sleep(1000);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        System.out.printf("Subscriber %d processed message '%s'%n", id, msg.data);
    }
}
