package prodcons;

import java.util.Random;

public class Consumer extends Thread {
    private final IProdConsBuffer buffer;
    private final int consTime;
    private final Random rand = new Random();
    private int id;
    private final int maxK; // 1 = get() simple, > 1 = get(k) avec k aléatoire dans [1, maxK]

    public Consumer(IProdConsBuffer buffer, int consTime, int id) {
        this(buffer, consTime, id, 1);
    }

    public Consumer(IProdConsBuffer buffer, int consTime, int id, int maxK) {
        this.buffer = buffer;
        this.consTime = consTime;
        this.id = id;
        this.maxK = maxK;
    }

    /** Simule le traitement d'un message (durée moyenne consTime). */
    private void consume(Message m) throws InterruptedException {
        Thread.sleep(consTime / 2 + rand.nextInt(consTime + 1));
        System.out.println("[C" + id + "] a traité " + m);
    }

    @Override
    public void run() {
        try {
            while (true) {
                if (maxK <= 1) {
                    Message m = buffer.get(); // bloque si le buffer est vide
                    consume(m);
                } else {
                    int k = 1 + rand.nextInt(maxK);
                    Message[] ms = buffer.get(k); // bloque jusqu'à avoir k messages
                    System.out.println("[C" + id + "] get(" + k + ") -> " + java.util.Arrays.toString(ms));
                    for (Message m : ms) consume(m);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // arrêt propre sur interruption
        }
    }
}