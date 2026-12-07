package prodcons;

import java.util.Random;

public class Consumer extends Thread {
    private final IProdConsBuffer buffer;
    private final int consTime;
    private final Random rand = new Random();
    private int id;

    public Consumer(IProdConsBuffer buffer, int consTime, int id) {
        this.buffer = buffer;
        this.consTime = consTime;
        this.id = id;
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
                Message m = buffer.get(); // bloque si le buffer est vide
                consume(m);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // arrêt propre sur interruption
        }
    }
}