package prodcons;

import java.util.Random;

public class Producer extends Thread{

	 private IProdConsBuffer buffer;
	 private int prodTime;
	 private int nMessages;
	 private int maxN;           // 0 : put(m) simple ; sinon put(m, n) avec n dans [1, maxN]
	 private Random rand = new Random();
	 private int id;
	 private int seq;

	    public Producer(IProdConsBuffer buffer, int prodTime, int minProd, int maxProd, int id) {
	        this(buffer, prodTime, minProd, maxProd, id, 0);
	    }

	    public Producer(IProdConsBuffer buffer, int prodTime, int minProd, int maxProd, int id, int maxN) {
	        this.buffer = buffer;
	        this.prodTime = prodTime;
	        this.nMessages = minProd + rand.nextInt(maxProd - minProd + 1);
	        this.id = id;
	        this.maxN = maxN;
	    }

	    public int getNMessages() { return nMessages; }

	    public void produce ()  throws InterruptedException {
	    Thread.sleep(prodTime / 2 + rand.nextInt(prodTime + 1));
	    Message m = new Message(id, seq++);
	    if (maxN == 0) {
	        buffer.put(m);
	        System.out.println("[P" + id + "] a déposé " + m);
	    } else {
	        int n = 1 + rand.nextInt(maxN);
	        buffer.put(m, n); // bloque jusqu'à la consommation des n exemplaires
	        System.out.println("[P" + id + "] a déposé " + n + " x " + m + " (tous consommés)");
	    }
	}

	@Override
	public void run() {
	    try {
	        for (int i = 0; i < nMessages; i++) {
	            produce();
	        }
	    } catch (InterruptedException e) {
	        Thread.currentThread().interrupt();
	    }
	}


}
