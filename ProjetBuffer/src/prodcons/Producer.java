package prodcons;

import java.util.Random;

public class Producer extends Thread{

	 private IProdConsBuffer buffer;
	 private int prodTime;
	 private int nMessages;
	 private Random rand = new Random();
	 private int id;
	 private int seq;
	 private final int maxN;     // 1 = put(m) simple, > 1 = put(m, n) avec n aléatoire dans [1, maxN]
	 private int nExemplaires;   // nombre total d'exemplaires déposés

	    public Producer(IProdConsBuffer buffer, int prodTime, int minProd, int maxProd, int id) {
	        this(buffer, prodTime, minProd, maxProd, id, 1);
	    }

	    public Producer(IProdConsBuffer buffer, int prodTime, int minProd, int maxProd, int id, int maxN) {
	        this.buffer = buffer;
	        this.prodTime = prodTime;
	        this.nMessages = minProd + rand.nextInt(maxProd - minProd + 1);
	        this.id = id;
	        this.maxN = maxN;
	    }

	    public int getNMessages() { return nMessages; }

	    /** Nombre total d'exemplaires déposés (= getNMessages() si maxN = 1). */
	    public int getNExemplaires() { return nExemplaires; }

	    public void produce ()  throws InterruptedException {
	    Thread.sleep(prodTime / 2 + rand.nextInt(prodTime + 1));
	    Message m = new Message(id, seq++);
	    if (maxN <= 1) {
	        buffer.put(m);
	        nExemplaires++;
	        System.out.println("[P" + id + "] a déposé " + m);
	    } else {
	        int n = 1 + rand.nextInt(maxN);
	        System.out.println("[P" + id + "] dépose " + n + " exemplaire(s) de " + m);
	        buffer.put(m, n); // bloque jusqu'à la consommation des n exemplaires
	        nExemplaires += n;
	        System.out.println("[P" + id + "] " + n + " exemplaire(s) de " + m + " consommés");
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
