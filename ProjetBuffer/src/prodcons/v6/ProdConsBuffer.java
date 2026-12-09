package prodcons.v6;

import java.util.concurrent.Semaphore;

import prodcons.IProdConsBuffer;
import prodcons.Message;

public class ProdConsBuffer implements IProdConsBuffer {

    private final int size;
    private final Message[] buffer;
    private int in = 0;      // indice d'écriture
    private int out = 0;     // indice de lecture
    private int nmsg = 0;    // nombre de messages actuellement dans le buffer
    private int totmsg = 0;  // nombre total de messages déposés
    private int totcons = 0;  // nombre total de messages consommés

    private final Semaphore notFull;   // places libres (init = size)
    private final Semaphore notEmpty;  // messages disponibles (init = 0)
    private final Semaphore mutex;     // exclusion mutuelle (binaire)
    private final Semaphore prodMutex; // pour bloquer les producteurs
    private final Semaphore consMutex; // pour bloquer les consommateurs

    public ProdConsBuffer() {
        this(2000);
    }

    public ProdConsBuffer(int size) {
        this.size = size;
        this.buffer = new Message[size];
        this.notFull = new Semaphore(size);
        this.notEmpty = new Semaphore(0);
        this.mutex = new Semaphore(1);
        this.prodMutex = new Semaphore(1);
        this.consMutex = new Semaphore(0);
    }

    @Override
    public void put(Message m) throws InterruptedException {
throw new UnsupportedOperationException("put(m, n) non implémenté dans cette version");    }

    /** put(m, n) n'est pas demandé dans cette version. */
    @Override
    public void put(Message m, int n) throws InterruptedException {
        if (n <= 0) throw new IllegalArgumentException("n doit être > 0");
        notFull.acquire();          // attend une place libre
        mutex.acquire();
        Semaphore consMutex = new Semaphore(0);
        Semaphore prodMutex = new Semaphore(n); // pour bloquer les consommateurs jusqu'à ce que tous les n exemplaires soient consommés
        for (int i = 0; i < n; i++) {
            buffer[in] = m;
            in = (in + 1) % size;
            nmsg++;
            totmsg++;
            prodMutex.acquire(); // bloque le producteur jusqu'à ce que le consommateur consomme cet exemplaire
        }
        mutex.release();
        consMutex.release(n); // libère les consommateurs pour consommer les n exemplaires
        notEmpty.release();        
    }

    @Override
    public Message get() throws InterruptedException {
        notEmpty.acquire();         // attend un message
        Message m;
        mutex.acquire();
        try {
            m = buffer[out];
            buffer[out] = null;
            out = (out + 1) % size;
            nmsg--;
            totcons++;
        } finally {
            mutex.release();
        }
        prodMutex.release(); // libère le producteur pour le prochain exemplaire
        notFull.release();   // une place de plus libre
        consMutex.acquire(); // bloque le consommateur jusqu'à ce que le producteur ait consommé cet exemplaire
        return m;
    }

    @Override
    public int nmsg() {
        try {
            mutex.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return nmsg;
        }
        try {
            return nmsg;
        } finally {
            mutex.release();
        }
    }

    @Override
    public int totmsg() {
        try {
            mutex.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return totmsg;
        }
        try {
            return totmsg;
        } finally {
            mutex.release();
        }
    }

    public int totcons() {
        try {
            mutex.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return totcons;
        }
        try {
            return totcons;
        } finally {
            mutex.release();
        }
    }

    @Override
    public Message[] get(int k) throws InterruptedException {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'get'");
    }
}