package prodcons.v5;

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
    private final Semaphore consMutex; // un seul consommateur à la fois dans get(k)

    public ProdConsBuffer() {
        this(2000);
    }

    public ProdConsBuffer(int size) {
        this.size = size;
        this.buffer = new Message[size];
        this.notFull = new Semaphore(size);
        this.notEmpty = new Semaphore(0);
        this.mutex = new Semaphore(1);
        this.consMutex = new Semaphore(1, true); // équitable : FIFO entre consommateurs
    }

    @Override
    public void put(Message m) throws InterruptedException {
        notFull.acquire();          // attend une place libre
        mutex.acquire();
        try {
            buffer[in] = m;
            in = (in + 1) % size;
            nmsg++;
            totmsg++;
        } finally {
            mutex.release();
        }
        notEmpty.release();         // un message de plus disponible
    }

    /** put(m, n) n'est pas demandé dans cette version. */
    @Override
    public void put(Message m, int n) throws InterruptedException {
        throw new UnsupportedOperationException("put(m, n) non implémenté dans cette version");
    }
    
    /**
     * Retire un message (FIFO). Ne prend pas consMutex :
     * les consommateurs doivent passer par get(k) (get(1) pour un seul message).
     */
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
        notFull.release();          // une place de plus libre
        return m;
    }

    /**
     * Retire k messages consécutifs : consMutex empêche les autres get(k)
     * de s'intercaler. Fonctionne même si k > size : chaque get() libère
     * une place, donc les producteurs continuent à déposer.
     */
    @Override
    public Message[] get(int k) throws InterruptedException {
        if (k <= 0) throw new IllegalArgumentException("k doit être > 0");
        Message[] res = new Message[k];
        consMutex.acquire();        // réserve le côté consommation
        try {
            for (int i = 0; i < k; i++) {
                res[i] = get();
            }
        } finally {
            consMutex.release();
        }
        return res;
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
}