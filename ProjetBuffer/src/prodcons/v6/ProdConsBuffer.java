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
    private final Semaphore consMutex; // un seul consommateur à la fois dans get(k)
    private final Semaphore prodMutex; // un seul put(m, n) à la fois, gardé jusqu'à la fin de la consommation
    private final Semaphore finProd;   // libéré quand les n exemplaires sont consommés (init = 0)
    private final Semaphore finCons;   // débloque les consommateurs d'exemplaires (init = 0)

    /*
     * Message multi-exemplaires en cours (protégé par mutex). Un seul à la fois
     * grâce à prodMutex, donc pas besoin de structure par message.
     * Le consommateur du dernier exemplaire libère finProd et finCons
     * (nbExemplaires - 1 fois, il ne se bloque pas lui-même).
     */
    private Message courant = null;    // message dont des exemplaires sont en cours
    private int restants = 0;          // exemplaires de courant pas encore consommés
    private int nbExemplaires = 0;     // n du put(m, n) en cours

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
        this.prodMutex = new Semaphore(1, true); // équitable : FIFO entre producteurs
        this.finProd = new Semaphore(0);
        this.finCons = new Semaphore(0);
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

    /**
     * Dépose n exemplaires de m, de façon consécutive (prodMutex empêche les
     * autres put(m, n) de s'intercaler), puis bloque le producteur jusqu'à ce
     * que les n exemplaires aient été consommés. prodMutex est gardé pendant
     * l'attente : les autres put(m, n) attendent, les put(m) simples non.
     *
     * Attention : chaque consommateur reste bloqué après avoir pris un
     * exemplaire, il faut donc au moins n consommateurs sinon interblocage.
     */
    @Override
    public void put(Message m, int n) throws InterruptedException {
        if (n <= 0) throw new IllegalArgumentException("n doit être > 0");
        prodMutex.acquire();        // un seul put(m, n) en cours à la fois
        try {
            courant = m;        
            restants = n;       
            nbExemplaires = n;
         
            for (int i = 0; i < n; i++) {
                put(m);
            }

            finProd.acquire();      // attend la consommation des n exemplaires
        } finally {
            mutex.acquireUninterruptibly();
            try {
                courant = null;
            } finally {
                mutex.release();
            }
            prodMutex.release();
        }
    }

    /**
     * Retire un message (FIFO). Ne prend pas consMutex :
     * les consommateurs doivent passer par get(k) (get(1) pour un seul message).
     * Si c'est un exemplaire d'un put(m, n), bloque jusqu'à ce que tous les
     * exemplaires soient consommés.
     */
    @Override
    public Message get() throws InterruptedException {
        boolean attendre = false;
        notEmpty.acquire();         // attend un message
        Message m;
        mutex.acquire();
        try {
            m = buffer[out];
            buffer[out] = null;
            out = (out + 1) % size;
            nmsg--;
            totcons++;
            if (m == courant) {     // exemplaire d'un put(m, n)
                restants--;
                if (restants == 0) {
                    finProd.release();                  // réveille le producteur
                    finCons.release(nbExemplaires - 1); // et les consommateurs en attente
                } else {
                    attendre = true;
                }
            }
        } finally {
            mutex.release();
        }
        notFull.release();          // une place de plus libre
        if (attendre) {
            finCons.acquire();      // attend la consommation des autres exemplaires
        }
        return m;
    }

    /**
     * Retire k messages consécutifs : consMutex empêche les autres get(k)
     * de s'intercaler. Fonctionne même si k > size : chaque retrait libère
     * une place, donc les producteurs continuent à déposer.
     * N'appelle pas get() : l'attente des exemplaires doit se faire après avoir
     * relâché consMutex, sinon les autres consommateurs ne pourraient pas
     * prendre les exemplaires restants.
     */
    @Override
    public Message[] get(int k) throws InterruptedException {
        if (k <= 0) throw new IllegalArgumentException("k doit être > 0");
        Message[] res = new Message[k];
        int attentes = 0;           // exemplaires pris dont il faut attendre la fin
        consMutex.acquire();        // réserve le côté consommation
        try {
            for (int i = 0; i < k; i++) {
                notEmpty.acquire(); // attend un message
                mutex.acquire();
                try {
                    res[i] = buffer[out];
                    buffer[out] = null;
                    out = (out + 1) % size;
                    nmsg--;
                    totcons++;
                    if (res[i] == courant) { // exemplaire d'un put(m, n)
                        restants--;
                        if (restants == 0) {
                            finProd.release();
                            finCons.release(nbExemplaires - 1);
                        } else {
                            attentes++;
                        }
                    }
                } finally {
                    mutex.release();
                }
                notFull.release();  // une place de plus libre
            }
        } finally {
            consMutex.release();
        }
        finCons.acquire(attentes);  // attend la fin des put(m, n) concernés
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