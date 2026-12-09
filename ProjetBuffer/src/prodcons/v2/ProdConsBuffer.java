package prodcons.v2;

import prodcons.IProdConsBuffer;
import prodcons.Message;

public class ProdConsBuffer implements IProdConsBuffer {

    private int size;
    private Message[] buffer;
    private int nfull;
    private int in = 0;      // indice d'écriture
    private int out = 0;     // indice de lecture
    private int nmsg = 0;    // nombre de messages actuellement dans le buffer
    private int totmsg = 0;  // nombre total de messages produits
	private int nempty;
    private int totcons = 0; // nombre total de messages retirés

    public ProdConsBuffer() {
    	this.size = 2000;
    	this.nfull = size;
    	this.nempty = 0;
        this.buffer = new Message[size];
    }

    public ProdConsBuffer(int size) {
        this.size = size;
        this.nfull = size;
    	this.nempty = 0;
        this.buffer = new Message[size];
    }

    @Override
    public synchronized void put(Message m) throws InterruptedException {
        while (nmsg == nfull) {          
            wait();
        }
        buffer[in] = m;
        in = (in + 1) % size;
        nmsg++;
        totmsg++;
        notifyAll();
    }

    /** put(m, n) n'est pas demandé dans cette version. */
    @Override
    public void put(Message m, int n) throws InterruptedException {
        throw new UnsupportedOperationException("put(m, n) non implémenté dans cette version");
    }

    @Override
    public synchronized Message get() throws InterruptedException {
        while (nmsg == nempty) {             
            wait();
        }
        Message m = buffer[out];
        buffer[out] = null;
        out = (out + 1) % size;
        nmsg--;
        totcons++;
        notifyAll();
        return m;
    }

    @Override
    public synchronized int nmsg() {
        return nmsg;
    }

    @Override
    public synchronized int totmsg() {
        return totmsg;
    }

    public synchronized int totcons() {
        return totcons;
    }

    @Override
    public Message[] get(int k) throws InterruptedException {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'get'");
    }
}