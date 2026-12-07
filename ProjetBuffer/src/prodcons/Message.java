package prodcons;

/**
 * Message
 */
public class Message {
	private final long producerId;
    private final int nbseq;

    public Message(long producerId, int nbseq) {
        this.producerId = producerId;
        this.nbseq = nbseq;
    }

    public long getProducerId() { 
    	return producerId; 
    	}
    
    public int getNbSeq()         { 
    	return nbseq; 
    	}
    
    @Override
    public String toString() {
        return "Msg[prod=" + producerId + ", n°" + nbseq + "]";
    }

}
