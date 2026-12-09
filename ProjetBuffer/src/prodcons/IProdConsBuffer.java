package prodcons;

public interface IProdConsBuffer {
/**
* Put the message m in the buffer
**/
public void put(Message m) throws InterruptedException;
/**
* Put n copies of the message m in the buffer. The producer is
* blocked until all n copies have been consumed.
**/
public default void put(Message m, int n) throws InterruptedException {
    throw new UnsupportedOperationException("put(m, n) non implémenté dans cette version");
}
/**
* Retrieve a message from the buffer,
* following a FIFO order (if M1 was put before M2, M1
* is retrieved before M2)
**/
public Message get() throws InterruptedException;
/**
* Retrieve n consecutive messages from the prodcons buffer
**/
public default Message[] get(int k) throws InterruptedException {
    throw new UnsupportedOperationException("get(k) non implémenté dans cette version");
}
/**
* Returns the number of messages currently available in
* the buffer
**/
public int nmsg();
/**
* Returns the total number of messages that have
* been put in the buffer since its creation
**/
public int totmsg();
}