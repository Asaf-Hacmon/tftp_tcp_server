package bgu.spl.net.srv;

import java.util.concurrent.ConcurrentHashMap;

public class ConnectionsImpl<T> implements Connections<T> {
    private final ConcurrentHashMap<Integer, ConnectionHandler<T>> connectionsMap;

    public ConnectionsImpl() {
        this.connectionsMap = new ConcurrentHashMap<>();
    }

    @Override
    public synchronized boolean connect(int connectionId, ConnectionHandler<T> handler) {
        return connectionsMap.put(connectionId, handler) == null;
    }

    @Override
    public synchronized boolean send(int connectionId, T msg) {
        ConnectionHandler<T> handler = connectionsMap.get(connectionId);
        if (handler != null) {
            handler.send(msg);
            return true;
        }
        return false; // Connection ID not found
    }

    @Override
    public synchronized void disconnect(int connectionId) {
        connectionsMap.remove(connectionId);
    }

}
