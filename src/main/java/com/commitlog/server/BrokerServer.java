package com.commitlog.server;

import com.commitlog.wire.FrameCodec;
import com.commitlog.wire.ProtocolCodec;
import com.commitlog.wire.ProtocolException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Binary TCP listener for one broker.
 *
 * <p>One accepting platform thread hands every accepted socket to a Java 21 virtual thread, so slow
 * or idle clients do not pin a request thread. Each connection gets its own
 * {@link ConnectionHandler}, frame codec, and response writer; no storage or metadata lock is held
 * by the accept loop.</p>
 *
 * <p>Lifecycle is deterministic: {@link #close()} stops acceptance, closes tracked sockets, and
 * shuts the virtual-thread executor down. The instance is single-use; restart by constructing a new
 * listener.</p>
 */
public final class BrokerServer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(BrokerServer.class);

    private final int requestedPort;
    private final ConnectionHandler.RequestHandler requestHandler;
    private final FrameCodec frameCodec = new FrameCodec();
    private final ProtocolCodec protocolCodec = new ProtocolCodec();
    private final ExecutorService connectionExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final Set<Socket> activeSockets = ConcurrentHashMap.newKeySet();

    private volatile boolean running;
    private volatile int boundPort = -1;
    private ServerSocket serverSocket;
    private Thread acceptThread;

    public BrokerServer(int port, ConnectionHandler.RequestHandler requestHandler) {
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException("port must be in [0, 65535]");
        }
        this.requestedPort = port;
        this.requestHandler = Objects.requireNonNull(requestHandler, "requestHandler");
    }

    /**
     * Bind and start accepting.
     *
     * @return the actual bound port (useful when {@code port == 0})
     */
    public synchronized int start() throws IOException {
        if (running) {
            return boundPort;
        }
        ServerSocket socket = new ServerSocket();
        socket.setReuseAddress(true);
        socket.bind(new InetSocketAddress(requestedPort));
        this.serverSocket = socket;
        this.boundPort = socket.getLocalPort();
        this.running = true;
        this.acceptThread = Thread.ofPlatform()
                .daemon(true)
                .name("commitlog-tcp-accept-" + boundPort)
                .start(this::acceptLoop);
        LOG.info("TCP data plane listening on port {}", boundPort);
        return boundPort;
    }

    public int port() {
        return boundPort;
    }

    public boolean isRunning() {
        return running;
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                socket.setTcpNoDelay(true);
                activeSockets.add(socket);
                connectionExecutor.submit(() -> serve(socket));
            } catch (IOException e) {
                if (running) {
                    LOG.warn("TCP accept failed on port {}", boundPort, e);
                }
            }
        }
    }

    private void serve(Socket socket) {
        try (socket;
                InputStream input = socket.getInputStream();
                OutputStream output = socket.getOutputStream()) {
            new ConnectionHandler(frameCodec, protocolCodec, requestHandler, input, output).run();
        } catch (ProtocolException e) {
            LOG.warn("Closing connection after protocol error: {}", e.getMessage());
        } catch (IOException e) {
            // Normal disconnect is indistinguishable from a reset at this layer.
            LOG.debug("Connection closed: {}", e.getMessage());
        } finally {
            activeSockets.remove(socket);
        }
    }

    @Override
    public synchronized void close() {
        if (!running && serverSocket == null) {
            return;
        }
        running = false;
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (IOException e) {
                LOG.debug("Error closing TCP listener", e);
            }
            serverSocket = null;
        }
        for (Socket socket : activeSockets) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // Best-effort shutdown; the executor is stopped next.
            }
        }
        activeSockets.clear();
        connectionExecutor.shutdownNow();
        try {
            connectionExecutor.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (acceptThread != null) {
            try {
                acceptThread.join(1_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            acceptThread = null;
        }
        LOG.info("TCP data plane stopped on port {}", boundPort);
    }
}
