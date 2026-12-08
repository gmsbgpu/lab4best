package ru.lab4;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;

public final class BrokerClient implements AutoCloseable {
    public enum Role { SENDER, RECEIVER }

    private static final int MAX_MESSAGE_SIZE = 1024 * 1024;
    private static final int MAX_HEADER_SIZE = 1024;
    private static final Pattern HEADER = Pattern.compile("message [0-9]+");

    private final Role role;
    private final Socket socket;
    private final OutputStream output;
    private final Thread reader;

    // The inbox is also the monitor that protects it and readError.
    private final ArrayDeque<String> inbox = new ArrayDeque<>();
    private IOException readError;

    public BrokerClient(String host, int port, Role role, String queue) throws IOException {
        this.role = Objects.requireNonNull(role);
        if (queue == null || !queue.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("Invalid queue name: " + queue);
        }
        var address = new InetSocketAddress(host, port);
        // A channel-backed socket also unblocks a writer if its task is interrupted.
        socket = SocketChannel.open().socket();
        try {
            socket.connect(address, 3000);
            output = new BufferedOutputStream(socket.getOutputStream());
            String command = role == Role.SENDER ? "send" : "receive";
            output.write((command + " " + queue + "\n").getBytes(US_ASCII));
            output.flush();
        } catch (IOException error) {
            closeAfterError(error);
            throw new IOException("Could not connect to " + address + ": " + error.getMessage(), error);
        }

        if (role == Role.RECEIVER) {
            reader = new Thread(this::readMessages, "broker-reader-" + socket.getLocalPort());
            reader.start();
        } else {
            reader = null;
        }
    }

    public synchronized void send(String message) throws IOException {
        requireRole(Role.SENDER);
        if (socket.isClosed()) {
            throw new IOException("Client is closed");
        }
        try {
            sendMessage(output, message);
        } catch (IOException error) {
            closeAfterError(error);
            throw error;
        }
    }

    private static void sendMessage(OutputStream out, String message) throws IOException {
        byte[] body = message.getBytes(UTF_8);
        if (body.length == 0 || body.length > MAX_MESSAGE_SIZE) {
            throw new IllegalArgumentException("Invalid message size: " + body.length);
        }
        out.write(("message " + body.length + "\n").getBytes(US_ASCII));
        out.write(body);
        out.flush();
    }

    public List<String> receive(int count, Duration timeout) throws InterruptedException, IOException {
        requireRole(Role.RECEIVER);
        if (count < 0 || timeout.isNegative()) {
            throw new IllegalArgumentException("Negative count or timeout");
        }
        Duration maxTimeout = Duration.ofNanos(Long.MAX_VALUE);
        long timeoutNanos = timeout.compareTo(maxTimeout) > 0 ? Long.MAX_VALUE : timeout.toNanos();
        long deadline = System.nanoTime() + timeoutNanos;
        synchronized (inbox) {
            while (inbox.size() < count && readError == null && !socket.isClosed()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                TimeUnit.NANOSECONDS.timedWait(inbox, remaining);
            }
            if (readError != null) {
                throw new IOException("Receive failed: " + readError.getMessage(), readError);
            }
            if (socket.isClosed()) {
                throw new IOException("Client is closed");
            }
            int available = Math.min(count, inbox.size());
            var result = new ArrayList<String>(available);
            for (int i = 0; i < available; i++) {
                result.add(inbox.removeFirst());
            }
            return result;
        }
    }

    private void readMessages() {
        try {
            InputStream input = new BufferedInputStream(socket.getInputStream());
            while (!socket.isClosed()) {
                String message = readFrame(input);
                synchronized (inbox) {
                    if (socket.isClosed()) {
                        return;
                    }
                    inbox.addLast(message);
                    inbox.notifyAll();
                }
            }
        } catch (IOException error) {
            synchronized (inbox) {
                if (!socket.isClosed()) {
                    readError = error;
                }
                inbox.notifyAll();
            }
            closeAfterError(error);
        }
    }

    private static String readFrame(InputStream input) throws IOException {
        var header = new StringBuilder();
        int next;
        while ((next = input.read()) != '\n') {
            if (next == -1) {
                throw new EOFException(header.length() == 0
                        ? "Broker closed the connection" : "Connection closed while reading a header");
            }
            if (header.length() == MAX_HEADER_SIZE || next > 127) {
                throw new IOException("Invalid frame header");
            }
            header.append((char) next);
        }
        if (!HEADER.matcher(header).matches()) {
            throw new IOException("Invalid frame header: " + header);
        }
        int length;
        try {
            length = Integer.parseInt(header.substring("message ".length()));
        } catch (NumberFormatException error) {
            throw new IOException("Message length is out of range", error);
        }
        if (length < 1 || length > MAX_MESSAGE_SIZE) {
            throw new IOException("Invalid message size: " + length);
        }

        byte[] body = input.readNBytes(length);
        if (body.length != length) {
            throw new EOFException("Connection closed inside the message body");
        }
        return UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString();
    }

    private void requireRole(Role expected) {
        if (role != expected) {
            throw new IllegalStateException("This operation requires " + expected);
        }
    }

    private void closeAfterError(IOException error) {
        try {
            socket.close();
        } catch (IOException closingError) {
            error.addSuppressed(closingError);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            socket.close();
        } finally {
            synchronized (inbox) {
                inbox.notifyAll();
            }
            if (reader != null && reader != Thread.currentThread()) {
                reader.interrupt();
                boolean interrupted = false;
                while (reader.isAlive()) {
                    try {
                        reader.join();
                    } catch (InterruptedException error) {
                        interrupted = true;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
