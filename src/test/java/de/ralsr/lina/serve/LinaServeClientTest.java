package de.ralsr.lina.serve;

import static org.junit.Assert.*;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import org.junit.Test;

public class LinaServeClientTest {
    @Test
    public void responseAllocationFollowsBytesReceived() throws IOException {
        int limit = LinaServeClient.builder().settings().maxResponseBytes();
        assertEquals(256 << 20, limit);
        // Advertise the full limit, then cut off the response after one byte.
        var truncated = new ByteArrayInputStream(new byte[] {16, 0, 0, 0, 1}) {
            @Override
            public int read(byte[] buffer, int offset, int length) {
                assertTrue(buffer.length <= 65536);
                return super.read(buffer, offset, length);
            }
        };
        assertThrows(EOFException.class, () -> LinaServeClient.readFrame(new DataInputStream(truncated), limit));
        byte[] frame = new byte[131076];
        frame[1] = 2;
        frame[frame.length - 1] = 42;
        var stream = new DataInputStream(new ByteArrayInputStream(frame));
        byte[] payload = LinaServeClient.readFrame(stream, limit);
        assertEquals(131072, payload.length);
        assertEquals(42, payload[payload.length - 1]);
        assertThrows(IOException.class, () -> LinaServeClient.readFrame(
                new DataInputStream(new ByteArrayInputStream(frame)), 131071));
    }
}
