/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero.internal;

/**
 * Growable FIFO of primitive floats for audio buffering without boxing allocations.
 *
 * <p>Head compaction runs only when the backing array runs out of tail space, keeping per-sample
 * operations amortized O(1) for real-time audio paths.
 */
public final class FloatQueue {
    private float[] data = new float[1024];
    private int head;
    private int size;

    public int size() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    /** Returns the element at {@code index} relative to the current head. */
    public float get(int index) {
        if (index < 0 || index >= size) {
            throw new IndexOutOfBoundsException("index " + index + " out of bounds for " + size);
        }
        return data[head + index];
    }

    public void add(float value) {
        ensureTailCapacity(1);
        data[head + size] = value;
        size++;
    }

    public void add(float[] source, int offset, int length) {
        if (length == 0) {
            return;
        }
        if (offset < 0 || length < 0 || offset + length > source.length) {
            throw new IndexOutOfBoundsException("source range out of bounds");
        }
        ensureTailCapacity(length);
        System.arraycopy(source, offset, data, head + size, length);
        size += length;
    }

    /** Copies exactly {@code length} head elements out and advances the read cursor. */
    public void pollInto(float[] destination, int length) {
        if (length > size) {
            throw new IllegalArgumentException(
                    "requested " + length + " elements but only " + size + " available");
        }
        System.arraycopy(data, head, destination, 0, length);
        head += length;
        size -= length;
    }

    /**
     * Copies up to {@code count} normalized samples into a PCM16 buffer and drops them.
     *
     * <p>The speech buffer is retained for Python-equivalent prefix padding and cap semantics;
     * converting to int16 keeps its footprint identical to the Python implementation.
     */
    public int copyAndDrop(int count, short[] destination, int destinationOffset) {
        int actual = Math.min(count, size);
        for (int i = 0; i < actual; i++) {
            long scaled = Math.round((double) data[head + i] * 32767.0);
            if (scaled > Short.MAX_VALUE) {
                scaled = Short.MAX_VALUE;
            } else if (scaled < Short.MIN_VALUE) {
                scaled = Short.MIN_VALUE;
            }
            destination[destinationOffset + i] = (short) scaled;
        }
        head += actual;
        size -= actual;
        return actual;
    }

    /** Drops up to {@code count} head elements. */
    public void drop(int count) {
        int actual = Math.min(count, size);
        head += actual;
        size -= actual;
    }

    public void clear() {
        head = 0;
        size = 0;
    }

    private void ensureTailCapacity(int additional) {
        if (data.length - (head + size) >= additional) {
            return;
        }
        if (head > 0 && size + additional <= data.length) {
            System.arraycopy(data, head, data, 0, size);
            head = 0;
            return;
        }
        int required = size + additional;
        int capacity = data.length;
        while (capacity < required) {
            capacity = Math.max(required, capacity * 2);
        }
        float[] grown = new float[capacity];
        System.arraycopy(data, head, grown, 0, size);
        data = grown;
        head = 0;
    }
}
