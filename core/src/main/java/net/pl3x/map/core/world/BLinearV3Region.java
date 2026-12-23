package net.pl3x.map.core.world;

import com.github.luben.zstd.ZstdInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import net.pl3x.map.core.Pl3xMap;
import net.pl3x.map.core.log.Logger;
import net.pl3x.map.core.renderer.task.RenderStoppedException;

/**
 * Read-only reader for Luminol/Shiroha "BLinear v3" (.b_linear) region files.
 */
final class BLinearV3Region {

    // set to false to silence the verbose per-field debug logging
    static boolean DEBUG = false;

    static final String FILE_SUFFIX = ".b_linear";

    private static final long SUPERBLOCK = -0x200812250269L;
    private static final byte VERSION = 0x03; // MASTER_FILE_VERSION_BUCKET

    private static final int BUCKET_SHIFT = 6;
    private static final int CHUNKS_PER_BUCKET = 1 << BUCKET_SHIFT; // 64
    private static final int BUCKET_COUNT = 1024 / CHUNKS_PER_BUCKET; // 16

    // per-chunk section meta header: dataLen(int) + timestamp(long) + xxhash32(int)
    private static final int SECTOR_META_SIZE = Integer.BYTES + Long.BYTES + Integer.BYTES; // 16

    // sane upper bounds so a garbage/misaligned read fails fast instead of
    // trying to allocate gigabytes or spin forever
    private static final int MAX_BUCKET_LENGTH = 64 * 1024 * 1024;   // 64 MB
    private static final int MAX_DECOMPRESSED_BUCKET_LENGTH = MAX_BUCKET_LENGTH * 4;
    private static final int MAX_SECTION_LENGTH = 16 * 1024 * 1024;  // 16 MB

    // Only decompressed buckets up to this size are retained in a Region's
    // single-slot lazy-read cache. Larger buckets are streamed instead so a
    // single neighbor chunk lookup can never allocate an ~90 MB array.
    private static final int MAX_CACHED_BUCKET_LENGTH = 8 * 1024 * 1024; // 8 MB

    private static final int SKIP_BUFFER_SIZE = 64 * 1024;
    private static final ThreadLocal<byte[]> SKIP_BUFFER =
            ThreadLocal.withInitial(() -> new byte[SKIP_BUFFER_SIZE]);

    // tracks which files we've already logged a top-level failure for, so we
    // don't spam the log 1024 times (once per chunk) for the same bad file
    private static final Set<String> SUPPRESSED_FILES =
            Collections.newSetFromMap(new ConcurrentHashMap<>());

    static final class CachedBucket {
        final long offset;
        final byte[] data;

        CachedBucket(long offset, byte[] data) {
            this.offset = offset;
            this.data = data;
        }
    }

    private BLinearV3Region() {
    }

    /**
     * Loads all 1024 chunks of a BLinear-v3 region in a single sequential pass.
     * Each bucket is zstd-decompressed directly from the file and its 64 chunk
     * records are parsed as they are read; no full decompressed bucket is kept
     * in memory (the largest bucket on this server can decompress to ~90 MB).
     * Any per-chunk failure degrades to an {@link EmptyChunk} without aborting
     * the rest of the region.
     */
    static void loadChunks(Region region, ChunkLoader chunkLoader, RandomAccessFile raf) {
        String path = region.getRegionFile().toString();
        long[] bucketOffsets;
        try {
            bucketOffsets = readBucketOffsets(raf, path);
        } catch (IOException e) {
            logFailure(path, e);
            fillEmpty(region, 0, 1024);
            return;
        }

        byte[] header = new byte[SECTOR_META_SIZE];
        for (int bucketIndex = 0; bucketIndex < BUCKET_COUNT; bucketIndex++) {
            int baseIndex = bucketIndex << BUCKET_SHIFT;
            long bucketOffset = bucketOffsets[bucketIndex];
            if (bucketOffset <= 0) {
                fillEmpty(region, baseIndex, CHUNKS_PER_BUCKET);
                continue;
            }

            int decompressedSize;
            int compressedSize;
            try {
                raf.seek(bucketOffset);
                decompressedSize = raf.readInt();
                compressedSize = raf.readInt();
                if (DEBUG) {
                    Logger.debug("BLinear bucket#" + bucketIndex + " seekTo=" + bucketOffset
                            + " decompressedSize=" + decompressedSize + " compressedSize=" + compressedSize);
                }
                if (compressedSize <= 0) {
                    // no data in this bucket
                    fillEmpty(region, baseIndex, CHUNKS_PER_BUCKET);
                    continue;
                }
                validateBucketSizes(decompressedSize, compressedSize, path, bucketIndex);
            } catch (IOException e) {
                logFailure(path, e);
                fillEmpty(region, baseIndex, CHUNKS_PER_BUCKET);
                continue;
            }

            int processed = 0;
            try (InputStream zstdIn = new ZstdInputStream(new RandomAccessFileInputStream(raf, compressedSize))) {
                for (int chunkInBucket = 0; chunkInBucket < CHUNKS_PER_BUCKET; chunkInBucket++) {
                    int index = baseIndex + chunkInBucket;
                    Pl3xMap.api().getRegionProcessor().checkPaused();
                    try {
                        int sectionSize = readIntBE(zstdIn, header);
                        Chunk chunk = readChunkSectionFromStream(region, chunkLoader, zstdIn, header,
                                sectionSize, index, path, bucketIndex, chunkInBucket);
                        region.setChunk(index, chunk);
                        processed = chunkInBucket + 1;
                    } catch (IOException e) {
                        // stream is no longer reliably positioned; degrade the
                        // rest of this bucket instead of reading garbage
                        logFailure(path, e);
                        int rest = CHUNKS_PER_BUCKET - chunkInBucket;
                        fillEmpty(region, index, rest);
                        processed = CHUNKS_PER_BUCKET;
                        break;
                    }
                }
            } catch (IOException e) {
                // failure opening/reading zstd stream; fill any unread chunks empty
                logFailure(path, e);
                if (processed < CHUNKS_PER_BUCKET) {
                    fillEmpty(region, baseIndex + processed, CHUNKS_PER_BUCKET - processed);
                }
            }
        }
    }

    /**
     * Loads a single chunk from a BLinear-v3 region file (used for lazy
     * neighbor-chunk lookups during rendering).
     */
    static Chunk loadChunk(Region region, ChunkLoader chunkLoader, RandomAccessFile raf, int index) {
        String path = region.getRegionFile().toString();
        try {
            return loadChunkUnsafe(region, chunkLoader, raf, index);
        } catch (Exception e) {
            logFailure(path, e);
            return new EmptyChunk(region.getWorld(), region, index);
        }
    }

    private static Chunk loadChunkUnsafe(Region region, ChunkLoader chunkLoader, RandomAccessFile raf, int index) throws IOException {
        String path = region.getRegionFile().toString();
        long[] bucketOffsets = readBucketOffsets(raf, path);

        int bucketIndex = index >> BUCKET_SHIFT;
        int chunkInBucket = index & (CHUNKS_PER_BUCKET - 1);
        long bucketOffset = bucketOffsets[bucketIndex];
        if (bucketOffset <= 0) {
            return new EmptyChunk(region.getWorld(), region, index);
        }

        // Reuse a recently decompressed bucket for this region when possible.
        // A single slot is enough because neighbor chunks are requested in
        // bucket order (and each Region file has its own slot).
        CachedBucket cached = region.getCachedBucket();
        if (cached != null && cached.offset == bucketOffset) {
            return readChunkFromDecompressedBucket(region, chunkLoader, cached.data, chunkInBucket, index, path, bucketIndex);
        }
        if (cached != null) {
            // drop the stale bucket before allocating anything new
            region.setCachedBucket(null);
        }

        raf.seek(bucketOffset);
        int decompressedSize = raf.readInt();
        int compressedSize = raf.readInt();
        if (DEBUG) {
            Logger.debug("BLinear bucket#" + bucketIndex + " seekTo=" + bucketOffset
                    + " decompressedSize=" + decompressedSize + " compressedSize=" + compressedSize);
        }
        if (compressedSize <= 0) {
            return new EmptyChunk(region.getWorld(), region, index);
        }
        validateBucketSizes(decompressedSize, compressedSize, path, bucketIndex);

        if (decompressedSize <= MAX_CACHED_BUCKET_LENGTH) {
            byte[] decompressed = decompressBucket(raf, compressedSize, decompressedSize, path, bucketIndex);
            region.setCachedBucket(new CachedBucket(bucketOffset, decompressed));
            return readChunkFromDecompressedBucket(region, chunkLoader, decompressed, chunkInBucket, index, path, bucketIndex);
        }

        // Too large to retain: stream-skip leading sections and only allocate
        // the requested chunk's section bytes.
        return readChunkFromStreamingBucket(region, chunkLoader, raf, compressedSize, chunkInBucket, index, path, bucketIndex);
    }

    private static long[] readBucketOffsets(RandomAccessFile raf, String path) throws IOException {
        raf.seek(0);

        long superblock = raf.readLong();
        if (superblock != SUPERBLOCK) {
            throw new IOException("Invalid BLinear superblock (" + superblock + ") in " + path);
        }

        byte version = raf.readByte();
        if (version != VERSION) {
            throw new IOException("Unsupported BLinear version (" + version + ") in " + path);
        }

        // 1-byte compressionLevel + 4-byte xxHashSeed follow the version byte
        raf.skipBytes(1 + 4);

        // 16 plain, absolute, unshifted file offsets. 0 = empty bucket.
        long[] bucketOffsets = new long[BUCKET_COUNT];
        for (int i = 0; i < BUCKET_COUNT; i++) {
            bucketOffsets[i] = raf.readLong();
        }
        if (DEBUG) {
            Logger.debug("BLinear bucketOffsets=" + Arrays.toString(bucketOffsets));
        }
        return bucketOffsets;
    }

    private static void validateBucketSizes(int decompressedSize, int compressedSize, String path, int bucketIndex) throws IOException {
        if (compressedSize > MAX_BUCKET_LENGTH
                || decompressedSize < 0
                || decompressedSize > MAX_DECOMPRESSED_BUCKET_LENGTH) {
            throw new IOException("Implausible BLinear bucket size (decompressed=" + decompressedSize
                    + ", compressed=" + compressedSize + ") in " + path + " at bucket " + bucketIndex);
        }
    }

    private static byte[] decompressBucket(RandomAccessFile raf, int compressedSize, int decompressedSize,
                                           String path, int bucketIndex) throws IOException {
        byte[] decompressed = new byte[decompressedSize];
        try (InputStream zstdIn = new ZstdInputStream(new RandomAccessFileInputStream(raf, compressedSize))) {
            readFully(zstdIn, decompressed, 0, decompressedSize, path, bucketIndex);
        }
        return decompressed;
    }

    /**
     * Reads one chunk section from an already-positioned zstd bucket stream.
     * {@code sectionSize} is the 4-byte length that preceded the section.
     * Per-chunk validation/parse failures are logged and returned as an
     * {@link EmptyChunk} while keeping the stream aligned for the next slot.
     */
    private static Chunk readChunkSectionFromStream(Region region, ChunkLoader chunkLoader,
                                                     InputStream zstdIn, byte[] header, int sectionSize,
                                                     int index, String path, int bucketIndex, int chunkInBucket) throws IOException {
        if (sectionSize <= 0) {
            return new EmptyChunk(region.getWorld(), region, index);
        }
        if (sectionSize > MAX_SECTION_LENGTH) {
            throw new IOException("Implausible BLinear section length (" + sectionSize + ") in " + path
                    + " at bucket " + bucketIndex + " chunk " + chunkInBucket);
        }
        if (sectionSize < SECTOR_META_SIZE) {
            skipFully(zstdIn, sectionSize, path, bucketIndex, chunkInBucket);
            logFailure(path, new IOException("BLinear section too short (" + sectionSize
                    + " bytes) to contain meta header in " + path
                    + " at bucket " + bucketIndex + " chunk " + chunkInBucket));
            return new EmptyChunk(region.getWorld(), region, index);
        }

        readFully(zstdIn, header, 0, SECTOR_META_SIZE, path, bucketIndex);
        int dataLen = readIntBE(header, 0);
        int remaining = sectionSize - SECTOR_META_SIZE;

        if (dataLen < 0 || dataLen > MAX_SECTION_LENGTH || dataLen != remaining) {
            skipFully(zstdIn, remaining, path, bucketIndex, chunkInBucket);
            logFailure(path, new IOException("BLinear section size mismatch: header says dataLen=" + dataLen
                    + " (expected sectionSize=" + (SECTOR_META_SIZE + dataLen) + ") but actual sectionSize=" + sectionSize
                    + " in " + path + " at bucket " + bucketIndex + " chunk " + chunkInBucket));
            return new EmptyChunk(region.getWorld(), region, index);
        }

        byte[] nbt = new byte[dataLen];
        readFully(zstdIn, nbt, 0, dataLen, path, bucketIndex);
        try {
            return chunkLoader.load(nbt, 0, dataLen, index);
        } catch (Exception e) {
            if (e instanceof RenderStoppedException rse) {
                throw rse;
            }
            if (RenderStoppedException.isCause(e)) {
                throw new RenderStoppedException();
            }
            logFailure(path, e);
            return new EmptyChunk(region.getWorld(), region, index);
        }
    }

    private static Chunk readChunkFromDecompressedBucket(Region region, ChunkLoader chunkLoader, byte[] bucket,
                                                         int chunkInBucket, int index, String path, int bucketIndex) throws IOException {
        int pos = 0;
        int bucketLength = bucket.length;
        for (int i = 0; i < CHUNKS_PER_BUCKET; i++) {
            if (bucketLength - pos < Integer.BYTES) {
                throw new EOFException("Truncated BLinear bucket record in " + path
                        + " at bucket " + bucketIndex + " chunk " + chunkInBucket);
            }
            int sectionSize = readIntBE(bucket, pos);
            pos += Integer.BYTES;

            if (i != chunkInBucket) {
                if (sectionSize > 0) {
                    if (sectionSize > MAX_SECTION_LENGTH) {
                        throw new IOException("Implausible BLinear section length (" + sectionSize + ") in " + path
                                + " at bucket " + bucketIndex + " chunk " + i);
                    }
                    if (sectionSize > bucketLength - pos) {
                        throw new EOFException("Truncated BLinear bucket section in " + path
                                + " at bucket " + bucketIndex + " chunk " + i);
                    }
                    pos += sectionSize;
                }
                continue;
            }

            if (sectionSize <= 0) {
                return new EmptyChunk(region.getWorld(), region, index);
            }
            if (sectionSize > MAX_SECTION_LENGTH) {
                throw new IOException("Implausible BLinear section length (" + sectionSize + ") in " + path
                        + " at bucket " + bucketIndex + " chunk " + chunkInBucket);
            }
            if (sectionSize <= SECTOR_META_SIZE) {
                throw new IOException("BLinear section too short (" + sectionSize + " bytes) to contain meta header in "
                        + path + " at bucket " + bucketIndex + " chunk " + chunkInBucket);
            }
            if (sectionSize > bucketLength - pos) {
                throw new EOFException("Truncated BLinear bucket section in " + path
                        + " at bucket " + bucketIndex + " chunk " + chunkInBucket);
            }

            int sectionStart = pos;
            int dataLen = readIntBE(bucket, sectionStart);
            if (dataLen < 0 || dataLen > MAX_SECTION_LENGTH) {
                throw new IOException("Implausible BLinear chunk dataLen (" + dataLen + ") in " + path
                        + " at bucket " + bucketIndex + " chunk " + chunkInBucket);
            }
            if (SECTOR_META_SIZE + dataLen != sectionSize) {
                throw new IOException("BLinear section size mismatch: header says dataLen=" + dataLen
                        + " (expected sectionSize=" + (SECTOR_META_SIZE + dataLen) + ") but actual sectionSize=" + sectionSize
                        + " in " + path + " at bucket " + bucketIndex + " chunk " + chunkInBucket);
            }

            int nbtOffset = sectionStart + SECTOR_META_SIZE;
            if (nbtOffset + dataLen > bucketLength) {
                throw new EOFException("Truncated BLinear chunk data in " + path
                        + " at bucket " + bucketIndex + " chunk " + chunkInBucket);
            }
            return chunkLoader.load(bucket, nbtOffset, dataLen, index);
        }

        return new EmptyChunk(region.getWorld(), region, index);
    }

    private static Chunk readChunkFromStreamingBucket(Region region, ChunkLoader chunkLoader, RandomAccessFile raf,
                                                      int compressedSize, int chunkInBucket, int index,
                                                      String path, int bucketIndex) throws IOException {
        byte[] header = new byte[SECTOR_META_SIZE];
        try (InputStream zstdIn = new ZstdInputStream(new RandomAccessFileInputStream(raf, compressedSize))) {
            for (int i = 0; i < CHUNKS_PER_BUCKET; i++) {
                int sectionSize = readIntBE(zstdIn, header);
                if (i != chunkInBucket) {
                    if (sectionSize > 0) {
                        if (sectionSize > MAX_SECTION_LENGTH) {
                            throw new IOException("Implausible BLinear section length (" + sectionSize + ") in " + path
                                    + " at bucket " + bucketIndex + " chunk " + i);
                        }
                        skipFully(zstdIn, sectionSize, path, bucketIndex, i);
                    }
                    continue;
                }
                return readChunkSectionFromStream(region, chunkLoader, zstdIn, header,
                        sectionSize, index, path, bucketIndex, chunkInBucket);
            }
        }
        return new EmptyChunk(region.getWorld(), region, index);
    }

    private static void fillEmpty(Region region, int startIndex, int count) {
        for (int i = 0; i < count; i++) {
            int index = startIndex + i;
            Pl3xMap.api().getRegionProcessor().checkPaused();
            region.setChunk(index, new EmptyChunk(region.getWorld(), region, index));
        }
    }

    private static void logFailure(String path, Exception e) {
        if (SUPPRESSED_FILES.add(path)) {
            Logger.severe("Failed to read BLinear-v3 region file (further errors for this file are suppressed): " + path, e);
        }
        if (DEBUG) {
            Logger.debug("BLinear failure in " + path + " -> " + e);
        }
    }

    private static int readIntBE(byte[] b, int off) {
        return ((b[off] & 0xFF) << 24)
                | ((b[off + 1] & 0xFF) << 16)
                | ((b[off + 2] & 0xFF) << 8)
                | (b[off + 3] & 0xFF);
    }

    private static int readIntBE(InputStream in, byte[] header) throws IOException {
        readFully(in, header, 0, Integer.BYTES, null, -1);
        return readIntBE(header, 0);
    }

    private static void readFully(InputStream in, byte[] b, int off, int len, String path, int bucketIndex) throws IOException {
        int remaining = len;
        int pos = off;
        while (remaining > 0) {
            int n = in.read(b, pos, remaining);
            if (n < 0) {
                throw new EOFException("Truncated BLinear bucket"
                        + (path == null ? "" : " in " + path)
                        + (bucketIndex < 0 ? "" : " at bucket " + bucketIndex));
            }
            pos += n;
            remaining -= n;
        }
    }

    private static void skipFully(InputStream in, long count, String path, int bucketIndex, int chunkInBucket) throws IOException {
        byte[] buf = SKIP_BUFFER.get();
        long remaining = count;
        while (remaining > 0) {
            int toRead = (int) Math.min(buf.length, remaining);
            int n = in.read(buf, 0, toRead);
            if (n < 0) {
                throw new EOFException("Truncated BLinear bucket in " + path
                        + " at bucket " + bucketIndex + " chunk " + chunkInBucket);
            }
            remaining -= n;
        }
    }

    /**
     * Bounded view over the current position of a RandomAccessFile. Closing it
     * does not close the underlying file (the caller owns the RAF).
     */
    private static final class RandomAccessFileInputStream extends InputStream {
        private final RandomAccessFile raf;
        private long remaining;

        RandomAccessFileInputStream(RandomAccessFile raf, long length) {
            this.raf = raf;
            this.remaining = length;
        }

        @Override
        public int read() throws IOException {
            if (this.remaining <= 0) {
                return -1;
            }
            int b = this.raf.read();
            if (b >= 0) {
                this.remaining--;
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            if (this.remaining <= 0) {
                return -1;
            }
            int toRead = (int) Math.min(len, this.remaining);
            int n = this.raf.read(b, off, toRead);
            if (n > 0) {
                this.remaining -= n;
            }
            return n;
        }

        @Override
        public void close() {
            // RAF is owned by the caller
        }
    }
}
